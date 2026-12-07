"""Dashboard'un veri katmanı: DuckDB bağlantısı, sorgular ve metrik hesapları (Streamlit'ten bağımsız).

Veri yalnızca işlenmiş Parquet katmanlarından ve src/analytics/temporal_views.py görünümlerinden okunur;
hiçbir şey yazılmaz, kalıcı .duckdb dosyası oluşturulmaz (sözleşme 15.1). Bütün sorgular seçilen sistem ve
tarih aralığıyla sınırlandırılır. Tarih filtresi effective_collected_at üzerindedir; `collected_date` bölüm
kolonu yalnızca güvenli alt sınır olarak kullanılır (bkz. _window).

Metrik tanımları (Gün 11, onaylı; aktif istasyon = is_installed AND is_renting):
    toplam istasyon          snapshot'taki bütün istasyonlar
    aktif istasyon           is_installed AND is_renting
    toplam bisiklet          aktif istasyonlarda SUM(num_bikes_available)
    ortalama bisiklet        toplam bisiklet / aktif istasyon
    boş park yeri            aktif istasyonlarda SUM(num_docks_available)
    occupancy rate           SUM(bikes) / (SUM(bikes) + SUM(docks)), aktif istasyonlarda
    boş istasyon oranı       bikes = 0 olan aktif istasyon / aktif istasyon
    dolu istasyon oranı      docks = 0 olan aktif istasyon / aktif istasyon
NULL değerler sıfır sayılmaz (Gün 11 revizyonu, kullanıcı kararı): boş park yeri bilinen dock değerlerinin
toplamıdır (SQL SUM NULL'ları atlar); occupancy onaylı formülün aynısıdır, SUM(bikes) bütün aktif istasyonları
kapsar (NULL dock'lu istasyonun bisikleti çıkarılmaz); dolu istasyon oranında NULL dock dolu sayılmaz, payda
bütün aktif istasyonlardır. Hiçbir dock değeri bilinmiyorsa SUM(docks) NULL'dur ve occupancy None olur.
NULL dock'lu aktif istasyon sayısı ayrıca verilir. Sıfıra bölmede değer None'dır.

Bütün ortalamalar snapshot tabanlıdır (her snapshot bir gözlem); zaman ağırlıklı ortalama kullanılmaz.
"""

from __future__ import annotations

import logging
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import yaml

from src.analytics.temporal_views import create_temporal_views, default_processed_dir
from src.analytics.verify_temporal_views import configure_resources
from src.collectors.config_loader import DEFAULT_SOURCES_PATH

log = logging.getLogger(__name__)

# Kaynak kısıtları (sözleşme 10.2, 15.7; README "Analitik kullanım notları"). Yeni metrik değildir; yalnızca
# hangi değerlerin sistemler arasında karşılaştırılamayacağını ve hangi uyarıların gösterileceğini belirler.
DOCK_NOT_COMPARABLE = frozenset({"docomo_tokyo"})       # num_docks_available ve ondan türetilen ölçüler
CAPACITY_NOT_PHYSICAL = frozenset({"docomo_tokyo"})     # capacity / capacity_exceeded fiziksel değil
ACTIVITY_FLAGS_UNVERIFIED = frozenset({"docomo_tokyo"})  # is_installed / is_renting doğrulanmadı

DOCK_METRICS = ("total_docks", "occupancy_rate", "full_station_ratio")   # num_docks_available'dan türetilenler
# Karşılaştırma tablosu: mutlak toplamlar (bisiklet, boş park yeri) filo büyüklükleri farklı olduğu için yok.
COMPARABLE_METRICS = ("total_stations", "active_stations", "avg_bikes_per_station", "empty_station_ratio")
COMPARABLE_DOCK_METRICS = ("occupancy_rate", "full_station_ratio")       # docomo için None

# DuckDB kaynak sınırları: dashboard etkileşimli çalışır, doğrulamadan (4 GB) daha düşük tutulur.
# Taşma dosyaları proje dizinine değil (DuckDB'nin varsayılanı çalışma dizinindeki .tmp/), sistemin geçici
# dizinine yazılır.
MEMORY_LIMIT = "2GB"
THREADS = 4
TEMP_DIRECTORY = Path(tempfile.gettempdir()) / "gbfs-dashboard-duckdb"

REQUIRED_LAYERS = ("raw_messages/station_information", "raw_messages/station_status",
                   "station_information", "station_status")



class DashboardDataError(RuntimeError):
    """Kullanıcıya gösterilecek, ham traceback içermeyen veri hatası."""


@dataclass(frozen=True)
class SystemInfo:
    system_id: str
    name: str
    country: str
    city: str
    timezone: str
    attribution: str

    @property
    def label(self) -> str:
        return f"{self.city} – {self.name}"


# ------------------------------------------------------------------ yapılandırma ve bağlantı

def load_systems(path: Path | str = DEFAULT_SOURCES_PATH) -> list[SystemInfo]:
    """config/sources.yaml'daki sistemler (config_loader.Source ülke, şehir ve lisans metnini taşımaz)."""
    with open(path, encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    systems = []
    for item in data.get("sources", []):
        if item.get("enabled", True) is False:
            continue
        systems.append(SystemInfo(system_id=item["system_id"], name=item["name"], country=item["country"],
                                  city=item["city"], timezone=item["timezone"],
                                  attribution=item["license"]["attribution"]))
    return systems


def missing_layers(processed_dir: Path | str) -> list[str]:
    """Parquet dosyası olmayan katmanlar (boş katmanda görünüm kurulamaz; sözleşme 15.10/1)."""
    root = Path(processed_dir)
    return [layer for layer in REQUIRED_LAYERS if not any((root / layer).rglob("*.parquet"))]


def connect(processed_dir: Path | str | None = None, memory_limit: str = MEMORY_LIMIT, threads: int = THREADS,
            temp_directory: Path | str = TEMP_DIRECTORY) -> duckdb.DuckDBPyConnection:
    """Bellekte DuckDB bağlantısı + zamansal görünümler. Hata durumunda DashboardDataError."""
    processed = Path(processed_dir) if processed_dir is not None else default_processed_dir()
    missing = missing_layers(processed)
    if missing:
        raise DashboardDataError(
            f"İşlenmiş veri katmanında Parquet dosyası bulunamadı: {', '.join(missing)} ({processed}). "
            "Dashboard, Spark işleme adımları en az bir kez çalıştıktan sonra kullanılabilir.")
    try:
        con = duckdb.connect(":memory:")
    except duckdb.Error as exc:
        log.exception("DuckDB bağlantısı kurulamadı")
        raise DashboardDataError("DuckDB bağlantısı kurulamadı.") from exc
    try:
        Path(temp_directory).mkdir(parents=True, exist_ok=True)
        configure_resources(con, memory_limit=memory_limit, threads=threads, temp_directory=temp_directory)
        create_temporal_views(con, processed)
    except (duckdb.Error, OSError) as exc:
        log.exception("Zamansal görünümler oluşturulamadı")
        con.close()
        raise DashboardDataError("DuckDB zamansal görünümleri oluşturulamadı.") from exc
    return con


def run(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> pd.DataFrame:
    """Sorguyu ayrı bir cursor'da çalıştırır (Streamlit oturumları farklı iş parçacıklarındadır).

    TimeZone oturum ayarıdır; her cursor'da UTC'ye ayarlanır. Zaman damgaları UTC'li döner.
    """
    try:
        cur = con.cursor()
        try:
            cur.execute("SET TimeZone = 'UTC'")
            return cur.execute(sql, params or []).df()
        finally:
            cur.close()
    except duckdb.Error as exc:
        log.exception("Dashboard sorgusu başarısız")
        raise DashboardDataError("Veri sorgusu çalıştırılamadı.") from exc


def _window(start: date, end: date) -> list:
    """[start, end] UTC günleri için effective_collected_at aralığı ve bölüm budamasının alt sınırı.

    Aralık effective_collected_at üzerinde yarı açıktır: [start 00:00Z, end+1 00:00Z).

    Bölüm budaması yalnızca alt sınırdadır. İşlenmiş satırın collected_date'i seçilen çekimin
    to_date(collected_at) değeridir (UTC); effective_collected_at aynı içerikteki bütün geçerli kopyaların
    MIN(collected_at) değeridir ve seçilen çekim de bu kopyalardandır (temporal_views.effective_view_sql).
    Bu yüzden effective_collected_at <= collected_at, yani collected_date >= start koşulu hiçbir eşleşen
    satırı dışlamaz. Üst sınır için böyle bir garanti yoktur: gecikmiş veya replay edilmiş bir kopya
    seçilmişse collected_date, effective_collected_at gününden kaç gün sonra olursa olsun geçerlidir;
    bu yüzden collected_date'e üst sınır uygulanmaz. collected_date NULL olan satır budanmaz.
    """
    start_ts = datetime(start.year, start.month, start.day, tzinfo=timezone.utc)
    end_ts = datetime(end.year, end.month, end.day, tzinfo=timezone.utc) + timedelta(days=1)
    return [start, start_ts, end_ts]


WINDOW_SQL = ("(collected_date >= ? OR collected_date IS NULL) "
              "AND effective_collected_at >= ? AND effective_collected_at < ?")


def _ids(system_ids: Iterable[str]) -> list[str]:
    ids = sorted(set(system_ids))
    if not ids:
        raise ValueError("en az bir sistem seçilmeli")
    return ids


# ------------------------------------------------------------------ sorgular

def date_bounds(con: duckdb.DuckDBPyConnection, system_ids: Iterable[str]) -> pd.DataFrame:
    """Sistem başına tarih seçicinin sınırları (UTC günü, yalnızca bölüm kolonları okunur).

    last_date: işlenmiş katmandaki en büyük collected_date; effective_collected_at <= collected_at olduğundan
    hiçbir snapshot'ın effective günü bundan sonra değildir. first_date: ham SS katmanındaki en küçük
    collected_date; effective_collected_at bir ham kopyanın collected_at'idir, işlenmiş satırın bölümünden
    önceki bir günde olabilir.
    """
    ids = _ids(system_ids)
    placeholders = ", ".join("?" for _ in ids)
    return run(con, f"""
        WITH processed AS (
            SELECT system_id, max(collected_date) AS last_date
            FROM station_status WHERE system_id IN ({placeholders}) GROUP BY system_id),
        raw AS (
            SELECT system_id, min(collected_date) AS first_date
            FROM raw_messages_station_status WHERE system_id IN ({placeholders}) GROUP BY system_id)
        SELECT p.system_id, least(coalesce(r.first_date, p.last_date), p.last_date) AS first_date, p.last_date
        FROM processed AS p LEFT JOIN raw AS r USING (system_id)
        ORDER BY p.system_id""", ids + ids)


LATEST_UPDATE_SQL = """
SELECT system_id,
       arg_max(source_last_updated, effective_collected_at) AS source_last_updated,
       max(effective_collected_at)                          AS effective_collected_at
FROM station_status_effective
WHERE system_id IN ({ids})
GROUP BY system_id ORDER BY system_id
"""


def latest_update(con: duckdb.DuckDBPyConnection, system_ids: Iterable[str]) -> pd.DataFrame:
    """Sistem başına son başarılı veri güncellemesi: işlenmiş katmandaki en büyük effective_collected_at.

    Tarih filtresinden bağımsızdır ve bölüm budaması yapmaz: en büyük effective_collected_at'e sahip
    snapshot'ın hangi collected_date bölümünde olduğuna dair sözleşmesel bir üst sınır yoktur (bkz. _window).
    """
    ids = _ids(system_ids)
    return run(con, LATEST_UPDATE_SQL.format(ids=", ".join("?" for _ in ids)), ids)


# Veri bu süreden eskiyse "güncel değil" uyarısı gösterilir. Normal akışta gecikme: SS çekimi 60 sn +
# Spark Runner döngüsü 300 sn + işleme süresi (README, Gün 10.4); 30 dakika bunun birkaç katıdır.
STALE_AFTER = timedelta(minutes=30)


SNAPSHOT_SQL = """
SELECT system_id,
       source_last_updated,
       min(effective_collected_at)                                            AS effective_collected_at,
       min(collected_date)                                                    AS collected_date,
       count(*)                                                               AS total_stations,
       count(*) FILTER (WHERE is_installed AND is_renting)                    AS active_stations,
       sum(num_bikes_available) FILTER (WHERE is_installed AND is_renting)    AS total_bikes,
       count(*) FILTER (WHERE is_installed AND is_renting
                          AND num_docks_available IS NOT NULL)                AS active_with_docks,
       sum(num_docks_available) FILTER (WHERE is_installed AND is_renting)    AS total_docks,
       count(*) FILTER (WHERE is_installed AND is_renting
                          AND num_bikes_available = 0)                        AS empty_stations,
       count(*) FILTER (WHERE is_installed AND is_renting
                          AND num_docks_available = 0)                        AS full_stations
FROM station_status_effective
WHERE system_id IN ({ids}) AND {window}
GROUP BY system_id, source_last_updated
ORDER BY system_id, source_last_updated
"""


def snapshot_counts(con: duckdb.DuckDBPyConnection, system_ids: Iterable[str], start: date,
                    end: date) -> pd.DataFrame:
    """Seçilen aralıktaki her snapshot için (system_id, source_last_updated) metrik bileşenleri.

    Snapshot birimi (system_id, source_last_updated)'tir; işlenmiş katman zaten tekilleştirilmiştir. Zaman
    ekseni effective_collected_at'tir (snapshot'ın bütün satırlarında aynı değer). Oranlar compute_kpis'te.
    """
    ids = _ids(system_ids)
    sql = SNAPSHOT_SQL.format(ids=", ".join("?" for _ in ids), window=WINDOW_SQL)
    df = run(con, sql, ids + _window(start, end))
    return add_kpis(df)


def _ratio(numerator, denominator) -> float | None:
    if numerator is None or denominator is None or pd.isna(numerator) or pd.isna(denominator):
        return None
    if denominator == 0:
        return None
    return float(numerator) / float(denominator)


def compute_kpis(row: dict | pd.Series) -> dict:
    """Bir snapshot'ın bileşen sayılarından KPI'lar. Bölünemeyen veya bilinmeyen değer None'dır."""
    get = row.get
    active = get("active_stations")
    with_docks = get("active_with_docks")
    total_bikes = get("total_bikes")
    if total_bikes is not None and pd.isna(total_bikes):
        total_bikes = None
    if total_bikes is None and active == 0:
        total_bikes = 0
    total_docks = get("total_docks")        # SUM bilinen dock değerleri; hiçbiri bilinmiyorsa NULL
    if total_docks is not None and pd.isna(total_docks):
        total_docks = None
    occupancy_denominator = None if total_bikes is None or total_docks is None else total_bikes + total_docks
    return {
        "total_stations": get("total_stations"),
        "active_stations": active,
        "total_bikes": total_bikes,
        "avg_bikes_per_station": _ratio(total_bikes, active),
        "total_docks": total_docks,
        "occupancy_rate": _ratio(total_bikes, occupancy_denominator),
        "empty_station_ratio": _ratio(get("empty_stations"), active),
        "full_station_ratio": _ratio(get("full_stations"), active),     # NULL dock paydaya girer, paya girmez
        "docks_unknown_stations": (None if active is None or with_docks is None else int(active - with_docks)),
    }


KPI_COLUMNS = ("total_stations", "active_stations", "total_bikes", "avg_bikes_per_station", "total_docks",
               "occupancy_rate", "empty_station_ratio", "full_station_ratio", "docks_unknown_stations")


def add_kpis(snapshots: pd.DataFrame) -> pd.DataFrame:
    """snapshot_counts çıktısına KPI kolonlarını ekler (bileşen kolonları korunur)."""
    out = snapshots.copy()
    if out.empty:
        for col in KPI_COLUMNS:
            if col not in out:
                out[col] = pd.Series(dtype="float64")
        return out
    kpis = pd.DataFrame([compute_kpis(r) for r in out.to_dict("records")], index=out.index)
    for col in KPI_COLUMNS:
        out[col] = kpis[col]
    return out


def latest_snapshots(snapshots: pd.DataFrame) -> pd.DataFrame:
    """Her sistemin aralıktaki son snapshot'ı (en büyük source_last_updated)."""
    if snapshots.empty:
        return snapshots
    idx = snapshots.groupby("system_id")["source_last_updated"].idxmax()
    return snapshots.loc[idx].sort_values("system_id").reset_index(drop=True)


def comparison_table(latest: pd.DataFrame) -> pd.DataFrame:
    """Birden fazla sistem seçildiğinde karşılaştırma tablosu.

    Mutlak toplamlar (bisiklet, boş park yeri) filo büyüklükleri farklı olduğu için tabloda yoktur. Park
    yerine dayalı ölçüler DOCK_NOT_COMPARABLE sistemleri için None'dır (karşılaştırılmaz).
    """
    cols = ["system_id", *COMPARABLE_METRICS, *COMPARABLE_DOCK_METRICS]
    table = latest.reindex(columns=cols).copy()
    for col in COMPARABLE_DOCK_METRICS:
        table[col] = table[col].astype("object")
        table.loc[table["system_id"].isin(DOCK_NOT_COMPARABLE), col] = None
    return table.reset_index(drop=True)


STATION_SQL = """
SELECT station_id, name, lat, lon, capacity, num_bikes_available, num_docks_available,
       is_installed, is_renting, is_returning, last_reported_quality, si_matched, capacity_exceeded
FROM station_status_si_asof
WHERE system_id = ? AND source_last_updated = ? AND collected_date = ?
ORDER BY station_id
"""


def station_table(con: duckdb.DuckDBPyConnection, system_id: str, source_last_updated,
                  collected_date) -> pd.DataFrame:
    """Bir snapshot'ın istasyonları ve eşleşen SI görüntüsü (ad, koordinat, kapasite); `active` eklenir."""
    df = run(con, STATION_SQL, [system_id, pd.Timestamp(source_last_updated).to_pydatetime(),
                                pd.Timestamp(collected_date).date()])
    df["active"] = (df["is_installed"] & df["is_renting"]).astype(bool)
    return df


def map_points(stations: pd.DataFrame) -> pd.DataFrame:
    """Koordinatı olan istasyonlar (SI eşleşmesi olmayan satırlarda lat/lon NULL'dır)."""
    if stations.empty:
        return stations
    return stations[stations["lat"].notna() & stations["lon"].notna()].reset_index(drop=True)


MAP_STATUSES = ("available", "empty", "inactive")


def map_status(stations: pd.DataFrame) -> pd.Series:
    """Haritadaki durum: aktif ve bisikletli / aktif ve bisikletsiz / aktif değil (num_bikes_available zorunlu alan)."""
    status = pd.Series("available", index=stations.index, dtype="object")
    status[stations["num_bikes_available"] == 0] = "empty"
    status[~stations["active"].astype(bool)] = "inactive"
    return status


def top_bike_stations(stations: pd.DataFrame, n: int = 15) -> pd.DataFrame:
    active = stations[stations["active"]] if not stations.empty else stations
    return active.sort_values(["num_bikes_available", "station_id"], ascending=[False, True]).head(n)


def stations_without_bikes(stations: pd.DataFrame) -> pd.DataFrame:
    """Boş istasyon oranının payındaki istasyonlar: aktif ve num_bikes_available = 0."""
    if stations.empty:
        return stations
    return stations[stations["active"] & (stations["num_bikes_available"] == 0)]


def stations_without_docks(stations: pd.DataFrame) -> pd.DataFrame:
    """Dolu istasyon oranının payındaki istasyonlar: aktif ve num_docks_available = 0 (NULL hariç)."""
    if stations.empty:
        return stations
    return stations[stations["active"] & (stations["num_docks_available"] == 0)]


@dataclass(frozen=True)
class StationDistribution:
    """Aktif istasyonların dağılımı. bins: lower, upper, stations (doluluk: alt sınır dahil; son aralık %100'ü içerir)."""
    kind: str               # "fill": istasyon doluluğu; "bikes": bisiklet sayısı
    bins: pd.DataFrame
    included: int
    docks_unknown: int      # num_docks_available NULL: doluluk hesaplanamaz
    zero_total: int         # bisiklet + boş park yeri = 0: payda 0


FILL_BINS = 10
BIKE_BIN_WIDTHS = (1, 2, 5, 10, 20, 50, 100)
MAX_BIKE_BINS = 20


def station_distribution(stations: pd.DataFrame, system_id: str) -> StationDistribution:
    """Bir snapshot'taki aktif istasyonların dağılımı (istasyon başına bir gözlem).

    Doluluk = bikes / (bikes + docks), `capacity` payda olarak kullanılmaz. Dock'u NULL veya paydası 0 olan
    istasyon dağılıma girmez, sayısı ayrıca verilir. DOCK_NOT_COMPARABLE sistemlerinde park yeri semantiği
    doğrulanmadığı için doluluk yerine bisiklet sayısı dağılımı döner.
    """
    active = stations[stations["active"].astype(bool)] if not stations.empty else stations
    if active.empty:
        kind = "bikes" if system_id in DOCK_NOT_COMPARABLE else "fill"
        return StationDistribution(kind, pd.DataFrame(columns=["lower", "upper", "stations"]), 0, 0, 0)
    bikes = pd.to_numeric(active["num_bikes_available"]).astype("float64")
    if system_id in DOCK_NOT_COMPARABLE:
        values = bikes.dropna().astype("int64")
        top = int(values.max()) if len(values) else 0
        width = next((w for w in BIKE_BIN_WIDTHS if top // w < MAX_BIKE_BINS), top + 1)
        index = values // width
        counts = index.value_counts().reindex(range(top // width + 1), fill_value=0)
        bins = pd.DataFrame({"lower": [i * width for i in counts.index],
                             "upper": [(i + 1) * width - 1 for i in counts.index], "stations": counts.to_numpy()})
        return StationDistribution("bikes", bins, len(values), 0, 0)
    docks = pd.to_numeric(active["num_docks_available"]).astype("float64")
    total = bikes + docks
    usable = total.notna() & (total > 0)
    # Tamsayı aritmetiği: 3 / 10 gibi sınır değerleri kayan nokta hatasıyla alt aralığa düşmez.
    index = ((bikes[usable] * FILL_BINS) // total[usable]).astype("int64").clip(upper=FILL_BINS - 1)
    counts = index.value_counts().reindex(range(FILL_BINS), fill_value=0)
    bins = pd.DataFrame({"lower": [i / FILL_BINS for i in range(FILL_BINS)],
                         "upper": [(i + 1) / FILL_BINS for i in range(FILL_BINS)], "stations": counts.to_numpy()})
    return StationDistribution("fill", bins, int(usable.sum()), int(docks.isna().sum()), int((total == 0).sum()))


STATION_SERIES_SQL = """
SELECT effective_collected_at, source_last_updated, num_bikes_available, num_docks_available,
       is_installed, is_renting
FROM station_status_effective
WHERE system_id = ? AND station_id = ? AND {window}
ORDER BY effective_collected_at
""".format(window=WINDOW_SQL)


def station_series(con: duckdb.DuckDBPyConnection, system_id: str, station_id: str, start: date,
                   end: date) -> pd.DataFrame:
    return run(con, STATION_SERIES_SQL, [system_id, station_id] + _window(start, end))


QUALITY_SQL = """
SELECT system_id,
       count(*)                                                  AS rows,
       count(*) FILTER (WHERE last_reported_quality = 'OK')        AS ok,
       count(*) FILTER (WHERE last_reported_quality = 'STALE')     AS stale,
       count(*) FILTER (WHERE last_reported_quality = 'ANOMALOUS') AS anomalous,
       count(*) FILTER (WHERE NOT si_matched)                    AS si_unmatched,
       count(*) FILTER (WHERE capacity_exceeded)                 AS capacity_exceeded_true,
       count(*) FILTER (WHERE NOT capacity_exceeded)             AS capacity_exceeded_false,
       count(*) FILTER (WHERE capacity_exceeded IS NULL)         AS capacity_exceeded_null
FROM station_status_si_asof
WHERE system_id IN ({ids}) AND {window}
GROUP BY system_id ORDER BY system_id
"""


def quality_summary(con: duckdb.DuckDBPyConnection, system_ids: Iterable[str], start: date,
                    end: date) -> pd.DataFrame:
    """Mevcut kalite alanlarının sayımı (istasyon-snapshot satırı). Yeni sınıflandırma üretilmez."""
    ids = _ids(system_ids)
    sql = QUALITY_SQL.format(ids=", ".join("?" for _ in ids), window=WINDOW_SQL)
    return run(con, sql, ids + _window(start, end))


# ------------------------------------------------------------------ zaman serisi ve zaman gösterimi

def bucket_series(df: pd.DataFrame, value_columns: Iterable[str], freq: str, time_column: str = "effective_collected_at",
                  group_column: str | None = "system_id") -> pd.DataFrame:
    """Snapshot değerlerini sabit zaman aralıklarına böler (aralıktaki snapshot'ların basit ortalaması).

    Gözlemi olmayan aralıklar NaN değerle tabloda kalır; `segment` kolonu kesintisiz aralık dizilerini
    numaralandırır, böylece grafik boşlukların iki yanını çizgiyle birleştirmez. Zaman ağırlıklandırılmaz.
    """
    values = list(value_columns)
    group_cols = [group_column] if group_column else []
    out_cols = [*group_cols, "bucket", *values, "snapshots", "segment"]
    data = df.dropna(subset=[time_column])
    if data.empty:
        return pd.DataFrame(columns=out_cols)
    # Oranlar None yüzünden object tipinde gelebilir; ortalama için sayısala çevrilir (None → NaN, 0 değil).
    data = data.assign(bucket=pd.to_datetime(data[time_column], utc=True).dt.floor(freq),
                       **{col: pd.to_numeric(data[col]) for col in values})
    frames = []
    groups = data.groupby(group_column) if group_column else [(None, data)]
    for key, part in groups:
        agg = part.groupby("bucket")[values].mean()
        agg["snapshots"] = part.groupby("bucket").size()
        full = pd.date_range(agg.index.min(), agg.index.max(), freq=freq, tz="UTC", name="bucket")
        agg = agg.reindex(full)
        agg["snapshots"] = agg["snapshots"].fillna(0).astype(int)
        observed = agg["snapshots"] > 0
        agg["segment"] = (observed & ~observed.shift(fill_value=False)).cumsum()
        agg = agg.reset_index()
        if group_column:
            agg.insert(0, group_column, key)
        frames.append(agg)
    return pd.concat(frames, ignore_index=True)[out_cols]


SHORT_SEGMENT_SHARE = 0.005     # grafiğin zaman aralığına göre; ~400 piksellik grafikte 2 piksel


def line_points(series: pd.DataFrame, value: str) -> pd.DataFrame:
    """bucket_series çıktısının (tek sistem) çizilebilir noktaları.

    `segment` bu değişkenin kesintisiz dizilerine göre yeniden numaralanır: snapshot'ı olup değeri bilinmeyen
    aralık da çizgiyi keser. `dot`: çizgi olarak görünmeyen dizinin (tek aralık veya grafiğe göre çok kısa)
    son noktası; grafikte ayrıca işaretlenir.
    """
    observed = (series["snapshots"] > 0) & series[value].notna()
    out = series.assign(segment=(observed & ~observed.shift(fill_value=False)).cumsum())[observed].copy()
    if out.empty:
        return out.assign(dot=pd.Series(dtype=bool))
    segments = out.groupby("segment")["bucket"]
    first, last = segments.transform("min"), segments.transform("max")
    out["dot"] = (out["bucket"] == last) & (last - first <= SHORT_SEGMENT_SHARE * (last.max() - first.min()))
    return out.reset_index(drop=True)


def hourly_heatmap(snapshots: pd.DataFrame, system_id: str, tz_name: str) -> pd.DataFrame:
    """Tek sistem için yerel takvim tarihi × yerel saat: o saatteki snapshot'ların ortalama total_bikes değeri.

    İlk ve son yerel tarih arasındaki her gün 24 satırdır; verisi olmayan saat NaN kalır (doldurulmaz). Yaz saati
    bitişinde tekrarlanan yerel saatin iki saati aynı hücrededir; başlangıcında atlanan saat boştur.
    """
    columns = ["local_date", "hour", "total_bikes", "snapshots"]
    part = snapshots[snapshots["system_id"] == system_id].dropna(subset=["effective_collected_at"])
    if part.empty:
        return pd.DataFrame(columns=columns)
    local = pd.to_datetime(part["effective_collected_at"], utc=True).dt.tz_convert(ZoneInfo(tz_name))
    data = pd.DataFrame({"local_date": local.dt.date, "hour": local.dt.hour,
                         "total_bikes": pd.to_numeric(part["total_bikes"])})
    cells = data.groupby(["local_date", "hour"]).agg(total_bikes=("total_bikes", "mean"),
                                                      snapshots=("total_bikes", "size"))
    days = [d.date() for d in pd.date_range(data["local_date"].min(), data["local_date"].max(), freq="D")]
    grid = cells.reindex(pd.MultiIndex.from_product([days, range(24)], names=["local_date", "hour"]))
    grid["snapshots"] = grid["snapshots"].fillna(0).astype(int)
    return grid.reset_index()[columns]


def hourly_coverage(snapshots: pd.DataFrame, start: date, end: date, now: datetime | None = None) -> pd.DataFrame:
    """Seçili aralığın her UTC saati için sistem başına snapshot sayısı (verisiz saat 0).

    Aralık [start 00:00Z, end+1 00:00Z) ile sınırlıdır; henüz gelmemiş saatler eksik sayılmaz.
    """
    columns = ["system_id", "bucket", "snapshots"]
    data = snapshots.dropna(subset=["effective_collected_at"])
    if data.empty:
        return pd.DataFrame(columns=columns)
    _, start_ts, end_ts = _window(start, end)
    hours = pd.to_datetime(data["effective_collected_at"], utc=True).dt.floor("h")
    now = now or datetime.now(timezone.utc)
    stop = max(pd.Timestamp(min(now, end_ts - timedelta(hours=1))).floor("h"), hours.max())
    full = pd.date_range(pd.Timestamp(start_ts), stop, freq="h", name="bucket")
    frames = []
    for system_id, part in hours.groupby(data["system_id"]):
        counts = part.value_counts().reindex(full, fill_value=0)
        frames.append(pd.DataFrame({"system_id": system_id, "bucket": full, "snapshots": counts.to_numpy()}))
    return pd.concat(frames, ignore_index=True)[columns]


def to_local(ts, tz_name: str):
    """UTC zaman damgasının sistemin yerel saatindeki karşılığı (sources.yaml → timezone)."""
    if ts is None or pd.isna(ts):
        return None
    return pd.Timestamp(ts).tz_convert(ZoneInfo(tz_name))


def data_age(latest_ts, now: datetime | None = None) -> timedelta | None:
    if latest_ts is None or pd.isna(latest_ts):
        return None
    now = now or datetime.now(timezone.utc)
    return now - pd.Timestamp(latest_ts).to_pydatetime()


def is_stale(age: timedelta | None) -> bool:
    """Veri "güncel değil" sayılır mı (yaş bilinmiyorsa evet)."""
    return age is None or age > STALE_AFTER


def format_age(age: timedelta | None) -> str:
    if age is None:
        return "bilinmiyor"
    seconds = int(age.total_seconds())
    if seconds < 0:
        return "0 dk"
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes = rem // 60
    parts = [f"{days} gün"] if days else []
    if hours or days:
        parts.append(f"{hours} sa")
    parts.append(f"{minutes} dk")
    return " ".join(parts)
