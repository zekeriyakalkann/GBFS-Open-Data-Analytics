"""src/dashboard/ testleri (queries.py ve app.py).

Sentetik Parquet dosyaları yalnızca pytest tmp_path altına, DuckDB COPY ile yazılır; dizin düzeni gerçek
katmanlarla aynıdır. Gerçek proje verisi okunmaz ve değiştirilmez. Uygulama testleri Streamlit AppTest ile,
GBFS_DASHBOARD_PROCESSED_DIR ortam değişkeni sentetik dizini gösterecek şekilde çalışır.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pandas as pd
import pytest
import yaml

from src.collectors.config_loader import DEFAULT_SOURCES_PATH, PROJECT_ROOT
from src.dashboard import charts, queries as q

DAY = date(2026, 12, 5)
APP = str(PROJECT_ROOT / "src" / "dashboard" / "app.py")


def ts(hhmmss: str, day: date = DAY) -> datetime:
    return datetime.fromisoformat(f"{day.isoformat()}T{hhmmss}").replace(tzinfo=timezone.utc)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


RAW_COLUMNS = ("topic VARCHAR, partition INTEGER, \"offset\" BIGINT, collection_id VARCHAR, system_id VARCHAR, "
               "source_last_updated TIMESTAMPTZ, collected_at TIMESTAMPTZ, value_sha256 VARCHAR, sha256_valid BOOLEAN")
SI_COLUMNS = ("system_id VARCHAR, station_id VARCHAR, name VARCHAR, lat DOUBLE, lon DOUBLE, capacity INTEGER, "
              "source_last_updated TIMESTAMPTZ, collection_id VARCHAR, collected_at TIMESTAMPTZ")
SS_COLUMNS = ("system_id VARCHAR, station_id VARCHAR, collection_id VARCHAR, num_bikes_available INTEGER, "
              "num_docks_available INTEGER, is_installed BOOLEAN, is_renting BOOLEAN, is_returning BOOLEAN, "
              "last_reported_quality VARCHAR, source_last_updated TIMESTAMPTZ, collected_at TIMESTAMPTZ")


class World:
    """Sentetik işlenmiş katman. Her snapshot kendi ham mesajıyla (aynı collection_id) yazılır."""

    def __init__(self) -> None:
        self.raw = {"station_information": [], "station_status": []}
        self.si: list[dict] = []
        self.ss: list[dict] = []
        self._offset = 0

    def _raw(self, feed: str, cid: str, system_id: str, slu: datetime, collected: datetime, content: str) -> None:
        self.raw[feed].append(dict(topic="t", partition=0, offset=self._offset, collection_id=cid, system_id=system_id,
                                   source_last_updated=slu, collected_at=collected, value_sha256=sha(content),
                                   sha256_valid=True))
        self._offset += 1

    def si_snapshot(self, system_id: str, slu: datetime, stations: list[dict], collected: datetime | None = None):
        collected = collected or slu + timedelta(seconds=5)
        cid = f"si-{system_id}-{slu.isoformat()}"
        self._raw("station_information", cid, system_id, slu, collected, cid)
        for st in stations:
            self.si.append(dict(system_id=system_id, station_id=st["id"], name=st.get("name", f"S{st['id']}"),
                                lat=st.get("lat", 41.0), lon=st.get("lon", 2.0), capacity=st.get("capacity", 20),
                                source_last_updated=slu, collection_id=cid, collected_at=collected))

    def ss_snapshot(self, system_id: str, slu: datetime, stations: list[dict], collected: datetime | None = None,
                    early_copy: datetime | None = None, replays: int = 0):
        collected = collected or slu + timedelta(seconds=5)
        cid = f"ss-{system_id}-{slu.isoformat()}"
        for _ in range(1 + replays):  # replay: aynı collection_id'li ham mesaj başka offset'lerde tekrar (12.8)
            self._raw("station_status", cid, system_id, slu, collected, cid)
        if early_copy is not None:  # aynı içerik, daha erken toplanmış başka bir çekim (effective = bu zaman)
            self._raw("station_status", cid + "-early", system_id, slu, early_copy, cid)
        for st in stations:
            self.ss.append(dict(system_id=system_id, station_id=st["id"], collection_id=cid,
                                num_bikes_available=st.get("bikes", 1), num_docks_available=st.get("docks", 1),
                                is_installed=st.get("installed", True), is_renting=st.get("renting", True),
                                is_returning=st.get("returning", True), last_reported_quality=st.get("quality", "OK"),
                                source_last_updated=slu, collected_at=collected))

    def write(self, root: Path) -> Path:
        processed = root / "processed"
        con = duckdb.connect(":memory:")
        con.execute("SET TimeZone = 'UTC'")
        for rows, columns, target in (
                (self.raw["station_information"], RAW_COLUMNS, processed / "raw_messages" / "station_information"),
                (self.raw["station_status"], RAW_COLUMNS, processed / "raw_messages" / "station_status"),
                (self.si, SI_COLUMNS, processed / "station_information"),
                (self.ss, SS_COLUMNS, processed / "station_status")):
            names = [c.strip().split(" ")[0].strip('"') for c in columns.split(",")]
            con.execute(f"CREATE OR REPLACE TEMP TABLE w ({columns})")
            con.executemany(f"INSERT INTO w VALUES ({', '.join('?' for _ in names)})",
                            [[r[n] for n in names] for r in rows])
            target.mkdir(parents=True, exist_ok=True)
            con.execute(f"COPY (SELECT *, CAST(timezone('UTC', collected_at) AS DATE) AS collected_date FROM w) "
                        f"TO '{target.as_posix()}' (FORMAT parquet, PARTITION_BY (collected_date), OVERWRITE_OR_IGNORE)")
        con.close()
        return processed


def stations(n: int, **kw) -> list[dict]:
    return [dict(id=str(i), **kw) for i in range(1, n + 1)]


def tree_digest(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file()}


@pytest.fixture
def basic(tmp_path):
    """İki sistem: bicing (karışık durumlar) ve docomo_tokyo; bicing'de saat 10:00 ve 10:30 snapshot'ları."""
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), [
        dict(id="1", name="Plaça", lat=41.39, lon=2.17), dict(id="2", name="Diagonal", lat=41.40, lon=2.15),
        dict(id="3", name="Port", lat=41.37, lon=2.18), dict(id="4", name="Kapalı", lat=41.38, lon=2.16)])
    w.si_snapshot("docomo_tokyo", ts("09:00:00"), stations(2, lat=35.6, lon=139.7))
    w.ss_snapshot("bicing", ts("10:00:00"), [
        dict(id="1", bikes=0, docks=10), dict(id="2", bikes=4, docks=6), dict(id="3", bikes=6, docks=0),
        dict(id="4", bikes=9, docks=1, installed=False, renting=False, returning=False, quality="ANOMALOUS")])
    w.ss_snapshot("bicing", ts("10:30:00"), [
        dict(id="1", bikes=2, docks=8), dict(id="2", bikes=4, docks=6), dict(id="3", bikes=6, docks=0),
        dict(id="4", bikes=9, docks=1, installed=True, renting=False, quality="STALE"),
        dict(id="5", bikes=3, docks=3)])  # 5: SI'da yok → si_matched false, koordinat NULL
    w.ss_snapshot("docomo_tokyo", ts("10:10:00"), [dict(id="1", bikes=5, docks=0), dict(id="2", bikes=0, docks=7)])
    return w.write(tmp_path)


@pytest.fixture
def con(basic):
    connection = q.connect(basic)
    yield connection
    connection.close()


# ------------------------------------------------------------------ metrik formülleri

def test_compute_kpis_formulas():
    k = q.compute_kpis(dict(total_stations=10, active_stations=8, total_bikes=40, active_with_docks=8,
                            total_docks=60, empty_stations=2, full_stations=1))
    assert k["total_stations"] == 10 and k["active_stations"] == 8 and k["total_bikes"] == 40
    assert k["avg_bikes_per_station"] == pytest.approx(5.0)
    assert k["total_docks"] == 60
    assert k["occupancy_rate"] == pytest.approx(40 / 100)
    assert k["empty_station_ratio"] == pytest.approx(2 / 8)
    assert k["full_station_ratio"] == pytest.approx(1 / 8)
    assert k["docks_unknown_stations"] == 0


def test_snapshot_kpis_use_only_active_stations(con):
    snaps = q.snapshot_counts(con, ["bicing"], DAY, DAY)
    first = snaps[snaps["source_last_updated"] == ts("10:00:00")].iloc[0]
    # Aktif: 1, 2, 3 (4 kurulu değil). Bisiklet 0+4+6, boş yer 10+6+0.
    assert (first["total_stations"], first["active_stations"]) == (4, 3)
    assert first["total_bikes"] == 10 and first["total_docks"] == 16
    assert first["avg_bikes_per_station"] == pytest.approx(10 / 3)
    assert first["occupancy_rate"] == pytest.approx(10 / 26)
    assert first["empty_station_ratio"] == pytest.approx(1 / 3)
    assert first["full_station_ratio"] == pytest.approx(1 / 3)
    second = snaps[snaps["source_last_updated"] == ts("10:30:00")].iloc[0]
    # 4: kurulu ama kiralamıyor → aktif değil (is_installed AND is_renting).
    assert (second["total_stations"], second["active_stations"], second["total_bikes"]) == (5, 4, 15)


def test_null_docks_are_not_counted_as_zero(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(3))
    w.ss_snapshot("bicing", ts("10:00:00"), [dict(id="1", bikes=2, docks=8), dict(id="2", bikes=5, docks=None),
                                              dict(id="3", bikes=0, docks=0)])
    con = q.connect(w.write(tmp_path))
    row = q.snapshot_counts(con, ["bicing"], DAY, DAY).iloc[0]
    assert row["active_stations"] == 3 and row["total_bikes"] == 7       # bisiklet ölçüleri bütün aktiflerde
    assert row["avg_bikes_per_station"] == pytest.approx(7 / 3)
    assert row["docks_unknown_stations"] == 1                             # NULL dock sayısı gösterilir
    assert row["total_docks"] == 8                                        # NULL sıfır sayılmaz, toplama girmez
    # Onaylı formül: SUM(bikes) / (SUM(bikes) + SUM(docks)); NULL dock'lu istasyonun 5 bisikleti korunur.
    assert row["occupancy_rate"] == pytest.approx(7 / (7 + 8))
    assert row["occupancy_rate"] != pytest.approx(2 / (2 + 8))
    assert row["full_station_ratio"] == pytest.approx(1 / 3)              # NULL dolu sayılmaz; payda bütün aktifler
    assert row["empty_station_ratio"] == pytest.approx(1 / 3)


def test_null_docks_station_is_not_full(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(2))
    w.ss_snapshot("bicing", ts("10:00:00"), [dict(id="1", bikes=3, docks=None), dict(id="2", bikes=1, docks=4)])
    con = q.connect(w.write(tmp_path))
    row = q.snapshot_counts(con, ["bicing"], DAY, DAY).iloc[0]
    assert row["full_station_ratio"] == 0.0 and row["total_docks"] == 4
    assert row["occupancy_rate"] == pytest.approx(4 / (4 + 4))
    latest = q.latest_snapshots(q.snapshot_counts(con, ["bicing"], DAY, DAY)).iloc[0]
    table = q.station_table(con, "bicing", latest["source_last_updated"], latest["collected_date"])
    assert q.stations_without_docks(table).empty


def test_all_docks_null_gives_unknown_not_zero():
    k = q.compute_kpis(dict(total_stations=2, active_stations=2, total_bikes=5, active_with_docks=0,
                            total_docks=None, empty_stations=0, full_stations=0))
    # Hiçbir dock bilinmiyor: SUM(docks) NULL → toplam ve occupancy bilinmiyor (0 değil).
    assert k["total_docks"] is None and k["occupancy_rate"] is None
    assert k["full_station_ratio"] == 0.0                                 # 0 dolu / 2 aktif; NULL dolu sayılmaz
    assert k["docks_unknown_stations"] == 2 and k["avg_bikes_per_station"] == pytest.approx(2.5)
    k = q.compute_kpis(dict(total_stations=2, active_stations=2, total_bikes=5, active_with_docks=0,
                            total_docks=float("nan"), empty_stations=0, full_stations=0))
    assert k["total_docks"] is None and k["occupancy_rate"] is None


def test_zero_division_is_safe():
    k = q.compute_kpis(dict(total_stations=3, active_stations=0, total_bikes=None, active_with_docks=0,
                            total_docks=None, empty_stations=0, full_stations=0))
    assert k["total_bikes"] == 0
    for key in ("avg_bikes_per_station", "occupancy_rate", "empty_station_ratio", "full_station_ratio"):
        assert k[key] is None
    # bisiklet ve boş yer ikisi de 0 → occupancy paydası 0
    k = q.compute_kpis(dict(total_stations=1, active_stations=1, total_bikes=0, active_with_docks=1,
                            total_docks=0, empty_stations=1, full_stations=1))
    assert k["occupancy_rate"] is None and k["empty_station_ratio"] == 1.0


def test_no_active_station_snapshot(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(2))
    w.ss_snapshot("bicing", ts("10:00:00"), stations(2, installed=False, renting=False))
    row = q.snapshot_counts(q.connect(w.write(tmp_path)), ["bicing"], DAY, DAY).iloc[0]
    assert row["total_stations"] == 2 and row["active_stations"] == 0 and row["total_bikes"] == 0
    assert row["avg_bikes_per_station"] is None and row["occupancy_rate"] is None


# ------------------------------------------------------------------ boş veri ve tarih aralığı

def test_empty_range_returns_empty_frames(con):
    snaps = q.snapshot_counts(con, ["bicing"], DAY + timedelta(days=3), DAY + timedelta(days=4))
    assert snaps.empty and set(q.KPI_COLUMNS) <= set(snaps.columns)
    assert q.latest_snapshots(snaps).empty
    assert q.bucket_series(snaps, ["total_bikes"], "15min").empty
    assert q.quality_summary(con, ["bicing"], DAY + timedelta(days=3), DAY + timedelta(days=3)).empty


def test_unknown_system_has_no_rows(con):
    assert q.snapshot_counts(con, ["citi_bike"], DAY, DAY).empty
    assert q.date_bounds(con, ["citi_bike"]).empty


def test_date_window_uses_effective_collected_at(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00", DAY - timedelta(days=1)), stations(1))
    w.ss_snapshot("bicing", ts("23:59:00", DAY - timedelta(days=1)), stations(1, bikes=1))
    w.ss_snapshot("bicing", ts("10:00:00"), stations(1, bikes=2))
    con = q.connect(w.write(tmp_path))
    assert list(q.snapshot_counts(con, ["bicing"], DAY, DAY)["total_bikes"]) == [2]
    assert list(q.snapshot_counts(con, ["bicing"], DAY - timedelta(days=1), DAY)["total_bikes"]) == [1, 2]


def _bikes(con, start: date, end: date) -> list:
    return list(q.snapshot_counts(con, ["bicing"], start, end)["total_bikes"])


def test_date_window_normal_range_and_outside_records(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00", DAY - timedelta(days=2)), stations(1))
    w.ss_snapshot("bicing", ts("12:00:00", DAY - timedelta(days=2)), stations(1, bikes=1))   # aralık öncesi
    w.ss_snapshot("bicing", ts("08:00:00"), stations(1, bikes=2))
    w.ss_snapshot("bicing", ts("20:00:00"), stations(1, bikes=3))
    w.ss_snapshot("bicing", ts("06:00:00", DAY + timedelta(days=2)), stations(1, bikes=4))   # aralık sonrası
    con = q.connect(w.write(tmp_path))
    assert _bikes(con, DAY, DAY) == [2, 3]
    assert _bikes(con, DAY - timedelta(days=2), DAY + timedelta(days=2)) == [1, 2, 3, 4]
    assert _bikes(con, DAY + timedelta(days=1), DAY + timedelta(days=1)) == []


def test_date_window_upper_boundary_is_half_open(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(1))
    w.ss_snapshot("bicing", ts("23:59:00"), stations(1, bikes=1), collected=ts("23:59:59.999999"))
    w.ss_snapshot("bicing", ts("23:59:30"), stations(1, bikes=2), collected=ts("00:00:00", DAY + timedelta(days=1)))
    con = q.connect(w.write(tmp_path))
    assert _bikes(con, DAY, DAY) == [1]                                   # son mikrosaniye dahil
    assert _bikes(con, DAY + timedelta(days=1), DAY + timedelta(days=1)) == [2]   # ertesi gün 00:00 orada


def test_date_window_keeps_late_collected_copy(tmp_path):
    # İşlenmiş satır 3 gün sonra toplanan kopyadan (collected_date = DAY+3), içerik DAY'de görülmüştü.
    late = ts("11:00:00", DAY + timedelta(days=3))
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(1))
    w.ss_snapshot("bicing", ts("10:00:00"), stations(1, bikes=7), collected=late, early_copy=ts("23:00:00"))
    con = q.connect(w.write(tmp_path))
    snaps = q.snapshot_counts(con, ["bicing"], DAY, DAY)
    assert list(snaps["total_bikes"]) == [7]
    assert snaps.iloc[0]["effective_collected_at"] == ts("23:00:00")
    assert pd.Timestamp(snaps.iloc[0]["collected_date"]).date() == DAY + timedelta(days=3)
    assert list(q.station_series(con, "bicing", "1", DAY, DAY)["num_bikes_available"]) == [7]
    assert q.quality_summary(con, ["bicing"], DAY, DAY).iloc[0]["rows"] == 1
    assert _bikes(con, DAY + timedelta(days=3), DAY + timedelta(days=3)) == []   # effective günü DAY
    bounds = q.date_bounds(con, ["bicing"]).iloc[0]
    assert (pd.Timestamp(bounds["first_date"]).date(), pd.Timestamp(bounds["last_date"]).date()) == (
        DAY, DAY + timedelta(days=3))


def test_date_window_keeps_replayed_late_copy(tmp_path):
    # Replay: seçilen çekimin ham mesajı birden fazla offset'te (12.8); çekim 5 gün sonra; içerik DAY'de görülmüştü.
    late = ts("02:00:00", DAY + timedelta(days=5))
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(1))
    w.ss_snapshot("bicing", ts("10:00:00"), stations(1, bikes=1))
    w.ss_snapshot("bicing", ts("10:05:00"), stations(1, bikes=9), collected=late, early_copy=ts("10:05:30"),
                  replays=2)
    con = q.connect(w.write(tmp_path))
    snaps = q.snapshot_counts(con, ["bicing"], DAY, DAY)
    assert list(snaps["total_bikes"]) == [1, 9] and list(snaps["total_stations"]) == [1, 1]   # tekrar sayılmaz
    assert q.latest_update(con, ["bicing"]).iloc[0]["effective_collected_at"] == ts("10:05:30")


def test_empty_processed_layer_raises_friendly_error(tmp_path):
    (tmp_path / "processed" / "station_status").mkdir(parents=True)
    with pytest.raises(q.DashboardDataError, match="Parquet dosyası bulunamadı"):
        q.connect(tmp_path / "processed")


def test_queries_do_not_write_to_processed_layer(basic):
    before = tree_digest(basic)
    con = q.connect(basic)
    snaps = q.snapshot_counts(con, ["bicing", "docomo_tokyo"], DAY, DAY)
    latest = q.latest_snapshots(snaps).iloc[0]
    q.station_table(con, latest["system_id"], latest["source_last_updated"], latest["collected_date"])
    q.quality_summary(con, ["bicing"], DAY, DAY)
    q.latest_update(con, ["bicing"])
    con.close()
    assert tree_digest(basic) == before
    assert not list(basic.parent.rglob("*.duckdb"))


# ------------------------------------------------------------------ docomo kısıtları

def test_comparison_table_hides_docomo_dock_metrics(con):
    latest = q.latest_snapshots(q.snapshot_counts(con, ["bicing", "docomo_tokyo"], DAY, DAY))
    table = q.comparison_table(latest).set_index("system_id")
    assert "total_bikes" not in table.columns and "total_docks" not in table.columns
    for col in q.COMPARABLE_DOCK_METRICS:
        assert table.loc["docomo_tokyo", col] is None
        assert table.loc["bicing", col] is not None
    # Karşılaştırılabilir ölçüler docomo için de var.
    assert table.loc["docomo_tokyo", "active_stations"] == 2
    assert table.loc["docomo_tokyo", "empty_station_ratio"] == pytest.approx(0.5)
    # docomo'nun kendi KPI'ları hesaplanmaya devam eder (yalnızca karşılaştırılmaz).
    docomo = latest.set_index("system_id").loc["docomo_tokyo"]
    assert docomo["occupancy_rate"] == pytest.approx(5 / 12) and docomo["full_station_ratio"] == pytest.approx(0.5)


def test_docomo_constraint_sets():
    assert "docomo_tokyo" in q.DOCK_NOT_COMPARABLE
    assert "docomo_tokyo" in q.CAPACITY_NOT_PHYSICAL and "docomo_tokyo" in q.ACTIVITY_FLAGS_UNVERIFIED
    assert not {"citi_bike", "bicing"} & (q.DOCK_NOT_COMPARABLE | q.CAPACITY_NOT_PHYSICAL)


# ------------------------------------------------------------------ istasyonlar ve harita

def test_station_table_and_map_filter_null_coordinates(con):
    latest = q.latest_snapshots(q.snapshot_counts(con, ["bicing"], DAY, DAY)).iloc[0]
    table = q.station_table(con, "bicing", latest["source_last_updated"], latest["collected_date"])
    assert list(table["station_id"]) == ["1", "2", "3", "4", "5"]
    unmatched = table.set_index("station_id").loc["5"]
    assert not unmatched["si_matched"] and pd.isna(unmatched["lat"])
    points = q.map_points(table)
    assert list(points["station_id"]) == ["1", "2", "3", "4"]
    assert points["lat"].notna().all() and points["lon"].notna().all()
    assert list(table["active"]) == [True, True, True, False, True]


def test_map_points_handles_missing_and_empty():
    df = pd.DataFrame({"station_id": ["a", "b", "c"], "lat": [1.0, None, 2.0], "lon": [1.0, 2.0, None]})
    assert list(q.map_points(df)["station_id"]) == ["a"]
    assert q.map_points(pd.DataFrame()).empty


def test_station_lists_use_active_stations(con):
    latest = q.latest_snapshots(q.snapshot_counts(con, ["bicing"], DAY, DAY)).iloc[0]
    table = q.station_table(con, "bicing", latest["source_last_updated"], latest["collected_date"])
    assert list(q.top_bike_stations(table, 2)["station_id"]) == ["3", "2"]   # 4 (9 bisiklet) aktif değil
    assert list(q.stations_without_bikes(table)["station_id"]) == []
    assert list(q.stations_without_docks(table)["station_id"]) == ["3"]


def test_map_status_separates_empty_and_inactive():
    df = pd.DataFrame({"num_bikes_available": [3, 0, 4, 0], "active": [True, True, False, False]}, index=[7, 8, 9, 10])
    status = q.map_status(df)
    # Aktif olmayan istasyon, bisikleti olsa da olmasa da "bisikletsiz aktif istasyon" sayılmaz.
    assert list(status) == ["available", "empty", "inactive", "inactive"]
    assert list(status.index) == [7, 8, 9, 10] and set(status) <= set(q.MAP_STATUSES)


def station_frame(rows: list[tuple]) -> pd.DataFrame:
    """(bisiklet, boş park yeri, aktif, kapasite) satırlarından istasyon tablosu."""
    return pd.DataFrame(rows, columns=["num_bikes_available", "num_docks_available", "active", "capacity"])


def test_station_distribution_fill_rules():
    dist = q.station_distribution(station_frame([
        (0, 10, True, 99), (3, 7, True, 99), (5, 5, True, 99), (10, 0, True, 99),
        (4, None, True, 20),        # dock NULL: doluluk bilinmiyor, 0 sayılmaz
        (0, 0, True, 20),           # payda 0
        (9, 1, False, 20)]), "bicing")                                     # aktif değil
    assert dist.kind == "fill"
    assert (dist.included, dist.docks_unknown, dist.zero_total) == (4, 1, 1)
    # capacity (99) payda olsaydı bütün istasyonlar ilk aralıklara düşerdi. 3/10 tam sınırda: %30–40; 10/10: son aralık.
    assert list(dist.bins["stations"]) == [1, 0, 0, 1, 0, 1, 0, 0, 0, 1]
    assert dist.bins["lower"].iloc[0] == 0 and dist.bins["upper"].iloc[-1] == 1


def test_station_distribution_bin_edges_are_exact():
    # Her istasyon kendi aralığının alt sınırında: kayan nokta hatası istasyonu bir alttaki aralığa düşürmez.
    for total in (10, 20, 30, 70):
        rows = [(total * k // 10, total - total * k // 10, True, 1) for k in range(10)]
        assert list(q.station_distribution(station_frame(rows), "citi_bike").bins["stations"]) == [1] * 10


def test_station_distribution_docomo_uses_bike_counts():
    rows = [(0, None, True, 5), (0, 0, True, 5), (2, 9, True, 5), (3, 1, False, 5)]
    dist = q.station_distribution(station_frame(rows), "docomo_tokyo")
    # Park yeri hiç kullanılmaz: dock'u NULL veya paydası 0 olan istasyon da dağılımdadır.
    assert dist.kind == "bikes" and (dist.included, dist.docks_unknown, dist.zero_total) == (3, 0, 0)
    assert list(dist.bins["lower"]) == [0, 1, 2] and list(dist.bins["stations"]) == [2, 0, 1]
    wide = q.station_distribution(station_frame([(b, 1, True, 5) for b in (0, 4, 5, 86)]), "docomo_tokyo").bins
    assert len(wide) <= q.MAX_BIKE_BINS and wide["stations"].sum() == 4
    assert tuple(wide.iloc[0]) == (0, 4, 2) and wide["lower"].iloc[-1] <= 86 <= wide["upper"].iloc[-1]


def test_station_distribution_without_active_stations():
    for system_id, kind in (("bicing", "fill"), ("docomo_tokyo", "bikes")):
        for df in (station_frame([(1, 1, False, 5)]), pd.DataFrame()):
            dist = q.station_distribution(df, system_id)
            assert dist.kind == kind and dist.included == 0 and dist.bins.empty


# ------------------------------------------------------------------ zaman serisi

def test_bucket_series_keeps_gaps_and_uses_snapshot_mean():
    df = pd.DataFrame({"system_id": ["A"] * 4,
                       "effective_collected_at": [ts("10:00:00"), ts("10:05:00"), ts("10:10:00"), ts("11:01:00")],
                       "total_bikes": [10, 20, 30, 7]})
    out = q.bucket_series(df, ["total_bikes"], "15min")
    assert list(out["bucket"]) == [ts("10:00:00"), ts("10:15:00"), ts("10:30:00"), ts("10:45:00"), ts("11:00:00")]
    assert list(out["snapshots"]) == [3, 0, 0, 0, 1]
    assert out["total_bikes"].iloc[0] == pytest.approx(20.0)              # snapshot ortalaması
    assert out["total_bikes"].iloc[1:4].isna().all()                       # boşluk NaN, 0 değil
    observed = out[out["snapshots"] > 0]
    assert observed["segment"].nunique() == 2                             # boşluğun iki yanı ayrı çizgi


def test_bucket_series_per_system_ranges_are_independent():
    df = pd.DataFrame({"system_id": ["A", "A", "B"],
                       "effective_collected_at": [ts("10:00:00"), ts("10:15:00"), ts("12:00:00")],
                       "total_bikes": [1, 2, 3]})
    out = q.bucket_series(df, ["total_bikes"], "15min")
    assert len(out[out["system_id"] == "A"]) == 2 and len(out[out["system_id"] == "B"]) == 1
    assert (out["snapshots"] > 0).all()


def test_bucket_series_object_column_with_none():
    # Oranlar bölünemeyen snapshot'ta None'dır ve kolon object tipinde gelir.
    df = pd.DataFrame({"system_id": ["A"] * 4,
                       "effective_collected_at": [ts("10:00:00"), ts("10:05:00"), ts("10:15:00"), ts("10:30:00")],
                       "empty_station_ratio": pd.Series([0.2, None, None, 0.4], dtype="object"),
                       "full_station_ratio": pd.Series([None] * 4, dtype="object")})
    out = q.bucket_series(df, ["empty_station_ratio", "full_station_ratio"], "15min")
    assert out["empty_station_ratio"].iloc[0] == pytest.approx(0.2)       # None ortalamaya 0 olarak girmez
    assert pd.isna(out["empty_station_ratio"].iloc[1]) and out["empty_station_ratio"].iloc[2] == pytest.approx(0.4)
    assert out["full_station_ratio"].isna().all()
    assert all(out[c].dtype == "float64" for c in ("empty_station_ratio", "full_station_ratio"))   # object kalmaz
    assert list(out["snapshots"]) == [2, 1, 1]                            # snapshot var, değeri bilinmiyor


def _series(values: list, snapshots: list[int]) -> pd.DataFrame:
    return pd.DataFrame({"bucket": pd.date_range(ts("10:00:00"), periods=len(values), freq="15min"),
                         "v": values, "snapshots": snapshots, "segment": 1})


def test_line_points_break_at_gaps_and_unknown_values():
    nan = float("nan")
    out = q.line_points(_series([1, 2, nan, 4, nan, 6, 7], [1, 1, 0, 1, 2, 1, 1]), "v")
    assert list(out["v"]) == [1, 2, 4, 6, 7]                              # boşluk doldurulmaz
    assert list(out["segment"]) == [1, 1, 2, 3, 3]                        # snapshot'ı olan bilinmeyen değer de keser
    assert list(out["dot"]) == [False, False, True, False, False]         # tek başına kalan aralık nokta


def test_line_points_marks_segments_too_short_to_see():
    values = [1.0, 2.0] + [float("nan")] * 500 + [3.0] * 100
    out = q.line_points(_series(values, [0 if v != v else 1 for v in values]), "v")
    # İki aralıklık dizi, bu genişlikteki grafikte çizgi olarak seçilmez: son noktası işaretlenir.
    assert list(out["dot"][:3]) == [False, True, False] and out["dot"].sum() == 1


def test_line_points_single_and_empty():
    assert list(q.line_points(_series([5], [1]), "v")["dot"]) == [True]
    empty = q.line_points(_series([float("nan")] * 2, [1, 0]), "v")
    assert empty.empty and "dot" in empty.columns


def _snapshots(rows: list[tuple]) -> pd.DataFrame:
    """(system_id, effective_collected_at, total_bikes) satırları."""
    return pd.DataFrame(rows, columns=["system_id", "effective_collected_at", "total_bikes"])


def test_hourly_heatmap_uses_local_time_and_keeps_gaps():
    cells = q.hourly_heatmap(_snapshots([
        ("docomo_tokyo", ts("14:10:00"), 10), ("docomo_tokyo", ts("14:50:00"), 20),     # Tokyo 23:10 ve 23:50
        ("docomo_tokyo", ts("15:05:00"), 40),                                           # Tokyo ertesi gün 00:05
        ("citi_bike", ts("14:20:00"), 999)]), "docomo_tokyo", "Asia/Tokyo")
    next_day = DAY + timedelta(days=1)
    assert len(cells) == 48 and list(dict.fromkeys(cells["local_date"])) == [DAY, next_day]
    grid = cells.set_index(["local_date", "hour"])
    assert grid.loc[(DAY, 23), "total_bikes"] == pytest.approx(15.0) and grid.loc[(DAY, 23), "snapshots"] == 2
    assert grid.loc[(next_day, 0), "total_bikes"] == 40
    assert cells["total_bikes"].notna().sum() == 2 and cells["snapshots"].sum() == 3    # diğer saatler boş, 0 değil


def test_hourly_heatmap_keeps_days_without_data():
    cells = q.hourly_heatmap(_snapshots([("bicing", ts("10:00:00"), 1),
                                         ("bicing", ts("10:00:00", DAY + timedelta(days=2)), 2)]), "bicing", "Europe/Madrid")
    middle = cells[cells["local_date"] == DAY + timedelta(days=1)]
    assert len(cells) == 72 and len(middle) == 24 and middle["total_bikes"].isna().all()


def test_hourly_heatmap_daylight_saving_changes():
    # 01.11.2026: New York 02:00 EDT → 01:00 EST. 05:30Z ve 06:30Z aynı yerel saattir (01:30).
    end = date(2026, 11, 1)
    cells = q.hourly_heatmap(_snapshots([("citi_bike", ts("05:30:00", end), 10), ("citi_bike", ts("06:30:00", end), 30)]),
                             "citi_bike", "America/New_York").set_index(["local_date", "hour"])
    assert len(cells) == 24
    assert cells.loc[(end, 1), "total_bikes"] == pytest.approx(20.0) and cells.loc[(end, 1), "snapshots"] == 2
    # 08.03.2026: 02:00 EST → 03:00 EDT. 02 saati o gün yoktur, boş kalır.
    start = date(2026, 3, 8)
    cells = q.hourly_heatmap(_snapshots([("citi_bike", ts("06:30:00", start), 10), ("citi_bike", ts("07:30:00", start), 30)]),
                             "citi_bike", "America/New_York").set_index(["local_date", "hour"])
    assert cells.loc[(start, 1), "total_bikes"] == 10 and cells.loc[(start, 3), "total_bikes"] == 30
    assert pd.isna(cells.loc[(start, 2), "total_bikes"]) and cells.loc[(start, 2), "snapshots"] == 0


def test_hourly_heatmap_unknown_values_and_missing_system():
    snaps = _snapshots([("bicing", ts("10:00:00"), None), ("bicing", ts("11:00:00"), 5)])
    snaps["total_bikes"] = snaps["total_bikes"].astype("object").where(snaps["total_bikes"].notna(), None)
    cells = q.hourly_heatmap(snaps, "bicing", "Europe/Madrid").set_index("hour")
    assert pd.isna(cells.loc[11, "total_bikes"]) and cells.loc[12, "total_bikes"] == 5
    assert q.hourly_heatmap(snaps, "citi_bike", "America/New_York").empty


def test_hourly_coverage_counts_and_gaps():
    out = q.hourly_coverage(_snapshots([
        ("A", ts("01:00:00"), 1), ("A", ts("01:59:59"), 1), ("A", ts("04:00:00"), 1), ("B", ts("02:30:00"), 1)]),
        DAY, DAY, now=ts("12:00:00", DAY + timedelta(days=3)))
    a, b = (out[out["system_id"] == s].reset_index(drop=True) for s in "AB")
    assert len(a) == len(b) == 24 and a["bucket"].iloc[0] == ts("00:00:00") and a["bucket"].iloc[-1] == ts("23:00:00")
    assert list(a["snapshots"][:5]) == [0, 2, 0, 0, 1] and a["snapshots"].sum() == 3   # verisiz saat 0 olarak kalır
    assert list(b["snapshots"][:4]) == [0, 0, 1, 0] and b["snapshots"].sum() == 1


def test_hourly_coverage_excludes_future_hours():
    snaps = _snapshots([("A", ts("01:00:00"), 1)])
    out = q.hourly_coverage(snaps, DAY - timedelta(days=1), DAY, now=ts("03:20:00"))
    assert len(out) == 24 + 4 and out["bucket"].max() == ts("03:00:00")   # 04:00'ten sonrası henüz gelmedi
    late = q.hourly_coverage(snaps, DAY, DAY, now=ts("00:10:00"))         # saat geri kalsa da veri kesilmez
    assert late["bucket"].max() == ts("01:00:00") and late["snapshots"].sum() == 1
    assert q.hourly_coverage(snaps.iloc[:0], DAY, DAY).empty


def test_station_series_filters_station_and_window(con):
    series = q.station_series(con, "bicing", "1", DAY, DAY)
    assert list(series["num_bikes_available"]) == [0, 2]
    assert list(series["effective_collected_at"]) == [ts("10:00:05"), ts("10:30:05")]
    assert q.station_series(con, "bicing", "yok", DAY, DAY).empty


# ------------------------------------------------------------------ son güncelleme ve zaman gösterimi

def test_latest_update_is_max_effective_collected_at(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(1))
    w.ss_snapshot("bicing", ts("10:00:00"), stations(1))
    # Son snapshot 10:05'te toplandı ama aynı içerik 10:04:30'da da gelmişti: effective = 10:04:30.
    w.ss_snapshot("bicing", ts("10:04:00"), stations(1), collected=ts("10:05:00"), early_copy=ts("10:04:30"))
    con = q.connect(w.write(tmp_path))
    got = q.latest_update(con, ["bicing"]).iloc[0]
    assert got["effective_collected_at"] == ts("10:04:30")
    assert got["source_last_updated"] == ts("10:04:00")


def test_latest_update_is_per_system_without_partition_assumption(tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(1))
    w.si_snapshot("docomo_tokyo", ts("09:00:00"), stations(1))
    # docomo toplaması 4 gün önce durmuş; bicing'in son bölümündeki satır eski bir içeriğin geç kopyası.
    w.ss_snapshot("docomo_tokyo", ts("10:00:00", DAY - timedelta(days=4)), stations(1))
    w.ss_snapshot("bicing", ts("12:00:00", DAY - timedelta(days=3)), stations(1))
    w.ss_snapshot("bicing", ts("08:00:00", DAY - timedelta(days=5)), stations(1, bikes=2),
                  collected=ts("10:00:00"), early_copy=ts("08:00:10", DAY - timedelta(days=5)))
    con = q.connect(w.write(tmp_path))
    got = q.latest_update(con, ["bicing", "docomo_tokyo"]).set_index("system_id")["effective_collected_at"]
    assert got["bicing"] == ts("12:00:05", DAY - timedelta(days=3))
    assert got["docomo_tokyo"] == ts("10:00:05", DAY - timedelta(days=4))


def test_data_age_and_local_time():
    latest = pd.Timestamp(ts("10:00:00"))
    assert q.data_age(latest, now=ts("10:45:00")) == timedelta(minutes=45)
    assert q.data_age(latest, now=ts("10:45:00")) > q.STALE_AFTER
    assert q.data_age(None) is None and q.format_age(None) == "bilinmiyor"
    assert q.format_age(timedelta(days=1, hours=2, minutes=3)) == "1 gün 2 sa 3 dk"
    local = q.to_local(latest, "Asia/Tokyo")
    assert local.hour == 19 and local.tz_convert("UTC") == latest


def test_is_stale_threshold():
    assert not q.is_stale(q.STALE_AFTER) and not q.is_stale(timedelta(0))
    assert q.is_stale(q.STALE_AFTER + timedelta(seconds=1))
    assert q.is_stale(None)                                               # yaş bilinmiyorsa güncel denmez


def test_load_systems_matches_sources_yaml():
    data = yaml.safe_load(DEFAULT_SOURCES_PATH.read_text(encoding="utf-8"))
    systems = q.load_systems()
    assert [s.system_id for s in systems] == [s["system_id"] for s in data["sources"]]
    for system, raw in zip(systems, data["sources"]):
        assert (system.country, system.city, system.timezone) == (raw["country"], raw["city"], raw["timezone"])
        assert system.attribution == raw["license"]["attribution"]


# ------------------------------------------------------------------ Streamlit uygulaması (AppTest)

def _app(monkeypatch, processed: Path):
    from streamlit.testing.v1 import AppTest
    monkeypatch.setenv("GBFS_DASHBOARD_PROCESSED_DIR", str(processed))
    at = AppTest.from_file(APP, default_timeout=120)
    at.run()
    return at


def _unescape(text: str) -> str:
    out, skip = [], False
    for ch in text:
        if ch == "\\" and not skip:
            skip = True
            continue
        out.append(ch)
        skip = False
    return "".join(out)


def _attributions_shown(at) -> bool:
    shown = " ".join(_unescape(m.value) for m in at.markdown)
    return all(s.attribution in shown for s in q.load_systems())


def test_app_runs_every_section_without_exception(monkeypatch, basic):
    at = _app(monkeypatch, basic)
    assert not at.exception and not at.error
    labels = {m.label for m in at.metric}
    assert {"Toplam istasyon", "Aktif istasyon", "Kullanılabilir bisiklet", "İstasyon başına ort. bisiklet",
            "Kullanılabilir boş park yeri", "Occupancy rate", "Boş istasyon oranı", "Dolu istasyon oranı"} <= labels
    assert any("Veri güncel değil" in w.value for w in at.warning)        # sentetik veri eski
    assert any("docomo" in w.value and "karşılaştırılmaz" in w.value for w in at.warning)
    assert any("doğrulanmadı" in w.value and "is_installed" in w.value for w in at.warning)
    assert _attributions_shown(at)
    for section in ("Harita", "İstasyonlar", "Zaman serileri", "Veri kalitesi"):
        at.sidebar.radio[0].set_value(section).run()
        assert not at.exception, section
        assert not at.error, section
        assert _attributions_shown(at), section
        if section == "Harita":
            assert len(at.get("deck_gl_json_chart")) == 1                 # st.pydeck_chart
    assert any("fiziksel kapasite ihlali anlamına gelmez" in w.value for w in at.warning)


def _section(at, name: str):
    at.sidebar.radio[0].set_value(name).run()
    assert not at.exception and not at.error, name
    return at


def _text(at) -> str:
    return "\n".join(e.value for kind in (at.markdown, at.caption, at.warning, at.info, at.subheader) for e in kind)


def _focus(at, system_id: str):
    [s for s in at.sidebar.selectbox if s.label.startswith("İstasyon görünümü")][0].set_value(system_id).run()
    assert not at.exception and not at.error, system_id
    return at


def _charts(at) -> list[dict]:
    return [json.loads(c.proto.spec) for c in at.get("vega_lite_chart")]


def _deck(at) -> tuple[dict, dict]:
    chart = at.get("deck_gl_json_chart")[0]
    return json.loads(chart.proto.json), json.loads(chart.proto.tooltip)


def _deck_path(node, path: tuple = ()) -> tuple | None:
    """Haritanın sayfa ağacındaki yeri."""
    for key, child in getattr(node, "children", {}).items():
        if getattr(child, "type", None) == "deck_gl_json_chart":
            return *path, key
        found = _deck_path(child, (*path, key))
        if found:
            return found
    return None


def test_app_overview_cards_show_trend_freshness_and_notes(monkeypatch, basic):
    at = _app(monkeypatch, basic)
    assert len(at.get("vega_lite_chart")) == 2                            # kart başına bir mini trend
    assert len(at.metric) == 2 * 8
    text = _text(at)
    assert text.count("Park yeri ölçüleri yalnızca docomo içinde okunur") == 1
    assert "Snapshot: 05.12.2026 10:30:05 UTC" in text and "Snapshot: 05.12.2026 10:10:05 UTC" in text
    freshness = at.dataframe[0].value                                     # başlıktaki güncellik penceresi
    assert set(freshness["Durum"]) == {"Güncel değil"} and len(freshness) == 2


def test_app_overview_keeps_null_dock_note(monkeypatch, tmp_path):
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), stations(2))
    w.ss_snapshot("bicing", ts("10:00:00"), [dict(id="1", bikes=2, docks=None), dict(id="2", bikes=1, docks=3)])
    at = _app(monkeypatch, w.write(tmp_path))
    assert not at.exception and not at.error
    assert "1 aktif istasyonda `num_docks_available` NULL" in _text(at)


def test_app_map_legend_and_unmatched_count(monkeypatch, basic):
    at = _focus(_section(_app(monkeypatch, basic), "Harita"), "bicing")
    deck, _ = _deck(at)
    sizes = {layer["id"]: len(layer["data"]) for layer in deck["layers"]}
    assert sizes == {"available": 3, "empty": 0, "inactive": 1}           # 5 numaralı istasyonun koordinatı yok
    assert "1 istasyon SI ile eşleşmediği için" in _text(at)
    shown = " ".join(h.proto.body for h in at.get("html"))
    assert "Bisikleti olan aktif istasyon: 3" in shown and "Aktif olmayan istasyon: 1" in shown


def test_app_map_moves_with_selected_system(monkeypatch, basic):
    at = _section(_app(monkeypatch, basic), "Harita")
    seen = {}
    for system_id, lat in (("bicing", 41.385), ("docomo_tokyo", 35.6)):
        _focus(at, system_id)
        assert len(at.get("deck_gl_json_chart")) == 1
        assert _deck(at)[0]["initialViewState"]["latitude"] == pytest.approx(lat, abs=0.02)
        seen[system_id] = _deck_path(at._tree)
    # Haritalar sayfada ayrı yerlerdedir; aynı yerde tarayıcı eski şehrin görünümünü koruyabiliyor.
    assert None not in seen.values() and seen["bicing"] != seen["docomo_tokyo"]


def test_app_map_tooltip_treats_station_name_as_text(monkeypatch, tmp_path):
    name = "<img src=x onerror=alert(1)> & Co"
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), [dict(id="1", name=name), dict(id="2", name="@@=alert(1)", lat=41.1)])
    w.ss_snapshot("bicing", ts("10:00:00"), [dict(id="1", bikes=2, docks=None), dict(id="2", bikes=1, docks=3)])
    at = _section(_app(monkeypatch, w.write(tmp_path)), "Harita")
    deck, tooltip = _deck(at)
    # "html" şablonu yok: deck.gl "text" şablonunu innerText ile basar, ad HTML olarak yorumlanmaz.
    assert "html" not in tooltip and tooltip["text"] == "{tip}"
    tips = [row["tip"] for layer in deck["layers"] for row in layer["data"]]
    assert f"{name}\nBisiklet: 2\nBoş park yeri: bilinmiyor" in tips
    assert not any(tip.startswith("@@") for tip in tips)                  # deck.gl "@@" ile başlayan metni ifade sayar
    # Ham HTML basan öğelerde (st.html, unsafe_allow_html) istasyon adı geçmez.
    assert not any("<img" in h.proto.body for h in at.get("html"))
    assert not any(m.proto.allow_html for m in at.markdown)


def test_app_station_name_is_escaped_in_series_card(monkeypatch, tmp_path):
    name = "A] **B** :red[x] <b>c</b>"
    w = World()
    w.si_snapshot("bicing", ts("09:00:00"), [dict(id="1", name=name)])
    w.ss_snapshot("bicing", ts("10:00:00"), [dict(id="1", bikes=2, docks=3)])
    at = _section(_app(monkeypatch, w.write(tmp_path)), "Zaman serileri")
    [s for s in at.sidebar.selectbox if s.label.startswith("İstasyon (")][0].select_index(0).run()
    assert not at.exception and not at.error
    shown = [m.value for m in at.markdown if "B" in m.value and "Barcelona" in m.value and "(1" in _unescape(m.value)]
    assert len(shown) == 1 and name in _unescape(shown[0])
    for raw in ("**B**", "red[x]", "<b>"):
        assert raw not in shown[0]


def test_app_station_distribution_separates_docomo(monkeypatch, basic):
    at = _section(_app(monkeypatch, basic), "İstasyonlar")
    titles = lambda: json.dumps(_charts(at), ensure_ascii=False)          # noqa: E731
    _focus(at, "bicing")
    assert "İstasyon doluluğu" in titles() and "Dağılım" in [t.label for t in at.tabs]
    _focus(at, "docomo_tokyo")
    assert "İstasyon doluluğu" not in titles() and "Kullanılabilir bisiklet sayısı" in titles()
    assert "Park yeri ölçüleri yalnızca docomo içinde okunur" in _text(at)
    assert any("karşılaştırılmaz" in w.value for w in at.warning)


def test_app_series_section_has_ratios_and_single_system_heatmap(monkeypatch, basic):
    at = _section(_app(monkeypatch, basic), "Zaman serileri")
    assert len(_charts(at)) == 2 * 3 + 1                                  # sistem başına 3 grafik, tek ısı haritası
    assert "dolu istasyon oranı yalnızca docomo içinde okunmalı" in _text(at)
    for system_id, timezone_name in (("docomo_tokyo", "Asia/Tokyo"), ("bicing", "Europe/Madrid")):
        _focus(at, system_id)
        headings = [m.value for m in at.markdown if m.value.startswith("### Saat × tarih")]
        assert len(headings) == 1 and timezone_name in _text(at)


def test_app_quality_section_notes_and_coverage(monkeypatch, basic):
    at = _section(_app(monkeypatch, basic), "Veri kalitesi")
    assert len(_charts(at)) == 2 * 2                                      # kalite çubuğu ve kapsam şeridi
    text = _text(at)
    assert "tek başına veri kaybı anlamına gelmez" in text
    assert "Seçili aralıktaki 24 saatin 23 tanesinde snapshot yok" in text
    assert any("fiziksel kapasite ihlali anlamına gelmez" in w.value for w in at.warning)


def test_app_render_error_is_shown_without_traceback(monkeypatch, basic):
    def broken(*_args, **_kwargs):
        raise RuntimeError("gizli ayrıntı")
    monkeypatch.setattr(charts, "quality_chart", broken)
    at = _app(monkeypatch, basic)
    at.sidebar.radio[0].set_value("Veri kalitesi").run()
    assert not at.exception and len(at.error) == 1
    assert "uygulama logunda" in at.error[0].value and "gizli" not in at.error[0].value
    assert _attributions_shown(at)


def test_system_colors_are_fixed_and_complete():
    ids = {s.system_id for s in q.load_systems()}
    for palette in (charts.LIGHT, charts.DARK):
        assert set(palette.systems) == ids and len(set(palette.systems.values())) == len(ids)


def test_app_comparison_marks_docomo_dock_metrics(monkeypatch, basic):
    at = _app(monkeypatch, basic)
    table = at.dataframe[-1].value
    docomo = table[table["Sistem"].str.contains("docomo")].iloc[0]
    assert docomo["Occupancy rate"] == "karşılaştırılamaz" and docomo["Dolu istasyon oranı"] == "karşılaştırılamaz"
    bicing = table[table["Sistem"].str.contains("Bicing")].iloc[0]
    assert bicing["Occupancy rate"] != "karşılaştırılamaz"


def test_app_station_series_selection(monkeypatch, basic):
    at = _app(monkeypatch, basic)
    at.sidebar.radio[0].set_value("Zaman serileri").run()
    station = [s for s in at.sidebar.selectbox if s.label.startswith("İstasyon (")][0]
    station.select_index(0).run()
    assert not at.exception and not at.error
    assert len(at.get("vega_lite_chart")) >= 4                      # sistem serileri + istasyon serileri


def test_app_shows_friendly_error_for_empty_layer(monkeypatch, tmp_path):
    empty = tmp_path / "processed"
    empty.mkdir()
    at = _app(monkeypatch, empty)
    assert not at.exception
    assert any("Parquet dosyası bulunamadı" in e.value for e in at.error)
    assert "Traceback" not in " ".join(e.value for e in at.error)
    assert _attributions_shown(at)


def test_app_without_selection_shows_info(monkeypatch, basic):
    at = _app(monkeypatch, basic)
    at.sidebar.multiselect[0].set_value([]).run()
    assert not at.exception and not at.error
    assert any("En az bir" in i.value for i in at.info)


def _layers(chart) -> list[dict]:
    return chart.to_dict()["layer"]


def test_hover_highlight_clears_when_pointer_leaves_chart():
    series = _series([5, 7], [1, 1]).assign(total_bikes=[5, 7], empty_station_ratio=0.1, full_station_ratio=0.2)
    pal = charts.LIGHT
    for chart in (charts.series_chart(series, "total_bikes", "Bisiklet", "Europe/Madrid", "#000000", pal),
                  charts.series_chart(series, "total_bikes", "Bisiklet", "Europe/Madrid", "#000000", pal, mini=True),
                  charts.ratio_chart(series, "Europe/Madrid", "#000000", pal)):
        selects = [p["select"] for p in chart.to_dict()["params"] if "select" in p]
        assert [(s["on"], s["clear"]) for s in selects] == [("pointerover", "pointerout")]


def test_heatmap_empty_cell_tooltip_is_readable():
    cells = q.hourly_heatmap(_snapshots([("bicing", ts("10:00:00"), 1)]), "bicing", "Europe/Madrid")
    chart = charts.heatmap_chart(cells, "bicing", charts.LIGHT)
    grid = _layers(chart)[0]
    assert [(t["field"], t["title"]) for t in grid["encoding"]["tooltip"]] == [
        ("state", "Durum"), ("day", "Yerel tarih"), ("span", "Yerel saat")]
    rows = next(iter(chart.to_dict()["datasets"].values()))
    assert {r["state"] for r in rows if r["snapshots"] == 0} == {"Veri yok"}
    assert {r["state"] for r in rows if r["snapshots"] > 0} == {"Veri var"}


def test_heatmap_unknown_value_is_not_called_missing():
    cells = q.hourly_heatmap(_snapshots([("bicing", ts("10:00:00"), None), ("bicing", ts("11:00:00"), 1)]),
                             "bicing", "Europe/Madrid")
    rows = next(iter(charts.heatmap_chart(cells, "bicing", charts.LIGHT).to_dict()["datasets"].values()))
    assert [r["state"] for r in rows if r["snapshots"] > 0] == ["Değer bilinmiyor", "Veri var"]


def test_app_coverage_frame_has_no_tooltip(monkeypatch, basic):
    at = _section(_app(monkeypatch, basic), "Veri kalitesi")
    frames = [layer for spec in _charts(at) for layer in spec.get("layer", [])
              if "x2" in layer["encoding"] and layer["mark"].get("fill") == "transparent"]
    assert len(frames) == 2                                               # sistem başına bir şerit
    assert all(f["encoding"]["tooltip"] == {"value": None} for f in frames)


def test_app_refresh_button_has_no_tooltip_over_selectors(monkeypatch, basic):
    at = _app(monkeypatch, basic)
    button = [b for b in at.sidebar.button if b.label == "Önbelleği temizle ve yenile"][0]
    assert not button.help
    assert any("DuckDB bağlantısını yeniden oluşturur" in c.value for c in at.sidebar.caption)
