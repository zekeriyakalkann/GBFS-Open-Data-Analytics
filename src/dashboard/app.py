"""GBFS Streamlit dashboard'u (Gün 11).

Çalıştırma (proje kökünde, .venv etkin):
    streamlit run src/dashboard/app.py

Veri: işlenmiş Parquet katmanları ve DuckDB zamansal görünümleri (src/analytics/temporal_views.py), salt
okunur. Sorgular ve metrikler src/dashboard/queries.py'dedir; bu dosya yalnızca sayfa düzenini kurar.
GBFS_DASHBOARD_PROCESSED_DIR ortam değişkeni verilirse işlenmiş veri bu dizinden okunur (test için).
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import date
from pathlib import Path

if __package__ in (None, ""):  # streamlit run dosyayı doğrudan çalıştırır: proje kökü import yoluna eklenir
    _root = str(Path(__file__).resolve().parents[2])
    if _root not in sys.path:
        sys.path.insert(0, _root)

import altair as alt  # noqa: E402  (Streamlit'in kendi grafik bağımlılığı)
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from src.analytics.temporal_views import default_processed_dir  # noqa: E402
from src.dashboard import queries as q  # noqa: E402

log = logging.getLogger("gbfs.dashboard")

# Önbellek süresi: Spark Runner döngü aralığı (config/settings.yaml → scheduler.spark_interval_sec = 300 sn).
# Yeni veri en erken bu aralıkla gelir; daha kısa TTL yalnızca gereksiz Parquet taraması yapar.
CACHE_TTL_SEC = 300
BUCKETS = {"5 dakika": "5min", "15 dakika": "15min", "1 saat": "1h", "6 saat": "6h"}
TOP_N = 15

DOCOMO_DOCK_WARNING = (
    "docomo: `num_docks_available` diğer kaynaklardan farklı davranıyor ve semantiği doğrulanmadı. Boş park yeri, "
    "occupancy rate ve dolu istasyon oranı yalnızca docomo'nun kendi içinde okunmalı; diğer sistemlerle "
    "karşılaştırılmaz (sözleşme 10.2).")
DOCOMO_FLAGS_WARNING = (
    "docomo: `is_installed` / `is_renting` / `is_returning` bütün istasyonlarda `true` geliyor; bayrakların gerçek "
    "durumu yansıtıp yansıtmadığı doğrulanmadı. Aktif istasyon sayısı kapalı istasyonları ayırt edemeyebilir.")
DOCOMO_CAPACITY_WARNING = (
    "docomo: `capacity`, SI üretildiği andaki `bisiklet + boş park yeri` toplamına eşit ölçüldü; fiziksel kapasite "
    "olarak yorumlanmaz. docomo'da `capacity_exceeded = true` **fiziksel kapasite ihlali anlamına gelmez** "
    "(sözleşme 10.2, 15.7).")

KPI_LABELS = {
    "total_stations": "Toplam istasyon",
    "active_stations": "Aktif istasyon",
    "total_bikes": "Kullanılabilir bisiklet",
    "avg_bikes_per_station": "İstasyon başına ort. bisiklet",
    "total_docks": "Kullanılabilir boş park yeri",
    "occupancy_rate": "Occupancy rate",
    "empty_station_ratio": "Boş istasyon oranı",
    "full_station_ratio": "Dolu istasyon oranı",
}


# ------------------------------------------------------------------ önbellekli veri erişimi

def processed_dir() -> str:
    return os.environ.get("GBFS_DASHBOARD_PROCESSED_DIR") or str(default_processed_dir())


@st.cache_resource(show_spinner="DuckDB görünümleri hazırlanıyor…")
def get_connection(path: str):
    return q.connect(path)


@st.cache_data(show_spinner=False)
def get_systems() -> list[q.SystemInfo]:
    return q.load_systems()


@st.cache_data(ttl=CACHE_TTL_SEC, show_spinner="Tarih aralığı okunuyor…")
def get_date_bounds(path: str, ids: tuple[str, ...]) -> pd.DataFrame:
    return q.date_bounds(get_connection(path), ids)


@st.cache_data(ttl=CACHE_TTL_SEC, show_spinner="Son güncelleme okunuyor…")
def get_latest_update(path: str, ids: tuple[str, ...]) -> pd.DataFrame:
    return q.latest_update(get_connection(path), ids)


@st.cache_data(ttl=CACHE_TTL_SEC, show_spinner="Snapshot metrikleri hesaplanıyor…")
def get_snapshots(path: str, ids: tuple[str, ...], start: date, end: date) -> pd.DataFrame:
    return q.snapshot_counts(get_connection(path), ids, start, end)


@st.cache_data(ttl=CACHE_TTL_SEC, show_spinner="İstasyonlar okunuyor…")
def get_stations(path: str, system_id: str, source_last_updated, collected_date) -> pd.DataFrame:
    return q.station_table(get_connection(path), system_id, source_last_updated, collected_date)


@st.cache_data(ttl=CACHE_TTL_SEC, show_spinner="İstasyon zaman serisi okunuyor…")
def get_station_series(path: str, system_id: str, station_id: str, start: date, end: date) -> pd.DataFrame:
    return q.station_series(get_connection(path), system_id, station_id, start, end)


@st.cache_data(ttl=CACHE_TTL_SEC, show_spinner="Veri kalitesi sayılıyor…")
def get_quality(path: str, ids: tuple[str, ...], start: date, end: date) -> pd.DataFrame:
    return q.quality_summary(get_connection(path), ids, start, end)


def safe(fn, *args):
    """Veri hatasını kullanıcıya anlaşılır mesajla gösterir; ayrıntı yalnızca loga yazılır."""
    try:
        return fn(*args)
    except q.DashboardDataError as exc:
        st.error(str(exc))
    except Exception:  # noqa: BLE001 - arayüzde traceback gösterilmez
        log.exception("Dashboard: beklenmeyen hata (%s)", getattr(fn, "__name__", fn))
        st.error("Veri okunurken beklenmeyen bir hata oluştu. Ayrıntılar uygulama logunda.")
    return None


# ------------------------------------------------------------------ biçimlendirme

def fmt_int(value) -> str:
    return "–" if value is None or pd.isna(value) else f"{int(value):,}".replace(",", ".")


def fmt_float(value, digits: int = 1) -> str:
    return "–" if value is None or pd.isna(value) else f"{value:,.{digits}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def fmt_pct(value) -> str:
    return "–" if value is None or pd.isna(value) else f"%{value * 100:.1f}".replace(".", ",")


def fmt_ts(ts, tz_name: str | None = None) -> str:
    if ts is None or pd.isna(ts):
        return "–"
    stamp = q.to_local(ts, tz_name) if tz_name else pd.Timestamp(ts).tz_convert("UTC")
    return stamp.strftime("%d.%m.%Y %H:%M:%S %Z")


def escape_md(text: str) -> str:
    """Lisans metinleri değiştirilmeden gösterilir: Markdown özel karakterleri kaçışlanır."""
    special = "\\`*_{}[]<>()#+-.!|~"
    return "".join("\\" + ch if ch in special else ch for ch in text)


def station_label(row) -> str:
    name = row["name"] if isinstance(row["name"], str) and row["name"] else "(adı yok)"
    return f"{name} ({row['station_id']})"


def series_chart(df: pd.DataFrame, value: str, title: str, tz_name: str) -> alt.Chart:
    """Sabit aralıklı seri. `segment` ile çizilir: veri olmayan aralıklar çizgiyle birleştirilmez."""
    data = df.copy()
    data["utc"] = data["bucket"].dt.strftime("%d.%m.%Y %H:%M UTC")
    data["local"] = data["bucket"].dt.tz_convert(tz_name).dt.strftime(f"%d.%m.%Y %H:%M ({tz_name})")
    data = data[data["snapshots"] > 0]
    return (alt.Chart(data, title=title)
            .mark_line(point=alt.OverlayMarkDef(size=12))
            .encode(x=alt.X("bucket:T", title="effective_collected_at (UTC)", scale=alt.Scale(type="utc"),
                            axis=alt.Axis(format="%d.%m %H:%M")),
                    y=alt.Y(f"{value}:Q", title=title),
                    detail="segment:N",
                    tooltip=[alt.Tooltip("utc:N", title="Aralık (UTC)"), alt.Tooltip("local:N", title="Yerel saat"),
                             alt.Tooltip(f"{value}:Q", title=title, format=",.1f"),
                             alt.Tooltip("snapshots:Q", title="Snapshot sayısı")])
            .properties(height=260))


def bar_chart(df: pd.DataFrame, value: str, title: str) -> alt.Chart:
    data = df.assign(label=df.apply(station_label, axis=1))
    return (alt.Chart(data, title=title).mark_bar()
            .encode(x=alt.X(f"{value}:Q", title=title), y=alt.Y("label:N", sort="-x", title=None),
                    tooltip=["label", "station_id", alt.Tooltip(f"{value}:Q", title=title)])
            .properties(height=max(120, 22 * len(data))))


STATION_COLUMNS = {"station_id": "station_id", "name": "Ad", "num_bikes_available": "Bisiklet",
                   "num_docks_available": "Boş park yeri", "active": "Aktif", "capacity": "capacity",
                   "last_reported_quality": "last_reported_quality", "lat": "lat", "lon": "lon"}


def station_frame(df: pd.DataFrame) -> pd.DataFrame:
    return df.reindex(columns=list(STATION_COLUMNS)).rename(columns=STATION_COLUMNS)


# ------------------------------------------------------------------ bölümler

def render_attribution(systems: list[q.SystemInfo]) -> None:
    st.divider()
    st.subheader("Lisans ve kaynak gösterimi")
    for system in systems:
        st.markdown(f"**{system.name}** ({system.city}): {escape_md(system.attribution)}")


def render_freshness(latest_update: pd.DataFrame, info: dict[str, q.SystemInfo]) -> None:
    st.subheader("Son veri güncellemesi")
    rows, stale = [], []
    for rec in latest_update.to_dict("records"):
        system = info[rec["system_id"]]
        age = q.data_age(rec["effective_collected_at"])
        is_stale = age is None or age > q.STALE_AFTER
        if is_stale:
            stale.append(system.label)
        rows.append({"Sistem": system.label,
                     "Son toplama (UTC)": fmt_ts(rec["effective_collected_at"]),
                     "Yerel saat": fmt_ts(rec["effective_collected_at"], system.timezone),
                     "Kaynak last_updated (UTC)": fmt_ts(rec["source_last_updated"]),
                     "Verinin yaşı": q.format_age(age),
                     "Durum": "Güncel değil" if is_stale else "Güncel"})
    if rows:
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    if stale:
        st.warning(f"Veri güncel değil ({', '.join(stale)}): son başarılı güncelleme "
                   f"{int(q.STALE_AFTER.total_seconds() // 60)} dakikadan eski. Collector Service ve Spark Runner "
                   "çalışmıyor olabilir; gösterilen değerler son işlenmiş snapshot'a aittir.")
    st.caption("Son toplama: işlenmiş katmandaki en yeni snapshot'ın `effective_collected_at` değeri "
               "(snapshot'ın ilk geçerli gözlemi, sözleşme 15.3). Yerel saat `config/sources.yaml` → `timezone`.")


def render_kpis(latest: pd.DataFrame, info: dict[str, q.SystemInfo], latest_update: pd.DataFrame) -> None:
    st.subheader("Göstergeler (son snapshot)")
    overall = dict(zip(latest_update["system_id"], latest_update["source_last_updated"]))
    for rec in latest.to_dict("records"):
        system = info[rec["system_id"]]
        st.markdown(f"#### {system.label}")
        st.caption(f"Snapshot: kaynak last_updated {fmt_ts(rec['source_last_updated'])} · "
                   f"toplama {fmt_ts(rec['effective_collected_at'])} · yerel {fmt_ts(rec['effective_collected_at'], system.timezone)}")
        if system.system_id in overall and overall[system.system_id] != rec["source_last_updated"]:
            st.info("Seçili tarih aralığı en güncel veriden önce bitiyor; değerler aralıktaki son snapshot'a aittir.")
        dock_note = " (yalnızca docomo içinde okunmalı)" if system.system_id in q.DOCK_NOT_COMPARABLE else ""
        cols = st.columns(6)
        cols[0].metric(KPI_LABELS["total_stations"], fmt_int(rec["total_stations"]),
                       help="Snapshot'taki bütün istasyonlar.")
        cols[1].metric(KPI_LABELS["active_stations"], fmt_int(rec["active_stations"]),
                       help="is_installed AND is_renting.")
        cols[2].metric(KPI_LABELS["total_bikes"], fmt_int(rec["total_bikes"]),
                       help="Aktif istasyonlarda SUM(num_bikes_available).")
        cols[3].metric(KPI_LABELS["avg_bikes_per_station"], fmt_float(rec["avg_bikes_per_station"]),
                       help="Toplam bisiklet / aktif istasyon.")
        cols[4].metric(KPI_LABELS["total_docks"], fmt_int(rec["total_docks"]),
                       help="Aktif istasyonlarda SUM(num_docks_available)." + dock_note)
        cols[5].metric(KPI_LABELS["occupancy_rate"], fmt_pct(rec["occupancy_rate"]),
                       help="SUM(bikes) / (SUM(bikes) + SUM(docks)), aktif istasyonlarda." + dock_note)
        ratio_cols = st.columns(6)
        ratio_cols[0].metric(KPI_LABELS["empty_station_ratio"], fmt_pct(rec["empty_station_ratio"]),
                             help="num_bikes_available = 0 olan aktif istasyon / aktif istasyon.")
        ratio_cols[1].metric(KPI_LABELS["full_station_ratio"], fmt_pct(rec["full_station_ratio"]),
                             help="num_docks_available = 0 olan aktif istasyon / aktif istasyon." + dock_note)
        unknown = rec.get("docks_unknown_stations")
        if unknown:
            st.caption(f"{fmt_int(unknown)} aktif istasyonda `num_docks_available` NULL. NULL sıfır sayılmaz: "
                       "bu istasyonlar boş park yeri toplamına girmez ve dolu sayılmaz; bisikletleri toplam "
                       "bisiklete ve occupancy'ye dahildir.")
        if system.system_id in q.DOCK_NOT_COMPARABLE:
            st.warning(DOCOMO_DOCK_WARNING)
        if system.system_id in q.ACTIVITY_FLAGS_UNVERIFIED:
            st.warning(DOCOMO_FLAGS_WARNING)

    if len(latest) > 1:
        st.subheader("Sistemler arası karşılaştırma")
        table = q.comparison_table(latest)
        shown = pd.DataFrame({
            "Sistem": [info[s].label for s in table["system_id"]],
            KPI_LABELS["total_stations"]: table["total_stations"].map(fmt_int),
            KPI_LABELS["active_stations"]: table["active_stations"].map(fmt_int),
            KPI_LABELS["avg_bikes_per_station"]: table["avg_bikes_per_station"].map(fmt_float),
            KPI_LABELS["empty_station_ratio"]: table["empty_station_ratio"].map(fmt_pct),
            KPI_LABELS["occupancy_rate"]: [("karşılaştırılamaz" if s in q.DOCK_NOT_COMPARABLE else fmt_pct(v))
                                           for s, v in zip(table["system_id"], table["occupancy_rate"])],
            KPI_LABELS["full_station_ratio"]: [("karşılaştırılamaz" if s in q.DOCK_NOT_COMPARABLE else fmt_pct(v))
                                               for s, v in zip(table["system_id"], table["full_station_ratio"])],
        })
        st.dataframe(shown, hide_index=True, width="stretch")
        st.caption("Toplam bisiklet ve toplam boş park yeri, filo büyüklükleri farklı olduğu için tabloda yok. "
                   "Boş istasyon oranı çekinceyle karşılaştırılır (docomo bayrakları doğrulanmadı). Park yerine dayalı "
                   "ölçüler docomo için karşılaştırılmaz. Karşılaştırma son snapshot'a göredir; saatlik veya günlük "
                   "örüntü karşılaştırması yapılmaz.")


def render_map(stations: pd.DataFrame, system: q.SystemInfo) -> None:
    st.subheader(f"İstasyon haritası – {system.label}")
    points = q.map_points(stations)
    missing = len(stations) - len(points)
    if points.empty:
        st.info("Bu snapshot'ta koordinatı olan istasyon yok.")
        return
    colors = {"active": "#2e7d32", "empty": "#c62828", "inactive": "#9e9e9e"}
    points = points.assign(color=[colors["inactive"] if not a else colors["empty"] if b == 0 else colors["active"]
                                  for a, b in zip(points["active"], points["num_bikes_available"])])
    st.map(points, latitude="lat", longitude="lon", color="color", size=25)
    st.caption("Yeşil: aktif ve bisikleti var · Kırmızı: aktif, bisikletsiz · Gri: aktif değil. "
               "Koordinatlar snapshot'la ASOF eşleşen SI görüntüsünden gelir.")
    if missing:
        st.caption(f"{missing} istasyon SI ile eşleşmediği için (koordinat NULL) haritada yok.")
    st.dataframe(station_frame(points), hide_index=True, width="stretch", height=320)


def render_stations(stations: pd.DataFrame, system: q.SystemInfo) -> None:
    st.subheader(f"İstasyon karşılaştırmaları – {system.label}")
    if stations.empty:
        st.info("Bu snapshot'ta istasyon yok.")
        return
    active = stations[stations["active"]]
    st.caption(f"{len(stations)} istasyon, {len(active)} aktif. Listeler aktif istasyonlardan oluşur "
               "(boş ve dolu istasyon oranlarıyla aynı tanım).")
    if system.system_id in q.DOCK_NOT_COMPARABLE:
        st.warning(DOCOMO_DOCK_WARNING)
    tabs = st.tabs(["Bisiklet", "Boş park yeri", "En fazla bisiklet", "Bisikletsiz", "Boş park yeri olmayan"])
    with tabs[0]:
        st.dataframe(station_frame(stations.sort_values("num_bikes_available", ascending=False)),
                     hide_index=True, width="stretch", height=360)
    with tabs[1]:
        known = active[active["num_docks_available"].notna()]
        if known.empty:
            st.info("Boş park yeri bilgisi olan aktif istasyon yok.")
        else:
            top = known.sort_values(["num_docks_available", "station_id"], ascending=[False, True]).head(TOP_N)
            st.altair_chart(bar_chart(top, "num_docks_available", f"En çok boş park yeri (ilk {TOP_N})"),
                            width="stretch")
            st.dataframe(station_frame(known.sort_values("num_docks_available", ascending=False)),
                         hide_index=True, width="stretch", height=320)
    with tabs[2]:
        top = q.top_bike_stations(stations, TOP_N)
        if top.empty:
            st.info("Aktif istasyon yok.")
        else:
            st.altair_chart(bar_chart(top, "num_bikes_available", f"En fazla bisiklet (ilk {TOP_N})"),
                            width="stretch")
    with tabs[3]:
        empty = q.stations_without_bikes(stations)
        st.caption(f"{len(empty)} aktif istasyonda kullanılabilir bisiklet yok.")
        if not empty.empty:
            st.dataframe(station_frame(empty), hide_index=True, width="stretch")
    with tabs[4]:
        full = q.stations_without_docks(stations)
        st.caption(f"{len(full)} aktif istasyonda boş park yeri yok.")
        if not full.empty:
            st.dataframe(station_frame(full), hide_index=True, width="stretch")


def render_series(snapshots: pd.DataFrame, selected: list[q.SystemInfo], freq: str, freq_label: str,
                  station: dict | None, station_series: pd.DataFrame | None) -> None:
    st.subheader("Zaman serileri")
    st.caption(f"Zaman ekseni `effective_collected_at` (UTC). Her nokta sabit bir zaman aralığındaki ({freq_label}) "
               "snapshot'ların basit ortalamasıdır (snapshot tabanlı, zaman ağırlıklı değil). Veri olmayan aralıklar "
               "çizgiyle birleştirilmez. Sistemler ayrı grafiklerde gösterilir; şehirler arası saatlik/günlük örüntü "
               "karşılaştırması yapılmaz.")
    series = q.bucket_series(snapshots, ["total_bikes", "total_docks"], freq)
    for system in selected:
        part = series[series["system_id"] == system.system_id]
        st.markdown(f"#### {system.label}")
        if part.empty or not (part["snapshots"] > 0).any():
            st.info("Seçili aralıkta bu sistem için zaman serisi verisi yok.")
            continue
        gaps = int((part["snapshots"] == 0).sum())
        if gaps:
            st.caption(f"{gaps} aralıkta veri yok (grafikte boşluk).")
        left, right = st.columns(2)
        left.altair_chart(series_chart(part, "total_bikes", "Kullanılabilir bisiklet (aktif)", system.timezone),
                          width="stretch")
        right.altair_chart(series_chart(part, "total_docks", "Boş park yeri (aktif)", system.timezone),
                           width="stretch")
        if system.system_id in q.DOCK_NOT_COMPARABLE:
            right.caption("docomo park yeri serisi yalnızca docomo içinde okunmalı (sözleşme 10.2).")

    st.markdown("#### Seçilen istasyon")
    if station is None:
        st.info("Kenar çubuğundan bir istasyon seçin.")
        return
    if station_series is None or station_series.empty:
        st.info("Seçili aralıkta bu istasyon için veri yok.")
        return
    system = station["system"]
    st.caption(f"{station['label']} – {system.label}")
    bucketed = q.bucket_series(station_series, ["num_bikes_available", "num_docks_available"], freq,
                               group_column=None)
    left, right = st.columns(2)
    left.altair_chart(series_chart(bucketed, "num_bikes_available", "Bisiklet", system.timezone), width="stretch")
    right.altair_chart(series_chart(bucketed, "num_docks_available", "Boş park yeri", system.timezone),
                       width="stretch")


def render_quality(quality: pd.DataFrame, info: dict[str, q.SystemInfo]) -> None:
    st.subheader("Veri kalitesi")
    st.markdown(
        "- **`last_reported_quality`** (sözleşme 8.2): `OK` istasyonun son bildirimi geçerli ve 24 saatten yeni; "
        "`STALE` 24 saatten eski; `ANOMALOUS` 2000 öncesi veya kaynak zamanından ileri bir değer.\n"
        "- **SI eşleşmesi yok (`si_matched = false`)**: SS satırı için o ana kadar toplanmış SI görüntüsü bulunamadı; "
        "ad, koordinat ve kapasite boştur, satır silinmez.\n"
        "- **`capacity_exceeded`**: `bisiklet + boş park yeri > capacity`. Eşleşme yoksa veya alanlardan biri NULL ise "
        "değerlendirilemez (NULL). Satırlar reddedilmez, değerler düzeltilmez.")
    st.caption("Sayılar istasyon-snapshot satırlarıdır (seçili tarih aralığı). Kalite sınıflandırması değiştirilmez.")
    if quality.empty:
        st.info("Seçili aralıkta kalite verisi yok.")
        return
    rows = []
    for rec in quality.to_dict("records"):
        total = rec["rows"]
        rows.append({"Sistem": info[rec["system_id"]].label, "Satır": fmt_int(total),
                     "OK": fmt_int(rec["ok"]), "STALE": fmt_int(rec["stale"]), "ANOMALOUS": fmt_int(rec["anomalous"]),
                     "ANOMALOUS payı": fmt_pct(q._ratio(rec["anomalous"], total)),
                     "SI eşleşmesi yok": fmt_int(rec["si_unmatched"]),
                     "capacity_exceeded true": fmt_int(rec["capacity_exceeded_true"]),
                     "false": fmt_int(rec["capacity_exceeded_false"]),
                     "NULL": fmt_int(rec["capacity_exceeded_null"])})
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    ids = set(quality["system_id"])
    if "docomo_tokyo" in ids:
        st.warning(DOCOMO_CAPACITY_WARNING)
        st.info("docomo: her istasyonun `last_reported` değeri dosyanın `last_updated` değeriyle aynı; yaş her zaman 0. "
                "Bu yüzden docomo'da `OK` istasyon bazında güncellik anlamına gelmez (sözleşme 7, kural 4) ve "
                "`last_reported` kalite oranları diğer sistemlerle karşılaştırılamaz.")
    if "citi_bike" in ids:
        st.info("Citi Bike: bazı istasyonlar `last_reported_raw = 86400` (1970-01-02T00:00:00Z) bildiriyor. Bu satırlarda "
                "`is_installed`, `is_renting` ve `is_returning` false, bisiklet ve boş park yeri 0; değer büyük olasılıkla "
                "kurulu olmayan istasyonlar için kaynağın yer tutucusudur. Kaynak davranışıdır; satırlar `ANOMALOUS` "
                "olarak kalır ve toplam ANOMALOUS sayısına dahildir (sözleşme 10.2, 14.10/6).")
        st.info("Citi Bike: `capacity_exceeded = true` fiziksel kapasite tutarlılığının ihlali olarak yorumlanır "
                "(aşım genellikle 1–3).")


# ------------------------------------------------------------------ sayfa

def main() -> None:
    st.set_page_config(page_title="GBFS Dashboard", layout="wide")
    st.title("GBFS Bisiklet Paylaşım Dashboard'u")

    try:
        systems = get_systems()
    except Exception:  # noqa: BLE001
        log.exception("sources.yaml okunamadı")
        st.error("Kaynak yapılandırması (config/sources.yaml) okunamadı.")
        return
    info = {s.system_id: s for s in systems}
    path = processed_dir()

    with st.sidebar:
        st.header("Filtreler")
        countries = sorted({s.country for s in systems})
        chosen_countries = st.multiselect("Ülke", countries, default=countries)
        candidates = [s for s in systems if s.country in chosen_countries]
        chosen_ids = st.multiselect("Şehir / sistem", [s.system_id for s in candidates],
                                    default=[s.system_id for s in candidates],
                                    format_func=lambda sid: info[sid].label if sid in info else sid)
        if st.button("Önbelleği temizle ve yenile", help="Sorgu sonuçlarını ve DuckDB bağlantısını yeniden oluşturur."):
            st.cache_data.clear()
            st.cache_resource.clear()
            st.rerun()
        st.caption(f"Sorgu sonuçları {CACHE_TTL_SEC // 60} dakika önbellekte tutulur.")

    selected = [info[sid] for sid in chosen_ids]
    if not selected:
        st.info("En az bir ülke ve şehir/sistem seçin.")
        render_attribution(systems)
        return
    st.markdown("**Seçili sistemler:** " + " · ".join(f"{s.label} ({s.country})" for s in selected))

    try:
        get_connection(path)
    except q.DashboardDataError as exc:
        st.error(str(exc))
        render_attribution(systems)
        return
    except Exception:  # noqa: BLE001
        log.exception("DuckDB bağlantısı kurulamadı")
        st.error("DuckDB bağlantısı kurulamadı. Ayrıntılar uygulama logunda.")
        render_attribution(systems)
        return

    ids = tuple(sorted(chosen_ids))
    bounds = safe(get_date_bounds, path, ids)
    if bounds is None:
        render_attribution(systems)
        return
    if bounds.empty:
        st.info("Seçilen sistemler için işlenmiş Station Status verisi yok.")
        render_attribution(systems)
        return
    first, last = bounds["first_date"].min(), bounds["last_date"].max()
    first = pd.Timestamp(first).date()
    last = pd.Timestamp(last).date()
    no_data = sorted(set(ids) - set(bounds["system_id"]))

    with st.sidebar:
        picked = st.date_input("Tarih aralığı (UTC)", value=(first, last), min_value=first, max_value=last,
                               format="DD.MM.YYYY")
        start, end = (picked if isinstance(picked, (tuple, list)) and len(picked) == 2
                      else ((picked[0], picked[0]) if isinstance(picked, (tuple, list)) and picked else (first, last)))
        freq_label = st.selectbox("Zaman serisi aralığı", list(BUCKETS), index=1)
        section = st.radio("Bölüm", ["Genel bakış", "Harita", "İstasyonlar", "Zaman serileri", "Veri kalitesi"])

    for sid in no_data:
        st.warning(f"{info[sid].label}: işlenmiş veri bulunamadı.")

    latest_update = safe(get_latest_update, path, ids)
    if latest_update is not None:
        render_freshness(latest_update, info)
    else:
        latest_update = pd.DataFrame(columns=["system_id", "source_last_updated", "effective_collected_at"])

    snapshots = safe(get_snapshots, path, ids, start, end)
    if snapshots is None:
        render_attribution(systems)
        return
    if snapshots.empty:
        st.info(f"Seçilen tarih aralığında ({start:%d.%m.%Y} – {end:%d.%m.%Y}) veri yok.")
        render_attribution(systems)
        return
    latest = q.latest_snapshots(snapshots)
    for sid in sorted(set(ids) - set(latest["system_id"]) - set(no_data)):
        st.warning(f"{info[sid].label}: seçilen tarih aralığında veri yok.")
    with_data = [s for s in selected if s.system_id in set(latest["system_id"])]

    # İstasyon görünümleri tek sistem üzerinde çalışır (haritada ve tabloda sistemler karıştırılmaz).
    focus = with_data[0]
    station = None
    stations = pd.DataFrame()
    if section in ("Harita", "İstasyonlar", "Zaman serileri"):
        with st.sidebar:
            if len(with_data) > 1:
                focus_id = st.selectbox("İstasyon görünümü için sistem", [s.system_id for s in with_data],
                                        format_func=lambda sid: info[sid].label if sid in info else sid)
                focus = info[focus_id]
        snap = latest[latest["system_id"] == focus.system_id].iloc[0]
        loaded = safe(get_stations, path, focus.system_id, snap["source_last_updated"], snap["collected_date"])
        stations = loaded if loaded is not None else pd.DataFrame()
        if section == "Zaman serileri":
            with st.sidebar:
                if stations.empty:
                    st.caption("İstasyon listesi boş.")
                else:
                    labels = dict(zip(stations["station_id"], stations.apply(station_label, axis=1)))
                    station_id = st.selectbox("İstasyon (zaman serisi)", list(labels), format_func=lambda sid: labels.get(sid, sid),
                                              index=None, placeholder="İstasyon ara…")
                    if station_id is not None:
                        station = {"id": station_id, "label": labels[station_id], "system": focus}

    if section == "Genel bakış":
        render_kpis(latest, info, latest_update)
    elif section == "Harita":
        if stations.empty:
            st.info("Seçili snapshot için istasyon listesi boş.")
        else:
            render_map(stations, focus)
    elif section == "İstasyonlar":
        render_stations(stations, focus)
    elif section == "Zaman serileri":
        series = (safe(get_station_series, path, focus.system_id, station["id"], start, end)
                  if station is not None else None)
        render_series(snapshots, with_data, BUCKETS[freq_label], freq_label, station, series)
    elif section == "Veri kalitesi":
        quality = safe(get_quality, path, ids, start, end)
        if quality is not None:
            render_quality(quality, info)

    render_attribution(systems)


main()
