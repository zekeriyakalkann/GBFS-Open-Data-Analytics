"""GBFS Streamlit dashboard'u (Gün 11).

Çalıştırma (proje kökünde, .venv etkin):
    streamlit run src/dashboard/app.py

Veri: işlenmiş Parquet katmanları ve DuckDB zamansal görünümleri (src/analytics/temporal_views.py), salt
okunur. Sorgular ve metrikler src/dashboard/queries.py'de, renkler ve grafikler src/dashboard/charts.py'dedir;
bu dosya yalnızca sayfa düzenini kurar. Tema .streamlit/config.toml'dadır (proje kökünden çalıştırınca okunur).
GBFS_DASHBOARD_PROCESSED_DIR ortam değişkeni verilirse işlenmiş veri bu dizinden okunur (test için).
"""

from __future__ import annotations

import html
import logging
import os
import re
import sys
from datetime import date
from pathlib import Path

if __package__ in (None, ""):  # streamlit run dosyayı doğrudan çalıştırır: proje kökü import yoluna eklenir
    _root = str(Path(__file__).resolve().parents[2])
    if _root not in sys.path:
        sys.path.insert(0, _root)

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from src.analytics.temporal_views import default_processed_dir  # noqa: E402
from src.dashboard import charts, queries as q  # noqa: E402

log = logging.getLogger("gbfs.dashboard")

# Önbellek süresi: Spark Runner döngü aralığı (config/settings.yaml → scheduler.spark_interval_sec = 300 sn).
# Yeni veri en erken bu aralıkla gelir; daha kısa TTL yalnızca gereksiz Parquet taraması yapar.
CACHE_TTL_SEC = 300
BUCKETS = {"5 dakika": "5min", "15 dakika": "15min", "1 saat": "1h", "6 saat": "6h"}
TOP_N = 15
SECTIONS = ["Genel bakış", "Harita", "İstasyonlar", "Zaman serileri", "Veri kalitesi"]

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

DOCOMO_SHORT_NOTE = "Park yeri ölçüleri yalnızca docomo içinde okunur"
DOCOMO_QUALITY_NOTE = (
    "docomo: her istasyonun `last_reported` değeri dosyanın `last_updated` değeriyle aynı; yaş her zaman 0. "
    "Bu yüzden docomo'da `OK` istasyon bazında güncellik anlamına gelmez (sözleşme 7, kural 4) ve "
    "`last_reported` kalite oranları diğer sistemlerle karşılaştırılamaz.")
CITI_BIKE_QUALITY_NOTE = (
    "Citi Bike: bazı istasyonlar `last_reported_raw = 86400` (1970-01-02T00:00:00Z) bildiriyor. Bu satırlarda "
    "`is_installed`, `is_renting` ve `is_returning` false, bisiklet ve boş park yeri 0; değer büyük olasılıkla "
    "kurulu olmayan istasyonlar için kaynağın yer tutucusudur. Kaynak davranışıdır; satırlar `ANOMALOUS` "
    "olarak kalır ve toplam ANOMALOUS sayısına dahildir (sözleşme 10.2, 14.10/6).")
CITI_BIKE_CAPACITY_NOTE = (
    "Citi Bike: `capacity_exceeded = true` fiziksel kapasite tutarlılığının ihlali olarak yorumlanır "
    "(aşım genellikle 1–3).")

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
    """Sorgu veya çizim hatasını kullanıcıya anlaşılır mesajla gösterir; ayrıntı yalnızca loga yazılır."""
    try:
        return fn(*args)
    except q.DashboardDataError as exc:
        st.error(str(exc))
    except Exception:  # noqa: BLE001 - arayüzde traceback gösterilmez
        log.exception("Dashboard: beklenmeyen hata (%s)", getattr(fn, "__name__", fn))
        st.error("Veri okunurken veya gösterilirken beklenmeyen bir hata oluştu. Ayrıntılar uygulama logunda.")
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
    """Lisans metinleri değiştirilmeden gösterilir: Markdown özel karakterleri kaçışlanır.

    Adresler kaçışlanmaz: Markdown adresi kendiliğinden bağlantıya çevirir ve içindeki ters bölüler ekranda kalır.
    """
    special = "\\`*_{}[]<>()#+-.!|~"
    parts = re.split(r"(https?://[\w./%-]+)", text)
    return "".join(part if i % 2 else "".join("\\" + ch if ch in special else ch for ch in part)
                   for i, part in enumerate(parts))


def station_label(row) -> str:
    name = row["name"] if isinstance(row["name"], str) and row["name"] else "(adı yok)"
    return f"{name} ({row['station_id']})"


STATION_COLUMNS = {"station_id": "İstasyon kimliği", "name": "Ad", "num_bikes_available": "Bisiklet",
                   "num_docks_available": "Boş park yeri", "active": "Aktif", "capacity": "Kapasite (kaynak)",
                   "last_reported_quality": "Bildirim kalitesi", "lat": "Enlem", "lon": "Boylam"}


def station_frame(df: pd.DataFrame) -> pd.DataFrame:
    return df.reindex(columns=list(STATION_COLUMNS)).rename(columns=STATION_COLUMNS)


# ------------------------------------------------------------------ görünüm

def palette() -> charts.Palette:
    """Grafik ve kart renkleri; varsayılan açık temadır.

    config.toml'daki tek özel tema açıkken sayfa her zaman açıktır. st.context.theme ise ilk yüklemede temayı değil
    işletim sistemi tercihini bildirir; koyu tercihte kartlar koyu, yazılar koyu kalır. Bu yüzden önce ayara bakılır.
    """
    if st.get_option("theme.base") == "light":
        return charts.LIGHT
    return charts.DARK if st.context.theme.type == "dark" else charts.LIGHT


def apply_card_style() -> None:
    """Kart zemini ve sistem rengindeki üst şerit (st.container(key=...) sınıfları) ile takvimin yazı rengi."""
    pal = palette()
    rules = [f"[class*='st-key-kart_'] {{ background: {pal.surface}; }}"]
    rules += [f"[class*='st-key-kart_'][class*='_{sid}'] {{ border-top: 4px solid {color}; }}"
              for sid, color in pal.systems.items()]
    # Takvim kenar çubuğu renkleriyle ama onun dışında açılır; seçilebilir günler ana sayfanın koyu yazı rengini miras
    # alıp okunmaz oluyor ve bunu değiştiren bir tema ayarı yok. Yalnızca miras alınan renk verilir: kendi rengi olan
    # günler (seçili uçlar, seçilemeyenler) değişmez, seçici bir gün tutmazsa takvim Streamlit'in görünümüne döner.
    sidebar_text = st.get_option("theme.sidebar.textColor")
    if sidebar_text:
        rules.append(f"[data-testid='stDateInputCalendar'] {{ color: {sidebar_text}; }}")
    st.html(f"<style>{' '.join(rules)}</style>")


def card(name: str, system: q.SystemInfo | None = None, **kwargs):
    """Kart. Sistem verilirse üst şerit sistemin rengini alır."""
    return st.container(border=True, key=f"kart_{name}" + (f"_{system.system_id}" if system else ""), **kwargs)


def card_title(system: q.SystemInfo) -> str:
    return f"### {system.name} · {system.city}"


def legend(items: list[tuple[str, str]]) -> None:
    """Renk göstergesi: (işaretin CSS'i, metin). Metin kaçışlanır."""
    spans = "".join(
        f'<span style="display:inline-flex;align-items:center;gap:8px">'
        f'<span style="display:inline-block;flex:none;width:12px;height:12px;box-sizing:border-box;{css}"></span>'
        f'<span>{html.escape(text)}</span></span>' for css, text in items)
    st.html(f'<div style="display:flex;flex-wrap:wrap;gap:4px 24px;font-size:0.875rem">{spans}</div>')


def note(text: str, **kwargs) -> None:
    """Ana sayfadaki ikincil metin: küçük yazı, temanın grisi (grayTextColor). st.caption yazıyı saydamlaştırıp soldurur."""
    st.markdown(f":small[:gray[{text}]]", **kwargs)


def kpi(target, key: str, value: str, help_text: str) -> None:
    """Gösterge. st.metric uzun etiketi keser; görünen etiket bu yüzden satır kırabilen ayrı bir yazıdır."""
    with target.container(gap=None):
        note(KPI_LABELS[key], help=help_text)
        st.metric(KPI_LABELS[key], value, label_visibility="collapsed")


# ------------------------------------------------------------------ bölümler

def render_attribution(systems: list[q.SystemInfo]) -> None:
    st.divider()
    st.markdown(":small[**Lisans ve kaynak gösterimi**]")
    for system in systems:
        st.markdown(f":small[**{system.name}** ({system.city}): {escape_md(system.attribution)}]")


def render_freshness(latest_update: pd.DataFrame, info: dict[str, q.SystemInfo]) -> None:
    """Başlık satırındaki güncellik düğmesi; ayrıntı açılır pencerededir."""
    rows, stale = [], []
    for rec in latest_update.to_dict("records"):
        system = info[rec["system_id"]]
        age = q.data_age(rec["effective_collected_at"])
        if q.is_stale(age):
            stale.append(system.label)
        rows.append({"Sistem": system.label,
                     "Durum": "Güncel değil" if q.is_stale(age) else "Güncel",
                     "Verinin yaşı": q.format_age(age),
                     "Son toplama (UTC)": fmt_ts(rec["effective_collected_at"]),
                     "Yerel saat": fmt_ts(rec["effective_collected_at"], system.timezone),
                     "Kaynak last_updated (UTC)": fmt_ts(rec["source_last_updated"])})
    if not rows:
        return
    summary = f"Veri güncel değil ({len(stale)}/{len(rows)})" if stale else f"Veri güncel ({len(rows)}/{len(rows)})"
    with st.popover(summary, icon=":material/schedule:" if stale else ":material/check_circle:"):
        st.markdown("**Son veri güncellemesi**")
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        if stale:
            st.warning(f"Veri güncel değil ({', '.join(stale)}): son başarılı güncelleme "
                       f"{int(q.STALE_AFTER.total_seconds() // 60)} dakikadan eski. Collector Service ve Spark Runner "
                       "çalışmıyor olabilir; gösterilen değerler son işlenmiş snapshot'a aittir.")
        note("Son toplama: işlenmiş katmandaki en yeni snapshot'ın `effective_collected_at` değeri "
             "(snapshot'ın ilk geçerli gözlemi, sözleşme 15.3). Yerel saat `config/sources.yaml` → `timezone`.")


def render_system_card(rec: dict, system: q.SystemInfo, series: pd.DataFrame, latest_rec: dict | None,
                       freq_label: str) -> None:
    """Genel bakış kartı: aralıktaki son snapshot'ın göstergeleri ve toplam bisikletin küçük trendi."""
    pal = palette()
    st.markdown(card_title(system))
    if latest_rec is not None:
        age = q.data_age(latest_rec["effective_collected_at"])
        stale = q.is_stale(age)
        st.badge(f"{'Güncel değil' if stale else 'Güncel'} · {q.format_age(age)}",
                 icon=":material/schedule:" if stale else ":material/check_circle:", color="yellow" if stale else "green")
    kpi(st, "total_bikes", fmt_int(rec["total_bikes"]), "Aktif istasyonlarda SUM(num_bikes_available).")
    st.altair_chart(charts.series_chart(series, "total_bikes", KPI_LABELS["total_bikes"], system.timezone,
                                        charts.system_color(pal, system.system_id), pal, mini=True), width="stretch")
    note(f"Seçili tarih aralığı (UTC), {freq_label} ortalamaları; dikey eksen sıfırdan başlamaz.")

    dock_note = " (yalnızca docomo içinde okunmalı)" if system.system_id in q.DOCK_NOT_COMPARABLE else ""
    items = [
        ("active_stations", fmt_int(rec["active_stations"]), "is_installed AND is_renting."),
        ("total_stations", fmt_int(rec["total_stations"]), "Snapshot'taki bütün istasyonlar."),
        ("empty_station_ratio", fmt_pct(rec["empty_station_ratio"]),
         "num_bikes_available = 0 olan aktif istasyon / aktif istasyon."),
        ("full_station_ratio", fmt_pct(rec["full_station_ratio"]),
         "num_docks_available = 0 olan aktif istasyon / aktif istasyon." + dock_note),
        ("total_docks", fmt_int(rec["total_docks"]), "Aktif istasyonlarda SUM(num_docks_available)." + dock_note),
        ("avg_bikes_per_station", fmt_float(rec["avg_bikes_per_station"]), "Toplam bisiklet / aktif istasyon."),
        ("occupancy_rate", fmt_pct(rec["occupancy_rate"]),
         "SUM(bikes) / (SUM(bikes) + SUM(docks)), aktif istasyonlarda." + dock_note),
    ]
    grid = st.grid(2, min_column_width=105, gap=("small", "xxsmall"), vertical_alignment="bottom")
    for item in items:
        kpi(grid, *item)

    if latest_rec is not None and latest_rec["source_last_updated"] != rec["source_last_updated"]:
        st.info("Seçili tarih aralığı en güncel veriden önce bitiyor; değerler aralıktaki son snapshot'a aittir.")
    unknown = rec.get("docks_unknown_stations")
    if unknown:
        note(f"{fmt_int(unknown)} aktif istasyonda `num_docks_available` NULL. NULL sıfır sayılmaz: "
             "bu istasyonlar boş park yeri toplamına girmez ve dolu sayılmaz; bisikletleri toplam "
             "bisiklete ve occupancy'ye dahildir.")
    note(f"Snapshot: {fmt_ts(rec['effective_collected_at'])}")
    if system.system_id in q.DOCK_NOT_COMPARABLE:
        note(f"**{DOCOMO_SHORT_NOTE}**")
    with st.expander("Veri notları", icon=":material/info:", type="compact"):
        note(f"Snapshot: kaynak last_updated {fmt_ts(rec['source_last_updated'])} · "
             f"toplama {fmt_ts(rec['effective_collected_at'])} · "
             f"yerel {fmt_ts(rec['effective_collected_at'], system.timezone)}")
        if system.system_id in q.DOCK_NOT_COMPARABLE:
            st.warning(DOCOMO_DOCK_WARNING)
        if system.system_id in q.ACTIVITY_FLAGS_UNVERIFIED:
            st.warning(DOCOMO_FLAGS_WARNING)


def render_overview(snapshots: pd.DataFrame, latest: pd.DataFrame, selected: list[q.SystemInfo],
                    info: dict[str, q.SystemInfo], latest_update: pd.DataFrame, freq: str, freq_label: str) -> None:
    st.subheader("Göstergeler (son snapshot)")
    overall = {rec["system_id"]: rec for rec in latest_update.to_dict("records")}
    records = {rec["system_id"]: rec for rec in latest.to_dict("records")}
    series = q.bucket_series(snapshots, ["total_bikes"], freq)
    # Dar pencerede kartlar alt satıra geçer; sütunlar daralsa st.metric değerleri kesilirdi.
    grid = st.grid(len(selected), min_column_width=240)
    for system in selected:
        with grid, card("ozet", system, height="stretch"):
            render_system_card(records[system.system_id], system, series[series["system_id"] == system.system_id],
                               overall.get(system.system_id), freq_label)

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
        note("Toplam bisiklet ve toplam boş park yeri, filo büyüklükleri farklı olduğu için tabloda yok. "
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
    pal = palette()
    counts = q.map_status(points).value_counts()
    with card("harita", system):
        legend([(f"border-radius:50%;background:{charts.system_color(pal, system.system_id)}",
                 f"Bisikleti olan aktif istasyon: {fmt_int(counts.get('available', 0))}"),
                (f"border-radius:50%;border:2px solid {charts.EMPTY_COLOR}",
                 f"Bisikletsiz aktif istasyon: {fmt_int(counts.get('empty', 0))}"),
                (f"border-radius:50%;background:{charts.INACTIVE_COLOR};transform:scale(0.6)",
                 f"Aktif olmayan istasyon: {fmt_int(counts.get('inactive', 0))}")])
        st.pydeck_chart(charts.station_map(points, system.system_id, pal), height=560)
        note("Dolu dairenin yarıçapı bisiklet sayısının kareköküyle orantılıdır. "
             "Koordinatlar snapshot'la ASOF eşleşen SI görüntüsünden gelir.")
        if missing:
            note(f"{missing} istasyon SI ile eşleşmediği için (koordinat NULL) haritada yok.")
    st.dataframe(station_frame(points), hide_index=True, width="stretch", height=320)


def render_distribution(stations: pd.DataFrame, system: q.SystemInfo, color: str) -> None:
    dist = q.station_distribution(stations, system.system_id)
    if dist.kind == "fill":
        note(f"{fmt_int(dist.included)} aktif istasyonun doluluğu. Payda istasyondaki bisiklet ve boş park yeri "
             "toplamıdır; `capacity` kullanılmaz.")
        if dist.docks_unknown or dist.zero_total:
            note(f"Grafikte olmayan aktif istasyonlar: {fmt_int(dist.docks_unknown)} istasyonda boş park yeri "
                 f"bilinmiyor, {fmt_int(dist.zero_total)} istasyonda bisiklet ve boş park yeri toplamı 0.")
    else:
        note(f"{fmt_int(dist.included)} aktif istasyonun bisiklet sayısı. {system.name} için park yeri semantiği "
             "doğrulanmadığından doluluk yerine bisiklet sayısı gösterilir.")
    if dist.included:
        st.altair_chart(charts.distribution_chart(dist, color, palette()), width="stretch")
    else:
        st.info("Dağılımı hesaplanabilecek aktif istasyon yok.")


def render_stations(stations: pd.DataFrame, system: q.SystemInfo) -> None:
    st.subheader(f"İstasyon karşılaştırmaları – {system.label}")
    if stations.empty:
        st.info("Bu snapshot'ta istasyon yok.")
        return
    pal = palette()
    color = charts.system_color(pal, system.system_id)
    active = stations[stations["active"]]
    with card("istasyonlar", system):
        note(f"{fmt_int(len(stations))} istasyon, {fmt_int(len(active))} aktif. Grafikler ve listeler aktif "
             "istasyonlardan oluşur (boş ve dolu istasyon oranlarıyla aynı tanım); yalnızca \"Bisiklet\" "
             "sekmesi bütün istasyonları listeler.")
        if system.system_id in q.DOCK_NOT_COMPARABLE:
            note(f"**{DOCOMO_SHORT_NOTE}**")
            with st.expander("Veri notları", icon=":material/info:", type="compact"):
                st.warning(DOCOMO_DOCK_WARNING)
        most, docks, spread, bikes, no_bikes, no_docks = st.tabs(
            ["En fazla bisiklet", "Boş park yeri", "Dağılım", "Bisiklet", "Bisikletsiz", "Boş park yeri olmayan"])
        with most:
            top = q.top_bike_stations(stations, TOP_N)
            if top.empty:
                st.info("Aktif istasyon yok.")
            else:
                st.markdown(f"**En fazla bisiklet (ilk {TOP_N})**")
                st.altair_chart(charts.top_chart(top, "num_bikes_available", "Bisiklet", color, pal), width="stretch")
                st.dataframe(station_frame(top), hide_index=True, width="stretch")
        with docks:
            known = active[active["num_docks_available"].notna()].sort_values(
                ["num_docks_available", "station_id"], ascending=[False, True])
            if known.empty:
                st.info("Boş park yeri bilgisi olan aktif istasyon yok.")
            else:
                st.markdown(f"**En çok boş park yeri (ilk {TOP_N})**")
                st.altair_chart(charts.top_chart(known.head(TOP_N), "num_docks_available", "Boş park yeri", color, pal),
                                width="stretch")
                st.dataframe(station_frame(known), hide_index=True, width="stretch", height=320)
        with spread:
            render_distribution(stations, system, color)
        with bikes:
            st.dataframe(station_frame(stations.sort_values("num_bikes_available", ascending=False)),
                         hide_index=True, width="stretch", height=420)
        with no_bikes:
            empty = q.stations_without_bikes(stations)
            note(f"{fmt_int(len(empty))} aktif istasyonda kullanılabilir bisiklet yok.")
            if not empty.empty:
                st.dataframe(station_frame(empty), hide_index=True, width="stretch")
        with no_docks:
            full = q.stations_without_docks(stations)
            note(f"{fmt_int(len(full))} aktif istasyonda boş park yeri yok.")
            if not full.empty:
                st.dataframe(station_frame(full), hide_index=True, width="stretch")


def chart_pair():
    """Yan yana iki grafik alanı; dar pencerede alt alta."""
    grid = st.grid(2, min_column_width=260)
    return grid.cell(), grid.cell()


def titled_chart(target, title: str, chart) -> None:
    with target:
        st.markdown(f"**{title}**")
        st.altair_chart(chart, width="stretch")


def render_heatmap(snapshots: pd.DataFrame, system: q.SystemInfo) -> None:
    cells = q.hourly_heatmap(snapshots, system.system_id, system.timezone)
    if cells.empty:
        return
    with card("isi", system):
        st.markdown(f"### Saat × tarih – {system.name} · {system.city}")
        note(f"Hücre: o yerel saatteki ({system.timezone}) snapshot'ların ortalama kullanılabilir bisikleti. "
             "Satırlar takvim tarihidir; haftalık örüntü çıkarmaya yetecek tekrar yok. Verisi olmayan saat boş "
             "bırakılır. Sistem kenar çubuğundan seçilir; tarih filtresi UTC olduğu için ilk ve son gün kısmi "
             "olabilir.")
        st.altair_chart(charts.heatmap_chart(cells, system.system_id, palette()), width="stretch")


def render_series(snapshots: pd.DataFrame, selected: list[q.SystemInfo], focus: q.SystemInfo, freq: str,
                  freq_label: str, station: dict | None, station_series: pd.DataFrame | None) -> None:
    pal = palette()
    st.subheader("Zaman serileri")
    note(f"Zaman ekseni `effective_collected_at` (UTC). Her nokta sabit bir zaman aralığındaki ({freq_label}) "
         "snapshot'ların basit ortalamasıdır (snapshot tabanlı, zaman ağırlıklı değil). Veri olmayan aralıklar "
         "çizgiyle birleştirilmez. Sistemler ayrı grafiklerde gösterilir; şehirler arası saatlik/günlük örüntü "
         "karşılaştırması yapılmaz.")
    series = q.bucket_series(snapshots, ["total_bikes", "total_docks", "empty_station_ratio", "full_station_ratio"], freq)
    for system in selected:
        part = series[series["system_id"] == system.system_id]
        color = charts.system_color(pal, system.system_id)
        with card("seri", system):
            st.markdown(card_title(system))
            if part.empty or not (part["snapshots"] > 0).any():
                st.info("Seçili aralıkta bu sistem için zaman serisi verisi yok.")
                continue
            gaps = int((part["snapshots"] == 0).sum())
            if gaps:
                note(f"{fmt_int(gaps)} aralıkta veri yok (grafikte boşluk).")
            left, right = chart_pair()
            titled_chart(left, "Kullanılabilir bisiklet (aktif)", charts.series_chart(
                part, "total_bikes", "Kullanılabilir bisiklet", system.timezone, color, pal))
            titled_chart(right, "Boş park yeri (aktif)", charts.series_chart(
                part, "total_docks", "Boş park yeri", system.timezone, color, pal))
            titled_chart(st.container(), "Boş ve dolu istasyon oranı",
                         charts.ratio_chart(part, system.timezone, color, pal))
            if system.system_id in q.DOCK_NOT_COMPARABLE:
                note("docomo park yeri serisi ve dolu istasyon oranı yalnızca docomo içinde okunmalı "
                     "(sözleşme 10.2).")

    render_heatmap(snapshots, focus)

    with card("istasyon", station["system"] if station else None):
        st.markdown("### Seçilen istasyon")
        if station is None:
            st.info("Kenar çubuğundan bir istasyon seçin.")
            return
        if station_series is None or station_series.empty:
            st.info("Seçili aralıkta bu istasyon için veri yok.")
            return
        system = station["system"]
        color = charts.system_color(pal, system.system_id)
        note(f"{escape_md(station['label'])} – {system.label}")
        bucketed = q.bucket_series(station_series, ["num_bikes_available", "num_docks_available"], freq,
                                   group_column=None)
        left, right = chart_pair()
        titled_chart(left, "Bisiklet", charts.series_chart(
            bucketed, "num_bikes_available", "Bisiklet", system.timezone, color, pal))
        titled_chart(right, "Boş park yeri", charts.series_chart(
            bucketed, "num_docks_available", "Boş park yeri", system.timezone, color, pal))


def render_quality_card(rec: dict, system: q.SystemInfo, coverage: pd.DataFrame) -> None:
    pal = palette()
    total = rec["rows"]
    counts = {"OK": rec["ok"], "STALE": rec["stale"], "ANOMALOUS": rec["anomalous"]}
    st.markdown(card_title(system))
    left, right = st.columns([2, 3], gap="large")
    with left:
        st.markdown("**`last_reported_quality` payları**")
        st.altair_chart(charts.quality_chart(counts, total, pal), width="stretch")
        legend([(f"border-radius:3px;background:{charts.QUALITY_COLORS[name]}",
                 f"{name}: {fmt_int(count)} ({fmt_pct(q._ratio(count, total))})") for name, count in counts.items()])
    with right:
        st.markdown("**Toplama kapsamı (saatlik snapshot sayısı, UTC)**")
        if coverage.empty:
            st.info("Seçili aralıkta snapshot yok.")
        else:
            st.altair_chart(charts.coverage_chart(coverage, system.system_id, pal), width="stretch")
            blank = int((coverage["snapshots"] == 0).sum())
            note(f"Seçili aralıktaki {fmt_int(len(coverage))} saatin {fmt_int(blank)} tanesinde snapshot yok "
                 "(şeritte boş).")
    if system.system_id == "docomo_tokyo":
        note("docomo daha seyrek yayımlar: saatlik snapshot sayısının düşük olması tek başına veri kaybı "
             "anlamına gelmez.")
        st.warning(DOCOMO_CAPACITY_WARNING)
    notes = {"docomo_tokyo": [DOCOMO_QUALITY_NOTE],
             "citi_bike": [CITI_BIKE_QUALITY_NOTE, CITI_BIKE_CAPACITY_NOTE]}.get(system.system_id)
    if notes:
        with st.expander("Veri notları", icon=":material/info:", type="compact"):
            for text in notes:
                st.info(text)


def render_quality(quality: pd.DataFrame, snapshots: pd.DataFrame, selected: list[q.SystemInfo],
                   info: dict[str, q.SystemInfo], start: date, end: date) -> None:
    st.subheader("Veri kalitesi")
    note("Sayılar istasyon-snapshot satırlarıdır (seçili tarih aralığı). Kalite sınıflandırması değiştirilmez.")
    if quality.empty:
        st.info("Seçili aralıkta kalite verisi yok.")
    else:
        coverage = q.hourly_coverage(snapshots, start, end)
        records = {rec["system_id"]: rec for rec in quality.to_dict("records")}
        for system in (s for s in selected if s.system_id in records):
            with card("kalite", system):
                render_quality_card(records[system.system_id], system,
                                    coverage[coverage["system_id"] == system.system_id])
        rows = []
        for rec in quality.to_dict("records"):
            total = rec["rows"]
            rows.append({("", "Sistem"): info[rec["system_id"]].label, ("", "Satır"): fmt_int(total),
                         ("last_reported_quality", "OK"): fmt_int(rec["ok"]),
                         ("last_reported_quality", "STALE"): fmt_int(rec["stale"]),
                         ("last_reported_quality", "ANOMALOUS"): fmt_int(rec["anomalous"]),
                         ("last_reported_quality", "ANOMALOUS payı"): fmt_pct(q._ratio(rec["anomalous"], total)),
                         ("", "SI eşleşmesi yok"): fmt_int(rec["si_unmatched"]),
                         ("capacity_exceeded", "true"): fmt_int(rec["capacity_exceeded_true"]),
                         ("capacity_exceeded", "false"): fmt_int(rec["capacity_exceeded_false"]),
                         ("capacity_exceeded", "NULL"): fmt_int(rec["capacity_exceeded_null"])})
        table = pd.DataFrame(rows)
        table.columns = pd.MultiIndex.from_tuples(table.columns)
        st.dataframe(table, hide_index=True, width="stretch")
    st.markdown(
        "- **`last_reported_quality`** (sözleşme 8.2): `OK` istasyonun son bildirimi geçerli ve 24 saatten yeni; "
        "`STALE` 24 saatten eski; `ANOMALOUS` 2000 öncesi veya kaynak zamanından ileri bir değer.\n"
        "- **SI eşleşmesi yok (`si_matched = false`)**: SS satırı için o ana kadar toplanmış SI görüntüsü bulunamadı; "
        "ad, koordinat ve kapasite boştur, satır silinmez.\n"
        "- **`capacity_exceeded`**: `bisiklet + boş park yeri > capacity`. Eşleşme yoksa veya alanlardan biri NULL ise "
        "değerlendirilemez (NULL). Satırlar reddedilmez, değerler düzeltilmez.")


# ------------------------------------------------------------------ sayfa

def main() -> None:
    st.set_page_config(page_title="GBFS Dashboard", layout="wide")
    apply_card_style()
    # Güncellik düğmesi sorgudan sonra bu satıra eklenir.
    head = st.container(horizontal=True, vertical_alignment="center", horizontal_alignment="distribute")
    head.title("GBFS Bisiklet Paylaşım Dashboard'u", width="content")

    try:
        systems = get_systems()
    except Exception:  # noqa: BLE001
        log.exception("sources.yaml okunamadı")
        st.error("Kaynak yapılandırması (config/sources.yaml) okunamadı.")
        return
    info = {s.system_id: s for s in systems}
    path = processed_dir()

    # Kenar çubuğunun sırası sabittir: bölüm, filtreler (bir kısmı veri okunduktan sonra eklenir), yenileme.
    nav, filters, footer = st.sidebar.container(), st.sidebar.container(), st.sidebar.container()
    section = nav.radio("Bölüm", SECTIONS)
    with footer:
        # help verilmez: ipucu üstteki sistem seçicisini örtüp tıklanmasını engelliyor.
        if st.button("Önbelleği temizle ve yenile", icon=":material/refresh:", width="stretch"):
            st.cache_data.clear()
            st.cache_resource.clear()
            st.rerun()
        st.caption(f"Sorgu sonuçları {CACHE_TTL_SEC // 60} dakika önbellekte tutulur. Düğme, sorgu sonuçlarını ve DuckDB "
                   "bağlantısını yeniden oluşturur.")
    with filters:
        st.markdown("**Filtreler**")
        countries = sorted({s.country for s in systems})
        chosen_countries = st.multiselect("Ülke", countries, default=countries)
        candidates = [s for s in systems if s.country in chosen_countries]
        chosen_ids = st.multiselect("Şehir / sistem", [s.system_id for s in candidates],
                                    default=[s.system_id for s in candidates],
                                    format_func=lambda sid: info[sid].label if sid in info else sid)

    selected = [info[sid] for sid in chosen_ids]
    if not selected:
        st.info("En az bir ülke ve şehir/sistem seçin.")
        render_attribution(systems)
        return
    note("Seçili sistemler: " + " · ".join(f"{s.label} ({s.country})" for s in selected))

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

    with filters:
        picked = st.date_input("Tarih aralığı (UTC)", value=(first, last), min_value=first, max_value=last,
                               format="DD.MM.YYYY")
        start, end = (picked if isinstance(picked, (tuple, list)) and len(picked) == 2
                      else ((picked[0], picked[0]) if isinstance(picked, (tuple, list)) and picked else (first, last)))
        freq_label = st.selectbox("Zaman serisi aralığı", list(BUCKETS), index=1)

    for sid in no_data:
        st.warning(f"{info[sid].label}: işlenmiş veri bulunamadı.")

    latest_update = safe(get_latest_update, path, ids)
    if latest_update is not None:
        with head:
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
        with filters:
            if len(with_data) > 1:
                focus_id = st.selectbox("İstasyon görünümü için sistem", [s.system_id for s in with_data],
                                        format_func=lambda sid: info[sid].label if sid in info else sid,
                                        help="Harita, istasyon listeleri, saat × tarih ısı haritası ve istasyon serisi "
                                             "bu sistemi gösterir.")
                focus = info[focus_id]
        snap = latest[latest["system_id"] == focus.system_id].iloc[0]
        loaded = safe(get_stations, path, focus.system_id, snap["source_last_updated"], snap["collected_date"])
        stations = loaded if loaded is not None else pd.DataFrame()
        if section == "Zaman serileri":
            with filters:
                if stations.empty:
                    st.caption("İstasyon listesi boş.")
                else:
                    labels = dict(zip(stations["station_id"], stations.apply(station_label, axis=1)))
                    station_id = st.selectbox("İstasyon (zaman serisi)", list(labels), format_func=lambda sid: labels.get(sid, sid),
                                              index=None, placeholder="İstasyon ara…")
                    if station_id is not None:
                        station = {"id": station_id, "label": labels[station_id], "system": focus}

    if section == "Genel bakış":
        safe(render_overview, snapshots, latest, with_data, info, latest_update, BUCKETS[freq_label], freq_label)
    elif section == "Harita":
        if stations.empty:
            st.info("Seçili snapshot için istasyon listesi boş.")
        else:
            # Her sistemin haritası sayfada kendi yerindedir. Aynı yere çizilince tarayıcı yeni haritayı önce eski
            # sistemin verisiyle kuruyor; kareler gecikirse (ör. sekme arkadayken) harita eski şehirde kalıyordu.
            places = {s.system_id: st.container() for s in systems}
            with places[focus.system_id]:
                safe(render_map, stations, focus)
    elif section == "İstasyonlar":
        safe(render_stations, stations, focus)
    elif section == "Zaman serileri":
        series = (safe(get_station_series, path, focus.system_id, station["id"], start, end)
                  if station is not None else None)
        safe(render_series, snapshots, with_data, focus, BUCKETS[freq_label], freq_label, station, series)
    elif section == "Veri kalitesi":
        quality = safe(get_quality, path, ids, start, end)
        if quality is not None:
            safe(render_quality, quality, snapshots, with_data, info, start, end)

    render_attribution(systems)


main()
