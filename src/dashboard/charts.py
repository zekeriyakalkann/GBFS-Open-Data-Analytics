"""Dashboard'un renkleri ve grafikleri (Altair, pydeck). Streamlit'ten bağımsızdır; hesap yapmaz.

Veri src/dashboard/queries.py'den hazır gelir. Sistem renkleri `system_id`'ye sabittir: filtre veya sıralama
değişince bir sistemin rengi değişmez. Yazılar Streamlit temasının metin rengini kullanır, veri rengini değil.
"""

from __future__ import annotations

from dataclasses import dataclass

import altair as alt
import pandas as pd
import pydeck as pdk

from src.dashboard import queries as q


@dataclass(frozen=True)
class Palette:
    surface: str        # kart zemini
    text: str           # grafiğe yazılan değerler
    muted: str          # ikincil metin ve ikinci seri
    border: str
    systems: dict[str, str]
    scale_end: str      # sıralı renk ölçeğinin en yüksek değeri bu renge doğru gider


LIGHT = Palette(surface="#FFFFFF", text="#14213A", muted="#56627A", border="#DCE2EB", scale_end="#14213A",
                systems={"citi_bike": "#2B7FD9", "docomo_tokyo": "#6B2FA8", "bicing": "#D9590F"})
DARK = Palette(surface="#151C28", text="#E8EDF6", muted="#9AA8BD", border="#2A3547", scale_end="#FFFFFF",
               systems={"citi_bike": "#52A3F2", "docomo_tokyo": "#8548D0", "bicing": "#E76624"})

EMPTY_COLOR = "#C8323A"         # haritada bisikletsiz istasyon
INACTIVE_COLOR = "#8A94A6"
QUALITY_COLORS = {"OK": "#2B7FD9", "STALE": "#B57900", "ANOMALOUS": "#C8323A"}

# Harita yarıçapı (piksel) = katsayı × √bisiklet: daire alanı bisiklet sayısıyla orantılıdır.
MAP_RADIUS_FACTOR = 1.1

NUMBER_LOCALE = alt.Locale(number=alt.NumberLocale(decimal=",", thousands=".", grouping=[3], currency=["", ""]))
# Gün başında tarih, gün içinde saat: uzun aralıkta etiketler sıkışmaz.
TIME_LABEL = ("utchours(datum.value) == 0 && utcminutes(datum.value) == 0 ? utcFormat(datum.value, '%d.%m') "
              ": utcFormat(datum.value, '%H:%M')")
PERCENT_LABEL = "'%' + format(datum.value * 100, '.0f')"


def system_color(palette: Palette, system_id: str) -> str:
    return palette.systems.get(system_id, palette.muted)


def mix(first: str, second: str, share: float) -> str:
    """İki hex rengin karışımı; share = ikinci rengin payı."""
    a, b = (tuple(int(c[i:i + 2], 16) for i in (1, 3, 5)) for c in (first, second))
    return "#" + "".join(f"{round(x * (1 - share) + y * share):02X}" for x, y in zip(a, b))


def ramp(palette: Palette, system_id: str) -> list[str]:
    """Tek renkli sıralı ölçek: az → zemine yakın, çok → zeminden uzak."""
    color = system_color(palette, system_id)
    return [mix(palette.surface, color, 0.18), color, mix(color, palette.scale_end, 0.45)]


def _finish(chart: alt.Chart | alt.LayerChart, height: int, palette: Palette) -> alt.Chart | alt.LayerChart:
    """Ortak ayarlar: saydam zemin (kartın zemini görünür), ikincil metin renginde eksen yazıları, Türkçe sayı biçimi."""
    return (chart.properties(height=height, background="transparent",
                             padding={"left": 0, "top": 5, "right": 5, "bottom": 5})
            .configure(locale=NUMBER_LOCALE).configure_view(stroke=None)
            .configure_axis(labelColor=palette.muted, titleColor=palette.muted)
            .configure_axisY(labelFlush=False)      # uçtaki etiket kendi çizgisinin hizasında kalır
            .configure_legend(labelColor=palette.muted, titleColor=palette.muted))


# ------------------------------------------------------------------ zaman serileri

def _with_times(points: pd.DataFrame, tz_name: str) -> pd.DataFrame:
    return points.assign(utc=points["bucket"].dt.strftime("%d.%m.%Y %H:%M UTC"),
                         local=points["bucket"].dt.tz_convert(tz_name).dt.strftime(f"%d.%m.%Y %H:%M ({tz_name})"))


def _time_x(title: str | None, ticks: int) -> alt.X:
    return alt.X("bucket:T", title=title, scale=alt.Scale(type="utc"),
                 axis=alt.Axis(labelExpr=TIME_LABEL, tickCount=ticks, grid=False, labelOverlap=True))


def series_chart(series: pd.DataFrame, value: str, title: str, tz_name: str, color: str, palette: Palette,
                 mini: bool = False) -> alt.LayerChart:
    """Tek sistemin serisi. `segment` ile çizilir: veri olmayan aralıklar çizgiyle birleştirilmez.

    Komşusu olmayan aralık çizgi oluşturmaz, nokta olarak gösterilir (`dot`). mini=True: karttaki küçük trend.
    """
    data = _with_times(q.line_points(series, value), tz_name)
    if mini:
        data["dot"] |= data["bucket"] == data["bucket"].max()       # son değer de işaretlenir
        y = alt.Y(f"{value}:Q", title=None, scale=alt.Scale(zero=False), axis=alt.Axis(tickCount=2, format=",.0f"))
    else:
        y = alt.Y(f"{value}:Q", title=None, axis=alt.Axis(tickCount=5, format=",.0f"))
    base = alt.Chart(data).encode(x=_time_x(None if mini else "effective_collected_at (UTC)", 4 if mini else 6), y=y)
    hover = alt.selection_point(fields=["bucket"], nearest=True, on="pointerover", clear="pointerout", empty=False)
    line = base.mark_line(color=color, strokeWidth=2, strokeJoin="round", strokeCap="round").encode(detail="segment:N")
    dots = base.transform_filter("datum.dot").mark_circle(color=color, size=50, opacity=1)
    target = base.mark_point(color=color, filled=True, size=70).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip(f"{value}:Q", title=title, format=",.1f"), alt.Tooltip("utc:N", title="Aralık (UTC)"),
                 alt.Tooltip("local:N", title="Yerel saat"),
                 alt.Tooltip("snapshots:Q", title="Snapshot sayısı")]).add_params(hover)
    return _finish(line + dots + target, 90 if mini else 240, palette)


def ratio_chart(series: pd.DataFrame, tz_name: str, color: str, palette: Palette) -> alt.LayerChart:
    """Boş ve dolu istasyon oranı (tek sistem, tek eksen). Ayrım renk ve çizgi deseniyle birlikte verilir."""
    measures = {"empty_station_ratio": "Boş istasyon oranı", "full_station_ratio": "Dolu istasyon oranı"}
    data = pd.concat([_with_times(q.line_points(series, col), tz_name).assign(measure=label, ratio=lambda d, c=col: d[c])
                      for col, label in measures.items()], ignore_index=True)
    data["ratio"] = data["ratio"].astype("float64")
    data["percent"] = data["ratio"] * 100
    names = list(measures.values())
    legend = alt.Legend(title=None, orient="top", direction="horizontal", symbolType="stroke", symbolSize=300)
    base = alt.Chart(data).encode(
        x=_time_x("effective_collected_at (UTC)", 10),
        y=alt.Y("ratio:Q", title=None, axis=alt.Axis(labelExpr=PERCENT_LABEL, tickCount=5)),
        color=alt.Color("measure:N", scale=alt.Scale(domain=names, range=[color, palette.muted]), legend=legend))
    hover = alt.selection_point(fields=["bucket", "measure"], nearest=True, on="pointerover", clear="pointerout", empty=False)
    line = base.mark_line(strokeWidth=2, strokeJoin="round").encode(
        detail="segment:N",
        strokeDash=alt.StrokeDash("measure:N", scale=alt.Scale(domain=names, range=[[1, 0], [6, 3]]), legend=legend))
    dots = base.transform_filter("datum.dot").mark_circle(size=50, opacity=1)
    target = base.mark_point(filled=True, size=70).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip("measure:N", title="Ölçü"), alt.Tooltip("percent:Q", title="Oran (%)", format=".1f"),
                 alt.Tooltip("utc:N", title="Aralık (UTC)"), alt.Tooltip("local:N", title="Yerel saat"),
                 alt.Tooltip("snapshots:Q", title="Snapshot sayısı")]).add_params(hover)
    return _finish(line + dots + target, 220, palette)


def heatmap_chart(cells: pd.DataFrame, system_id: str, palette: Palette) -> alt.LayerChart:
    """Yerel tarih × yerel saat. Verisi olmayan hücre yalnızca çerçevedir, renk almaz."""
    data = cells.assign(day=[d.strftime("%d.%m.%Y") for d in cells["local_date"]],
                        span=[f"{h:02d}:00–{h:02d}:59" for h in cells["hour"]],
                        state=["Veri yok" if n == 0 else "Değer bilinmiyor" if pd.isna(v) else "Veri var"
                               for n, v in zip(cells["snapshots"], cells["total_bikes"])])
    days = list(dict.fromkeys(data["day"]))
    base = alt.Chart(data).encode(
        x=alt.X("hour:O", title="Yerel saat",
                axis=alt.Axis(labelAngle=0, labelFlush=False, labelExpr="format(datum.value, '02d')")),
        y=alt.Y("day:O", title=None, sort=days))
    grid = base.mark_rect(fill="transparent", stroke=palette.border, strokeWidth=0.5).encode(
        tooltip=[alt.Tooltip("state:N", title="Durum"), alt.Tooltip("day:N", title="Yerel tarih"),
                 alt.Tooltip("span:N", title="Yerel saat")])
    filled = base.transform_filter("isValid(datum.total_bikes)").mark_rect(
        stroke=palette.surface, strokeWidth=2).encode(
        color=alt.Color("total_bikes:Q", scale=alt.Scale(range=ramp(palette, system_id), zero=False),
                        legend=alt.Legend(title="Ort. bisiklet", orient="right", format=",.0f", tickCount=4,
                                          gradientLength=110)),
        tooltip=[alt.Tooltip("total_bikes:Q", title="Ort. kullanılabilir bisiklet", format=",.1f"),
                 alt.Tooltip("day:N", title="Yerel tarih"), alt.Tooltip("span:N", title="Yerel saat"),
                 alt.Tooltip("snapshots:Q", title="Snapshot sayısı")])
    return _finish(grid + filled, max(150, 24 * len(days) + 60), palette)


# ------------------------------------------------------------------ istasyonlar

def top_chart(stations: pd.DataFrame, value: str, title: str, color: str, palette: Palette) -> alt.LayerChart:
    """İlk N istasyon; değer çubuğun ucunda yazılır. Aynı adlı istasyonlar kimlikle ayrılır."""
    names = [n if isinstance(n, str) and n else "(adı yok)" for n in stations["name"]]
    labels = [f"{n} ({sid})" if names.count(n) > 1 else n for n, sid in zip(names, stations["station_id"])]
    data = pd.DataFrame({"label": labels, "station_id": stations["station_id"].to_numpy(),
                         "value": pd.to_numeric(stations[value]).to_numpy()})
    base = alt.Chart(data).encode(
        x=alt.X("value:Q", title=None, axis=None),
        y=alt.Y("label:N", sort=labels, title=None, axis=alt.Axis(labelLimit=260, ticks=False, domain=False)),
        tooltip=[alt.Tooltip("label:N", title="İstasyon"), alt.Tooltip("station_id:N", title="Kimlik"),
                 alt.Tooltip("value:Q", title=title, format=",.0f")])
    bars = base.mark_bar(color=color, size=16, cornerRadiusEnd=4)
    text = base.mark_text(align="left", dx=6, fontSize=13, color=palette.text).encode(text=alt.Text("value:Q", format=",.0f"))
    return _finish(bars + text, max(80, 26 * len(data)), palette)


def distribution_chart(dist: q.StationDistribution, color: str, palette: Palette) -> alt.Chart:
    """İstasyon dağılımı: doluluk (yüzde aralıkları) veya bisiklet sayısı."""
    bins = dist.bins
    if dist.kind == "fill":
        labels = [f"%{round(lo * 100)}–{round(hi * 100)}" for lo, hi in zip(bins["lower"], bins["upper"])]
        title = "İstasyon doluluğu: bisiklet / (bisiklet + boş park yeri)"
    else:
        labels = [str(lo) if lo == hi else f"{lo}–{hi}" for lo, hi in zip(bins["lower"], bins["upper"])]
        title = "Kullanılabilir bisiklet sayısı"
    data = pd.DataFrame({"label": labels, "stations": bins["stations"].to_numpy()})
    data["share"] = 100 * data["stations"] / max(dist.included, 1)
    chart = alt.Chart(data).mark_bar(color=color, cornerRadiusEnd=4).encode(
        x=alt.X("label:O", sort=labels, title=title,
                scale=alt.Scale(paddingInner=0.06, paddingOuter=0.02), axis=alt.Axis(labelAngle=0, labelOverlap=True)),
        y=alt.Y("stations:Q", title="Aktif istasyon", axis=alt.Axis(tickCount=5, tickMinStep=1, format=",.0f")),
        tooltip=[alt.Tooltip("stations:Q", title="Aktif istasyon", format=",.0f"), alt.Tooltip("label:N", title="Aralık"),
                 alt.Tooltip("share:Q", title="Pay (%)", format=".1f")])
    return _finish(chart, 300, palette)


def station_map(points: pd.DataFrame, system_id: str, palette: Palette) -> pdk.Deck:
    """Durum başına bir katman. İpucu düz metindir: istasyon adı dış kaynaktan gelir, HTML olarak yorumlanmaz."""
    color = system_color(palette, system_id)
    data = pd.DataFrame({
        "lon": points["lon"].astype(float), "lat": points["lat"].astype(float), "status": q.map_status(points),
        "radius": MAP_RADIUS_FACTOR * points["num_bikes_available"].astype(float) ** 0.5,
        "tip": [_tip(*row) for row in zip(points["name"], points["num_bikes_available"],
                                          points["num_docks_available"], points["active"])]})

    def layer(status: str, **kwargs) -> pdk.Layer:
        part = data.loc[data["status"] == status, ["lon", "lat", "radius", "tip"]]
        return pdk.Layer("ScatterplotLayer", id=status, data=part, get_position="[lon, lat]", pickable=True,
                         radius_units="'pixels'", line_width_units="'pixels'", **kwargs)

    layers = [layer("inactive", get_radius=2.5, get_fill_color=_rgb(INACTIVE_COLOR, 200)),
              layer("available", get_radius="radius", get_fill_color=_rgb(color, 170), stroked=True,
                    get_line_color=[255, 255, 255, 200], get_line_width=0.5),
              layer("empty", get_radius=4, filled=False, stroked=True, get_line_color=_rgb(EMPTY_COLOR, 255),
                    get_line_width=1.5)]
    # Uzak birkaç istasyon görünümü genişletmesin: kenarlardaki %2 dışarıda tutulur.
    core = points[["lon", "lat"]].astype(float)
    core = core[(core >= core.quantile(0.02)).all(axis=1) & (core <= core.quantile(0.98)).all(axis=1)]
    core = core if len(core) else points[["lon", "lat"]].astype(float)
    view = pdk.data_utils.compute_view(core.drop_duplicates()) if len(core.drop_duplicates()) > 1 else None
    zoom = min(view.zoom, 13) if view is not None else 13
    state = pdk.ViewState(latitude=float((core["lat"].min() + core["lat"].max()) / 2),
                          longitude=float((core["lon"].min() + core["lon"].max()) / 2), zoom=zoom)
    # map_style=None: altlık harita Streamlit temasına göre seçilir (açık / koyu).
    return pdk.Deck(layers=layers, initial_view_state=state, map_style=None,
                    tooltip={"text": "{tip}", "style": {"backgroundColor": "#14213A", "color": "#FFFFFF",
                                                         "fontSize": "13px", "borderRadius": "6px"}})


def _rgb(color: str, alpha: int) -> list[int]:
    return [*(int(color[i:i + 2], 16) for i in (1, 3, 5)), alpha]


def _tip(name, bikes, docks, active) -> str:
    title = name if isinstance(name, str) and name else "(adı yok)"
    if title.startswith("@@"):      # deck.gl JSON'da "@@" ile başlayan metin ifade sayılır
        title = " " + title
    lines = [title, f"Bisiklet: {int(bikes)}", f"Boş park yeri: {'bilinmiyor' if pd.isna(docks) else int(docks)}"]
    return "\n".join(lines if active else [*lines, "Aktif değil"])


# ------------------------------------------------------------------ veri kalitesi

def quality_chart(counts: dict[str, int], total: int, palette: Palette) -> alt.Chart:
    """OK / STALE / ANOMALOUS payları, tek yığılmış çubuk. Sayılar çubuğun altındaki göstergede yazılır.

    Parçaların arasındaki çizgi 1 pikseldir: daha kalını %1'in altındaki parçayı tümüyle örter.
    """
    data = pd.DataFrame([{"quality": k, "rows": v, "share": 100 * v / max(total, 1), "order": i}
                         for i, (k, v) in enumerate(counts.items()) if v])
    chart = alt.Chart(data).mark_bar(size=28, stroke=palette.surface, strokeWidth=1).encode(
        x=alt.X("rows:Q", stack="normalize", title=None, axis=None),
        color=alt.Color("quality:N", legend=None,
                        scale=alt.Scale(domain=list(QUALITY_COLORS), range=list(QUALITY_COLORS.values()))),
        order="order:Q",
        tooltip=[alt.Tooltip("quality:N", title="last_reported_quality"),
                 alt.Tooltip("rows:Q", title="Satır", format=",.0f"), alt.Tooltip("share:Q", title="Pay (%)", format=".2f")])
    return _finish(chart, 44, palette)


def coverage_chart(coverage: pd.DataFrame, system_id: str, palette: Palette) -> alt.LayerChart:
    """Saatlik snapshot sayısı şeridi (tek sistem, UTC). Snapshot'ı olmayan saat çizilmez."""
    # Dolu iki saat arasında kenar yumuşatma çizgisi kalmasın diye hücre, dolu komşusunun altına biraz uzar.
    joined = (coverage["snapshots"].shift(-1, fill_value=0) > 0).to_numpy()
    data = coverage.assign(stop=coverage["bucket"] + pd.Timedelta(hours=1), strip="",
                           edge=coverage["bucket"] + pd.to_timedelta([80 if j else 60 for j in joined], unit="min"),
                           hour=coverage["bucket"].dt.strftime("%d.%m.%Y %H:00 UTC"))
    # Çerçeve seçili aralığın tamamıdır: baştaki ve sondaki verisiz saatler de eksende yer alır.
    extent = pd.DataFrame({"bucket": [data["bucket"].min()], "stop": [data["stop"].max()], "strip": ""})
    x = alt.X("bucket:T", title=None, scale=alt.Scale(type="utc", nice=False),
              axis=alt.Axis(labelExpr=TIME_LABEL, tickCount=8, grid=False, labelOverlap=True))
    y = alt.Y("strip:N", title=None, axis=None, scale=alt.Scale(padding=0))
    color = alt.Color("snapshots:Q", scale=alt.Scale(range=ramp(palette, system_id), domainMin=0),
                      legend=alt.Legend(title="Snapshot / saat", orient="top", format=",.0f", tickCount=3,
                                        gradientLength=140, gradientThickness=8))
    frame = alt.Chart(extent).mark_rect(fill="transparent", stroke=palette.border).encode(
        x=x, x2="stop:T", y=y, tooltip=alt.value(None))     # ipucu yalnızca snapshot'ı olan saatlerde
    cells = alt.Chart(data[data["snapshots"] > 0]).mark_rect().encode(
        x=x, x2="edge:T", y=y,
        color=color,
        tooltip=[alt.Tooltip("snapshots:Q", title="Snapshot sayısı"), alt.Tooltip("hour:N", title="Saat")])
    return _finish(frame + cells, 150, palette)
