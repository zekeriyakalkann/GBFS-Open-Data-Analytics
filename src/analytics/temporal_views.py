"""DuckDB zamansal katmanı: effective_collected_at görünümleri ve SI–SS ASOF JOIN (sözleşme 2. bölüm).

Görünümler bir DuckDB bağlantısında, işlenmiş Parquet dosyaları üzerinde tanımlanır. Kalıcı .duckdb dosyası ve
tablo oluşturulmaz; Parquet dosyaları okunur, hiçbir şey yazılmaz (kullanıcı kararı, 28.11.2026).

    import duckdb
    from src.analytics.temporal_views import create_temporal_views
    con = duckdb.connect()                 # bellekte
    create_temporal_views(con)             # data/processed (config/settings.yaml → paths.processed)

Komut satırı (proje kökünde, .venv etkin):
    python -m src.analytics.temporal_views      # görünümleri kurar ve satır sayılarını yazdırır

Görünümler:
    raw_messages_station_information, raw_messages_station_status   Raw Message Layer (sözleşme 12.9)
    station_information, station_status                             işlenmiş katmanlar (13.8, 14.8)
    station_information_effective, station_status_effective         + effective_collected_at
    station_status_si_asof                                           SS satırları + eşleşen SI görüntüsü

effective_collected_at (sözleşme 2. bölüm; kullanıcı kararları 27.11 ve 28.11.2026):
    Her işlenmiş snapshot (system_id, source_last_updated) için Raw Message Layer'daki ilk gözlem zamanıdır:
    MIN(collected_at). Yalnızca sha256_valid = true olan ve value_sha256 değeri seçilen snapshot'ın içeriğiyle
    aynı olan ham mesajlar sayılır. Seçilen snapshot'ın içeriği, işlenmiş satırın collection_id'si ile ham
    katmandan alınır (13.5). Fiziksel collected_at kolonu değiştirilmez.

station_status_si_asof:
    Her SS satırı, aynı (system_id, station_id) için effective_collected_at değeri SS satırınınkinden küçük veya
    ona eşit olan en güncel SI satırıyla eşleşir (ASOF LEFT JOIN, istasyon bazında). SS satırı hiçbir zaman
    silinmez: eşleşme yoksa SI kolonları NULL, si_matched = false olur. Eşleşen SI görüntüsü si_collection_id,
    si_source_last_updated ve si_effective_collected_at kolonlarında korunur.
    capacity_exceeded = num_bikes_available + num_docks_available > capacity (sözleşme 6.2 kural 9, 8.1).
    Değerlendirilemeyen satırda (eşleşme yok, capacity veya num_docks_available NULL) NULL'dur.
    Kayıt reddedilmez, değer düzeltilmez.
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

FEEDS = ("station_information", "station_status")
BASE_VIEWS = tuple(f"raw_messages_{feed}" for feed in FEEDS) + FEEDS
EFFECTIVE_VIEWS = tuple(f"{feed}_effective" for feed in FEEDS)
ASOF_VIEW = "station_status_si_asof"
ALL_VIEWS = BASE_VIEWS + EFFECTIVE_VIEWS + (ASOF_VIEW,)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _parquet_glob(directory: Path) -> str:
    return _sql_literal(f"{Path(directory).as_posix()}/**/*.parquet")


def base_views_sql(processed_dir: Path | str, feed: str) -> list[str]:
    """Bir feed'in Raw Message Layer ve işlenmiş katman görünümleri (sözleşme 12.9, 13.8, 14.8)."""
    processed = Path(processed_dir)
    return [
        f"CREATE OR REPLACE VIEW raw_messages_{feed} AS SELECT * FROM read_parquet("
        f"{_parquet_glob(processed / 'raw_messages' / feed)}, hive_partitioning = true)",
        f"CREATE OR REPLACE VIEW {feed} AS SELECT * FROM read_parquet("
        f"{_parquet_glob(processed / feed)}, hive_partitioning = true)",
    ]


def effective_view_sql(feed: str) -> str:
    """{feed}_effective: işlenmiş satırlar + effective_collected_at. SI ve SS için aynı mantık."""
    return f"""
CREATE OR REPLACE VIEW {feed}_effective AS
WITH selected_snapshot AS (
    -- İşlenmiş katmandaki her snapshot ve içeriği: seçilen collection_id'nin ham mesajındaki value_sha256.
    -- Replay ile aynı collection_id birden fazla ham satırda olabilir (12.8); DISTINCT tekilleştirir.
    SELECT DISTINCT p.system_id, p.source_last_updated, r.value_sha256
    FROM {feed} AS p
    JOIN raw_messages_{feed} AS r
      ON r.collection_id = p.collection_id
     AND r.sha256_valid
),
first_seen AS (
    -- Aynı anahtar ve aynı içerikteki bütün geçerli ham kopyaların en erken collected_at değeri.
    SELECT s.system_id, s.source_last_updated, MIN(r.collected_at) AS effective_collected_at
    FROM selected_snapshot AS s
    JOIN raw_messages_{feed} AS r
      ON r.system_id = s.system_id
     AND r.source_last_updated = s.source_last_updated
     AND r.sha256_valid
     AND r.value_sha256 = s.value_sha256
    GROUP BY s.system_id, s.source_last_updated
)
SELECT p.*, f.effective_collected_at
FROM {feed} AS p
LEFT JOIN first_seen AS f
  ON f.system_id = p.system_id
 AND f.source_last_updated = p.source_last_updated
"""


ASOF_VIEW_SQL = f"""
CREATE OR REPLACE VIEW {ASOF_VIEW} AS
SELECT
    ss.*,
    si.collection_id         AS si_collection_id,
    si.source_last_updated   AS si_source_last_updated,
    si.effective_collected_at AS si_effective_collected_at,
    si.name,
    si.lat,
    si.lon,
    si.capacity,
    si.station_id IS NOT NULL AS si_matched,
    CASE
        WHEN si.station_id IS NULL OR si.capacity IS NULL OR ss.num_docks_available IS NULL THEN NULL
        ELSE CAST(ss.num_bikes_available AS BIGINT) + ss.num_docks_available > si.capacity
    END AS capacity_exceeded
FROM station_status_effective AS ss
ASOF LEFT JOIN station_information_effective AS si
  ON ss.system_id = si.system_id
 AND ss.station_id = si.station_id
 AND ss.effective_collected_at >= si.effective_collected_at
"""


def default_processed_dir() -> Path:
    from src.collectors.config_loader import load_settings
    return load_settings().paths["processed"]


def create_temporal_views(con: duckdb.DuckDBPyConnection, processed_dir: Path | str | None = None,
                          feeds: tuple[str, ...] = FEEDS, include_asof: bool = True) -> None:
    """Görünümleri verilen bağlantıda tanımlar. Parquet dosyalarına yazmaz."""
    processed = Path(processed_dir) if processed_dir is not None else default_processed_dir()
    con.execute("SET TimeZone = 'UTC'")
    for feed in feeds:
        for sql in base_views_sql(processed, feed):
            con.execute(sql)
        con.execute(effective_view_sql(feed))
    if include_asof:
        con.execute(ASOF_VIEW_SQL)


def main() -> int:
    con = duckdb.connect(":memory:")
    create_temporal_views(con)
    for view in ALL_VIEWS:
        count = con.execute(f"SELECT count(*) FROM {view}").fetchone()[0]
        print(f"{view}: {count} satır")
    return 0


if __name__ == "__main__":
    sys.exit(main())
