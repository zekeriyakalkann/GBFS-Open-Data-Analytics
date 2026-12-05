"""Zamansal görünümlerin bağımsız doğrulaması (salt okunur; bellekteki DuckDB, hiçbir proje dosyası yazılmaz).

Proje kökünde, .venv etkin:
    python -m src.analytics.verify_temporal_views                     # bütün aşamalar
    python -m src.analytics.verify_temporal_views --stage station_information
    python -m src.analytics.verify_temporal_views --stage station_status
    python -m src.analytics.verify_temporal_views --stage asof
    python -m src.analytics.verify_temporal_views --memory-limit 3GB --threads 2   # kaynak sınırları

Beklenen değerler görünüm SQL'inden değil, ham ve işlenmiş Parquet görünümleri üzerinde ayrı yazılmış sorgulardan
hesaplanır: effective_collected_at ilişkili alt sorguyla, ASOF eşleşmesi ASOF kullanmadan, istasyonun SI
görüntülerinin geçerlilik aralıklarıyla (o ana kadarki en büyük SI zamanı = MAX(...)).

Ölçeklenebilirlik (Gün 10.3):
- DuckDB'ye bellek sınırı (memory_limit), iş parçacığı sayısı ve proje dışında geçici bir taşma dizini verilir.
  Sınır aşılırsa ara sonuçlar diske taşar; taşma da yetmezse sorgu hata verir ve kontrol başarısız sayılır.
- Satır düzeyindeki karşılaştırmalar Station Status'un collected_date bölümleri üzerinden parça parça yapılır.
  Karşılaştırılan iki taraf da aynı collected_date değerini taşıdığı için parçalı sonuç toplamı tüm veri
  üzerindeki sonuçla aynıdır. Parçaların satır toplamı ayrıca toplam satır sayısıyla karşılaştırılır.
- Anahtar tekilliği, anahtarın hash'ine göre kovalara bölünerek denetlenir (aynı anahtar her zaman aynı kovada).
- Python'a yalnızca toplamlar ve küçük özetler gelir; satır düzeyinde veri fetchall() ile çekilmez.
- Bir aşama hata verirse (ör. bellek) o aşama başarısız bir kontrol olarak raporlanır; sonuç hiçbir zaman eksik
  kontrollerle "geçti" görünmez.

Çıkış kodu: 0 = bütün kontroller geçti, 1 = en az bir kontrol başarısız veya tamamlanamadı.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

import duckdb

from src.analytics.temporal_views import ASOF_VIEW, FEEDS, create_temporal_views

DEFAULT_MEMORY_LIMIT = "4GB"
DEFAULT_THREADS = 4
DEFAULT_MAX_TEMP_DIRECTORY_SIZE = "50GB"
DEFAULT_BUCKETS = 8
SI_COLUMNS_IN_ASOF = ("si_collection_id", "si_source_last_updated", "si_effective_collected_at",
                      "name", "lat", "lon", "capacity", "si_matched", "capacity_exceeded")


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    info: str = ""


def _sql_text(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def configure_resources(con: duckdb.DuckDBPyConnection, memory_limit: str = DEFAULT_MEMORY_LIMIT,
                        threads: int = DEFAULT_THREADS, temp_directory: Path | str | None = None,
                        max_temp_directory_size: str = DEFAULT_MAX_TEMP_DIRECTORY_SIZE) -> None:
    """Bağlantının bellek ve iş parçacığı sınırları. temp_directory verilmezse DuckDB'nin varsayılanı kalır."""
    con.execute(f"SET memory_limit = {_sql_text(memory_limit)}")
    con.execute(f"SET threads = {int(threads)}")
    con.execute("SET preserve_insertion_order = false")
    if temp_directory is not None:
        con.execute(f"SET temp_directory = {_sql_text(Path(temp_directory).as_posix())}")
        con.execute(f"SET max_temp_directory_size = {_sql_text(max_temp_directory_size)}")


def _one(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None):
    return con.execute(sql, params or []).fetchone()


def _columns(con: duckdb.DuckDBPyConnection, view: str) -> list[tuple[str, str]]:
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE {view}").fetchall()]


def _dates(con: duckdb.DuckDBPyConnection, relation: str) -> list:
    """Bir katmandaki collected_date bölümleri (gün sayısı kadar küçük bir liste)."""
    return [r[0] for r in con.execute(f"SELECT DISTINCT collected_date FROM {relation} ORDER BY 1").fetchall()]


def multiset_diff(con: duckdb.DuckDBPyConnection, left_sql: str, right_sql: str,
                  params: list | None = None) -> tuple[int, int]:
    """(yalnız solda, yalnız sağda) satır sayısı; EXCEPT ALL'ın iki yönüyle aynı sonuç (NULL'lar eşit sayılır).

    Satırlar bütün kolonlarıyla gruplanıp iki taraftaki adetleri karşılaştırılır. Gruplama DuckDB'nin bellek
    sınırına uyar ve gerekirse diske taşar; Python'a yalnızca iki sayı gelir."""
    row = _one(con, f"""
        WITH u AS (SELECT *, 1 AS _side FROM ({left_sql}) UNION ALL SELECT *, -1 AS _side FROM ({right_sql})),
             g AS (SELECT * EXCLUDE (_side), sum(_side) AS _n FROM u GROUP BY ALL)
        SELECT coalesce(sum(_n) FILTER (WHERE _n > 0), 0), coalesce(-sum(_n) FILTER (WHERE _n < 0), 0) FROM g""",
               params)
    return int(row[0]), int(row[1])


def _key_duplicates(con: duckdb.DuckDBPyConnection, relation: str, key: str, buckets: int) -> tuple[int, int]:
    """(tekrar eden anahtar sayısı, taranan satır). Anahtarlar hash'lerine göre kovalara bölünür."""
    duplicates = rows = 0
    for bucket in range(buckets):
        dup, n = _one(con, f"""SELECT count(*) FILTER (WHERE c > 1), coalesce(sum(c), 0) FROM (
            SELECT count(*) AS c FROM {relation} WHERE hash({key}) % {int(buckets)} = ? GROUP BY {key})""", [bucket])
        duplicates += dup
        rows += n
    return duplicates, rows


def _chunk_info(per_chunk: dict, fmt) -> str:
    bad = [f"{d}: {fmt(v)}" for d, v in per_chunk.items() if v != (0, 0) and v != 0]
    return "; ".join(bad)


def check_effective(con: duckdb.DuckDBPyConnection, feed: str, buckets: int = DEFAULT_BUCKETS) -> list[Check]:
    view, raw = f"{feed}_effective", f"raw_messages_{feed}"
    checks: list[Check] = []

    source_rows = _one(con, f"SELECT count(*) FROM {feed}")[0]
    view_rows = _one(con, f"SELECT count(*) FROM {view}")[0]
    checks.append(Check(f"{feed}: satır sayısı = işlenmiş katman", view_rows == source_rows and view_rows > 0,
                        f"görünüm {view_rows}, kaynak {source_rows}"))

    source_cols = _columns(con, feed)
    view_cols = _columns(con, view)
    checks.append(Check(f"{feed}: şema = işlenmiş kolonlar + effective_collected_at TIMESTAMPTZ",
                        view_cols == source_cols + [("effective_collected_at", "TIMESTAMP WITH TIME ZONE")],
                        ", ".join(f"{n} {t}" for n, t in view_cols[-3:])))

    nulls = _one(con, f"SELECT count(*) FILTER (WHERE effective_collected_at IS NULL) FROM {view}")[0]
    checks.append(Check(f"{feed}: effective_collected_at NULL yok", nulls == 0, f"NULL {nulls}"))

    later, earlier, same = _one(con, f"""SELECT count(*) FILTER (WHERE effective_collected_at > collected_at),
                                                count(*) FILTER (WHERE effective_collected_at < collected_at),
                                                count(*) FILTER (WHERE effective_collected_at = collected_at)
                                         FROM {view}""")
    checks.append(Check(f"{feed}: effective_collected_at <= collected_at", later == 0,
                        f"büyük {later}, küçük {earlier}, eşit {same}"))

    multi = _one(con, f"""SELECT count(*) FROM (SELECT system_id, source_last_updated FROM {view}
                          GROUP BY ALL HAVING count(DISTINCT effective_collected_at) > 1
                              OR count(DISTINCT collection_id) > 1)""")[0]
    snapshots = _one(con, f"SELECT count(DISTINCT (system_id, source_last_updated)) FROM {view}")[0]
    checks.append(Check(f"{feed}: snapshot başına tek effective_collected_at ve tek collection_id", multi == 0,
                        f"{snapshots} snapshot, aykırı {multi}"))

    dup, scanned = _key_duplicates(con, view, "system_id, station_id, source_last_updated", buckets)
    checks.append(Check(f"{feed}: (system_id, station_id, source_last_updated) benzersiz; mükerrer ham kopyalar "
                        f"satır çoğaltmıyor", dup == 0 and scanned == view_rows,
                        f"tekrar eden {dup}" + ("" if scanned == view_rows else
                                                 f"; kovalarda {scanned} satır, görünümde {view_rows} (eksik tarama)")))

    # Satır düzeyi karşılaştırma collected_date bölümleri üzerinden; iki taraf aynı bölüm değerini taşır.
    per_date: dict = {}
    covered = 0
    for d in _dates(con, feed):
        per_date[d] = multiset_diff(con, f"SELECT * EXCLUDE (effective_collected_at) FROM {view} WHERE collected_date = ?",
                                    f"SELECT * FROM {feed} WHERE collected_date = ?", [d, d])
        covered += _one(con, f"SELECT count(*) FROM {feed} WHERE collected_date = ?", [d])[0]
    extra = sum(v[0] for v in per_date.values())
    missing = sum(v[1] for v in per_date.values())
    checks.append(Check(f"{feed}: işlenmiş kolonlar değişmeden taşınmış (fiziksel collected_at dahil)",
                        extra == 0 and missing == 0 and covered == source_rows,
                        f"farklı satır {extra + missing} (görünümde fazla {extra}, eksik {missing}); "
                        f"{len(per_date)} bölüm, kapsanan {covered}/{source_rows}"
                        + (f"; {_chunk_info(per_date, lambda v: f'fazla {v[0]}, eksik {v[1]}')}" if extra or missing else "")))

    # Bağımsız hesap: snapshot'ın içeriği ilişkili alt sorguyla, MIN ayrı bir alt sorguyla (snapshot düzeyi; küçük).
    mismatch = _one(con, f"""
        WITH expected AS (
            SELECT k.system_id, k.source_last_updated,
                   (SELECT min(r.collected_at) FROM {raw} r
                    WHERE r.sha256_valid AND r.system_id = k.system_id
                      AND r.source_last_updated = k.source_last_updated
                      AND r.value_sha256 IN (SELECT r2.value_sha256 FROM {raw} r2
                                             WHERE r2.sha256_valid AND r2.collection_id = k.collection_id)) AS exp
            FROM (SELECT DISTINCT system_id, source_last_updated, collection_id FROM {feed}) k)
        SELECT count(*) FROM (SELECT DISTINCT system_id, source_last_updated, effective_collected_at FROM {view}) v
        JOIN expected e USING (system_id, source_last_updated)
        WHERE v.effective_collected_at IS DISTINCT FROM e.exp""")[0]
    checks.append(Check(f"{feed}: effective_collected_at bağımsız hesapla aynı", mismatch == 0,
                        f"uyuşmayan snapshot {mismatch}"))

    counted, excluded = _one(con, f"""
        SELECT count(*) FILTER (WHERE r.sha256_valid AND r.value_sha256 = s.sha),
               count(*) FILTER (WHERE NOT (r.sha256_valid AND r.value_sha256 = s.sha))
        FROM {raw} r JOIN (SELECT DISTINCT p.system_id, p.source_last_updated, x.value_sha256 AS sha
                           FROM {feed} p JOIN {raw} x ON x.collection_id = p.collection_id AND x.sha256_valid) s
          ON r.system_id = s.system_id AND r.source_last_updated = s.source_last_updated""")
    raw_total = _one(con, f"SELECT count(*) FROM {raw}")[0]
    checks.append(Check(f"{feed}: hesaba katılan ham kopyalar", counted > 0,
                        f"ham mesaj {raw_total}, sayılan {counted}, dışlanan (SHA geçersiz/farklı içerik) {excluded}"))
    return checks


# Bir Station Status bölümündeki ASOF satırlarının bütün sayımları tek geçişte. Beklenen eşleşme ASOF kullanmadan,
# istasyonun SI görüntülerinin [effective_collected_at, sonraki effective_collected_at) aralıklarıyla bulunur:
# SS zamanını içeren aralığın başı, o ana kadarki en büyük SI zamanıdır (MAX). Aralıklar kesişmediği için
# eşleşme satır çoğaltmaz; satır sayısı ayrıca bölümün SS satır sayısıyla karşılaştırılır.
ASOF_CHUNK_SQL = f"""
WITH si_iv AS (
    SELECT system_id, station_id, effective_collected_at AS eff,
           lead(effective_collected_at) OVER (PARTITION BY system_id, station_id ORDER BY effective_collected_at) AS next_eff
    FROM station_information_effective),
sys_iv AS (
    SELECT system_id, eff, lead(eff) OVER (PARTITION BY system_id ORDER BY eff) AS next_eff
    FROM (SELECT DISTINCT system_id, effective_collected_at AS eff FROM station_information_effective)),
a AS (
    SELECT v.*, EXISTS (
        SELECT 1 FROM station_information_effective s
        WHERE s.system_id = v.system_id AND s.station_id = v.station_id
          AND s.source_last_updated = v.si_source_last_updated AND s.collection_id = v.si_collection_id
          AND s.effective_collected_at = v.si_effective_collected_at AND s.name = v.name
          AND s.lat = v.lat AND s.lon = v.lon AND s.capacity IS NOT DISTINCT FROM v.capacity) AS _si_row_ok
    FROM {ASOF_VIEW} v WHERE v.collected_date = ?)
SELECT a.system_id,
    count(*),
    count(*) FILTER (WHERE a.si_matched),
    count(*) FILTER (WHERE NOT a.si_matched),
    count(*) FILTER (WHERE a.si_matched IS NULL
        OR a.si_matched <> (a.si_collection_id IS NOT NULL)
        OR (NOT a.si_matched AND (a.si_source_last_updated IS NOT NULL OR a.si_effective_collected_at IS NOT NULL
                                  OR a.name IS NOT NULL OR a.lat IS NOT NULL OR a.lon IS NOT NULL
                                  OR a.capacity IS NOT NULL OR a.capacity_exceeded IS NOT NULL))),
    count(*) FILTER (WHERE a.si_matched AND a.si_effective_collected_at > a.effective_collected_at),
    count(*) FILTER (WHERE a.si_matched AND NOT a._si_row_ok),
    count(*) FILTER (WHERE a.si_effective_collected_at IS DISTINCT FROM e.eff OR a.si_matched <> (e.eff IS NOT NULL)),
    count(*) FILTER (WHERE a.si_matched AND a.si_effective_collected_at <> l.eff),
    count(*) FILTER (WHERE a.capacity_exceeded IS DISTINCT FROM (
        CASE WHEN a.si_matched AND a.capacity IS NOT NULL AND a.num_docks_available IS NOT NULL
             THEN (a.num_bikes_available::BIGINT + a.num_docks_available::BIGINT) > a.capacity::BIGINT END)),
    count(*) FILTER (WHERE a.capacity_exceeded),
    count(*) FILTER (WHERE NOT a.capacity_exceeded),
    count(*) FILTER (WHERE a.capacity_exceeded IS NULL AND NOT a.si_matched),
    count(*) FILTER (WHERE a.capacity_exceeded IS NULL AND a.si_matched AND a.capacity IS NULL),
    count(*) FILTER (WHERE a.capacity_exceeded IS NULL AND a.si_matched AND a.capacity IS NOT NULL
                           AND a.num_docks_available IS NULL),
    count(*) FILTER (WHERE a.si_matched AND a.capacity = 0)
FROM a
LEFT JOIN si_iv e ON e.system_id = a.system_id AND e.station_id = a.station_id
    AND e.eff <= a.effective_collected_at AND (e.next_eff IS NULL OR a.effective_collected_at < e.next_eff)
LEFT JOIN sys_iv l ON l.system_id = a.system_id
    AND l.eff <= a.effective_collected_at AND (l.next_eff IS NULL OR a.effective_collected_at < l.next_eff)
GROUP BY a.system_id
"""
ASOF_CHUNK_FIELDS = ("rows", "matched", "unmatched", "bad_flag", "future", "wrong_key", "mismatch", "not_latest",
                     "cap_mismatch", "cap_exceeded", "cap_ok", "cap_null_unmatched", "cap_null_capacity",
                     "cap_null_docks", "capacity_zero")


def check_asof(con: duckdb.DuckDBPyConnection, buckets: int = DEFAULT_BUCKETS) -> list[Check]:
    v, ss, si = ASOF_VIEW, "station_status_effective", "station_information_effective"
    checks: list[Check] = []
    ss_rows = _one(con, "SELECT count(*) FROM station_status")[0]

    # Bölüm bölüm: sayımlar (sistem başına) ve SS satırlarının birebir korunması.
    totals: dict[str, dict[str, int]] = {}
    row_mismatch: dict = {}
    preserved: dict = {}
    covered = 0
    for d in _dates(con, "station_status"):
        chunk_ss = _one(con, "SELECT count(*) FROM station_status WHERE collected_date = ?", [d])[0]
        covered += chunk_ss
        chunk_rows = 0
        for row in con.execute(ASOF_CHUNK_SQL, [d]).fetchall():          # sistem başına bir satır
            agg = totals.setdefault(row[0], dict.fromkeys(ASOF_CHUNK_FIELDS, 0))
            for name, value in zip(ASOF_CHUNK_FIELDS, row[1:]):
                agg[name] += value
            chunk_rows += row[1]
        if chunk_rows != chunk_ss:
            row_mismatch[d] = (chunk_rows, chunk_ss)
        preserved[d] = multiset_diff(
            con, f"SELECT * FROM {ss} WHERE collected_date = ?",
            f"SELECT * EXCLUDE ({', '.join(SI_COLUMNS_IN_ASOF)}) FROM {v} WHERE collected_date = ?", [d, d])

    def total(name: str) -> int:
        return sum(agg[name] for agg in totals.values())

    rows = total("rows")
    coverage = covered == ss_rows
    checks.append(Check("asof: satır sayısı = Station Status satır sayısı",
                        rows == ss_rows and rows > 0 and not row_mismatch and coverage,
                        f"birleşik {rows}, SS {ss_rows}; {len(preserved)} bölüm, kapsanan {covered}/{ss_rows}"
                        + "".join(f"; {d}: birleşik {a}, SS {b}" for d, (a, b) in row_mismatch.items())))

    missing = sum(x[0] for x in preserved.values())
    extra = sum(x[1] for x in preserved.values())
    checks.append(Check("asof: SS satırları birebir korunmuş (silinen/çoğalan/değişen yok)",
                        (missing, extra) == (0, 0) and coverage,
                        f"eksik {missing}, fazla {extra}"
                        + (f"; {_chunk_info(preserved, lambda x: f'eksik {x[0]}, fazla {x[1]}')}" if missing or extra else "")))

    by_system = sorted(totals.items())
    unmatched = total("unmatched")
    checks.append(Check("asof: eşleşen / eşleşmeyen dağılımı", True,
                        "; ".join(f"{s}: eşleşen {a['matched']}, eşleşmeyen {a['unmatched']}" for s, a in by_system)
                        + f"; toplam eşleşmeyen {unmatched}"))

    bad_flag = total("bad_flag")
    checks.append(Check("asof: si_matched tutarlı; eşleşmeyende SI kolonları NULL", bad_flag == 0 and coverage,
                        f"tutarsız {bad_flag}"))

    future = total("future")
    checks.append(Check("asof: gelecekteki SI görüntüsüyle eşleşme yok", future == 0 and coverage, f"ihlal {future}"))

    wrong_key = total("wrong_key")
    checks.append(Check("asof: eşleşen SI satırı aynı system_id + station_id'ye ait ve değerleri birebir",
                        wrong_key == 0 and coverage, f"uyuşmayan {wrong_key}"))

    ambiguous = _one(con, f"""SELECT count(*) FROM (SELECT 1 FROM {si}
                              GROUP BY system_id, station_id, effective_collected_at HAVING count(*) > 1)""")[0]
    checks.append(Check("asof: SI'de (system_id, station_id, effective_collected_at) benzersiz (eşleşme belirsiz değil)",
                        ambiguous == 0, f"tekrar eden {ambiguous}"))

    mismatch = total("mismatch")
    checks.append(Check("asof: eşleşen SI zamanı bağımsız hesapla aynı (ASOF'suz MAX)", mismatch == 0 and coverage,
                        f"uyuşmayan {mismatch}"))

    not_latest = [(s, a["not_latest"]) for s, a in by_system if a["not_latest"]]
    checks.append(Check("asof: eşleşme o ana kadarki en güncel SI snapshot'ından değil (bilgi; karar 3)", True,
                        "; ".join(f"{s}: {n}" for s, n in not_latest) or "0 satır"))

    cap_mismatch = total("cap_mismatch")
    checks.append(Check("asof: capacity_exceeded bağımsız hesapla aynı", cap_mismatch == 0 and coverage,
                        f"uyuşmayan {cap_mismatch}"))

    checks.append(Check("asof: kapasite dağılımı (aşım / uygun / NULL: eşleşmesiz, capacity NULL, docks NULL / capacity=0)",
                        True, "; ".join(f"{s}: {a['cap_exceeded']} / {a['cap_ok']} / {a['cap_null_unmatched']}, "
                                        f"{a['cap_null_capacity']}, {a['cap_null_docks']} / {a['capacity_zero']}"
                                        for s, a in by_system)))
    return checks


STAGES = {
    "station_information": lambda con, buckets: check_effective(con, "station_information", buckets),
    "station_status": lambda con, buckets: check_effective(con, "station_status", buckets),
    "asof": lambda con, buckets: check_asof(con, buckets),
}


def run(con: duckdb.DuckDBPyConnection, stages: list[str], buckets: int = DEFAULT_BUCKETS) -> list[Check]:
    """Aşamaları sırayla çalıştırır. Hata veren aşama (ör. bellek yetmedi) başarısız bir kontrol olarak eklenir."""
    checks: list[Check] = []
    for stage in stages:
        try:
            checks.extend(STAGES[stage](con, buckets))
        except (duckdb.Error, MemoryError) as exc:
            checks.append(Check(f"{stage}: aşama tamamlanamadı", False,
                                f"{type(exc).__name__}: {str(exc).splitlines()[0][:300] if str(exc) else ''}"))
    return checks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.analytics.verify_temporal_views")
    parser.add_argument("--stage", choices=[*STAGES, "all"], default="all")
    parser.add_argument("--processed-dir", type=Path, default=None)
    parser.add_argument("--memory-limit", default=DEFAULT_MEMORY_LIMIT, help="DuckDB memory_limit (ör. 4GB)")
    parser.add_argument("--threads", type=int, default=DEFAULT_THREADS)
    parser.add_argument("--buckets", type=int, default=DEFAULT_BUCKETS, help="anahtar tekilliği için kova sayısı")
    parser.add_argument("--temp-dir", type=Path, default=None,
                        help="taşma dizininin oluşturulacağı üst dizin (varsayılan: sistemin geçici dizini)")
    parser.add_argument("--max-temp-size", default=DEFAULT_MAX_TEMP_DIRECTORY_SIZE)
    args = parser.parse_args(argv)
    if args.buckets < 1 or args.threads < 1:
        parser.error("--buckets ve --threads en az 1 olmalı")
    stages = list(STAGES) if args.stage == "all" else [args.stage]
    feeds = tuple(f for f in FEEDS if f in stages) if "asof" not in stages else FEEDS

    spill_dir = Path(tempfile.mkdtemp(prefix="gbfs-verify-duckdb-", dir=args.temp_dir))
    try:
        con = duckdb.connect(":memory:")
        configure_resources(con, args.memory_limit, args.threads, spill_dir, args.max_temp_size)
        print(f"DuckDB: memory_limit {args.memory_limit}, threads {args.threads}, taşma dizini {spill_dir} "
              f"(en fazla {args.max_temp_size}), kova {args.buckets}", flush=True)
        create_temporal_views(con, args.processed_dir, feeds=feeds, include_asof="asof" in stages)
        checks = run(con, stages, args.buckets)
        con.close()
    finally:
        shutil.rmtree(spill_dir, ignore_errors=True)
    for c in checks:
        print(f"[{'OK  ' if c.ok else 'HATA'}] {c.name}" + (f" — {c.info}" if c.info else ""), flush=True)
    passed = sum(c.ok for c in checks)
    print(f"SONUÇ: {passed}/{len(checks)} kontrol geçti")
    return 0 if checks and passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
