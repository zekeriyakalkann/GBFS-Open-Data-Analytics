"""Zamansal görünümlerin bağımsız doğrulaması (salt okunur; bellekteki DuckDB, hiçbir dosya yazılmaz).

Proje kökünde, .venv etkin:
    python -m src.analytics.verify_temporal_views                     # bütün aşamalar
    python -m src.analytics.verify_temporal_views --stage station_information
    python -m src.analytics.verify_temporal_views --stage station_status
    python -m src.analytics.verify_temporal_views --stage asof

Beklenen değerler görünüm SQL'inden değil, ham ve işlenmiş Parquet görünümleri üzerinde ayrı yazılmış sorgulardan
hesaplanır: effective_collected_at ilişkili alt sorguyla, ASOF eşleşmesi ASOF kullanmadan MAX(...) ile.
Çıkış kodu: 0 = bütün kontroller geçti, 1 = en az bir kontrol başarısız.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb

from src.analytics.temporal_views import ASOF_VIEW, FEEDS, create_temporal_views


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    info: str = ""


def _one(con: duckdb.DuckDBPyConnection, sql: str):
    return con.execute(sql).fetchone()


def _columns(con: duckdb.DuckDBPyConnection, view: str) -> list[tuple[str, str]]:
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE {view}").fetchall()]


def check_effective(con: duckdb.DuckDBPyConnection, feed: str) -> list[Check]:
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

    later = _one(con, f"SELECT count(*) FROM {view} WHERE effective_collected_at > collected_at")[0]
    earlier, same = _one(con, f"""SELECT count(*) FILTER (WHERE effective_collected_at < collected_at),
                                         count(*) FILTER (WHERE effective_collected_at = collected_at) FROM {view}""")
    checks.append(Check(f"{feed}: effective_collected_at <= collected_at", later == 0,
                        f"büyük {later}, küçük {earlier}, eşit {same}"))

    multi = _one(con, f"""SELECT count(*) FROM (SELECT system_id, source_last_updated FROM {view}
                          GROUP BY ALL HAVING count(DISTINCT effective_collected_at) > 1
                              OR count(DISTINCT collection_id) > 1)""")[0]
    snapshots = _one(con, f"SELECT count(DISTINCT (system_id, source_last_updated)) FROM {view}")[0]
    checks.append(Check(f"{feed}: snapshot başına tek effective_collected_at ve tek collection_id", multi == 0,
                        f"{snapshots} snapshot, aykırı {multi}"))

    dup = _one(con, f"""SELECT count(*) FROM (SELECT 1 FROM {view}
                        GROUP BY system_id, station_id, source_last_updated HAVING count(*) > 1)""")[0]
    checks.append(Check(f"{feed}: (system_id, station_id, source_last_updated) benzersiz; mükerrer ham kopyalar "
                        f"satır çoğaltmıyor", dup == 0, f"tekrar eden {dup}"))

    unchanged = _one(con, f"""SELECT count(*) FROM (
        SELECT * EXCLUDE (effective_collected_at) FROM {view} EXCEPT ALL SELECT * FROM {feed})""")[0]
    checks.append(Check(f"{feed}: işlenmiş kolonlar değişmeden taşınmış (fiziksel collected_at dahil)",
                        unchanged == 0, f"farklı satır {unchanged}"))

    # Bağımsız hesap: snapshot'ın içeriği ilişkili alt sorguyla, MIN ayrı bir alt sorguyla.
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


def check_asof(con: duckdb.DuckDBPyConnection) -> list[Check]:
    v, ss, si = ASOF_VIEW, "station_status_effective", "station_information_effective"
    checks: list[Check] = []

    rows, ss_rows = _one(con, f"SELECT (SELECT count(*) FROM {v}), (SELECT count(*) FROM station_status)")
    checks.append(Check("asof: satır sayısı = Station Status satır sayısı", rows == ss_rows and rows > 0,
                        f"birleşik {rows}, SS {ss_rows}"))

    diff = _one(con, f"""SELECT
        (SELECT count(*) FROM (SELECT * FROM {ss} EXCEPT ALL
                               SELECT * EXCLUDE (si_collection_id, si_source_last_updated, si_effective_collected_at,
                                                 name, lat, lon, capacity, si_matched, capacity_exceeded) FROM {v})),
        (SELECT count(*) FROM (SELECT * EXCLUDE (si_collection_id, si_source_last_updated, si_effective_collected_at,
                                                 name, lat, lon, capacity, si_matched, capacity_exceeded) FROM {v}
                               EXCEPT ALL SELECT * FROM {ss}))""")
    checks.append(Check("asof: SS satırları birebir korunmuş (silinen/çoğalan/değişen yok)", diff == (0, 0),
                        f"eksik {diff[0]}, fazla {diff[1]}"))

    by_system = con.execute(f"""SELECT system_id, count(*) FILTER (WHERE si_matched),
                                       count(*) FILTER (WHERE NOT si_matched) FROM {v} GROUP BY 1 ORDER BY 1""").fetchall()
    unmatched = sum(r[2] for r in by_system)
    checks.append(Check("asof: eşleşen / eşleşmeyen dağılımı", True,
                        "; ".join(f"{s}: eşleşen {m}, eşleşmeyen {u}" for s, m, u in by_system)
                        + f"; toplam eşleşmeyen {unmatched}"))

    bad_flag = _one(con, f"""SELECT count(*) FROM {v} WHERE si_matched IS NULL
        OR si_matched <> (si_collection_id IS NOT NULL)
        OR (NOT si_matched AND (si_source_last_updated IS NOT NULL OR si_effective_collected_at IS NOT NULL
                                OR name IS NOT NULL OR lat IS NOT NULL OR lon IS NOT NULL OR capacity IS NOT NULL
                                OR capacity_exceeded IS NOT NULL))""")[0]
    checks.append(Check("asof: si_matched tutarlı; eşleşmeyende SI kolonları NULL", bad_flag == 0,
                        f"tutarsız {bad_flag}"))

    future = _one(con, f"SELECT count(*) FROM {v} WHERE si_matched AND si_effective_collected_at > effective_collected_at")[0]
    checks.append(Check("asof: gelecekteki SI görüntüsüyle eşleşme yok", future == 0, f"ihlal {future}"))

    wrong_key = _one(con, f"""SELECT count(*) FROM {v} a WHERE a.si_matched AND NOT EXISTS (
        SELECT 1 FROM {si} s WHERE s.system_id = a.system_id AND s.station_id = a.station_id
          AND s.source_last_updated = a.si_source_last_updated AND s.collection_id = a.si_collection_id
          AND s.effective_collected_at = a.si_effective_collected_at AND s.name = a.name
          AND s.lat = a.lat AND s.lon = a.lon AND s.capacity IS NOT DISTINCT FROM a.capacity)""")[0]
    checks.append(Check("asof: eşleşen SI satırı aynı system_id + station_id'ye ait ve değerleri birebir",
                        wrong_key == 0, f"uyuşmayan {wrong_key}"))

    ambiguous = _one(con, f"""SELECT count(*) FROM (SELECT 1 FROM {si}
                              GROUP BY system_id, station_id, effective_collected_at HAVING count(*) > 1)""")[0]
    checks.append(Check("asof: SI'de (system_id, station_id, effective_collected_at) benzersiz (eşleşme belirsiz değil)",
                        ambiguous == 0, f"tekrar eden {ambiguous}"))

    # Bağımsız hesap: ASOF kullanmadan, aynı istasyonun SS zamanına kadarki en büyük SI zamanı.
    mismatch = _one(con, f"""
        WITH expected AS (
            SELECT s.system_id, s.station_id, s.source_last_updated,
                   (SELECT max(i.effective_collected_at) FROM {si} i
                    WHERE i.system_id = s.system_id AND i.station_id = s.station_id
                      AND i.effective_collected_at <= s.effective_collected_at) AS exp
            FROM {ss} s)
        SELECT count(*) FROM {v} a JOIN expected e USING (system_id, station_id, source_last_updated)
        WHERE a.si_effective_collected_at IS DISTINCT FROM e.exp
           OR a.si_matched <> (e.exp IS NOT NULL)""")[0]
    checks.append(Check("asof: eşleşen SI zamanı bağımsız hesapla aynı (ASOF'suz MAX)", mismatch == 0,
                        f"uyuşmayan {mismatch}"))

    not_latest = con.execute(f"""
        SELECT a.system_id, count(*) FROM {v} a
        WHERE a.si_matched AND a.si_effective_collected_at <> (
            SELECT max(i.effective_collected_at) FROM {si} i
            WHERE i.system_id = a.system_id AND i.effective_collected_at <= a.effective_collected_at)
        GROUP BY 1 ORDER BY 1""").fetchall()
    checks.append(Check("asof: eşleşme o ana kadarki en güncel SI snapshot'ından değil (bilgi; karar 3)", True,
                        "; ".join(f"{s}: {n}" for s, n in not_latest) or "0 satır"))

    cap_mismatch = _one(con, f"""SELECT count(*) FROM {v} WHERE capacity_exceeded IS DISTINCT FROM (
        CASE WHEN si_matched AND capacity IS NOT NULL AND num_docks_available IS NOT NULL
             THEN (num_bikes_available::BIGINT + num_docks_available::BIGINT) > capacity::BIGINT END)""")[0]
    checks.append(Check("asof: capacity_exceeded bağımsız hesapla aynı", cap_mismatch == 0, f"uyuşmayan {cap_mismatch}"))

    cap = con.execute(f"""SELECT system_id,
            count(*) FILTER (WHERE capacity_exceeded), count(*) FILTER (WHERE NOT capacity_exceeded),
            count(*) FILTER (WHERE capacity_exceeded IS NULL AND NOT si_matched),
            count(*) FILTER (WHERE capacity_exceeded IS NULL AND si_matched AND capacity IS NULL),
            count(*) FILTER (WHERE capacity_exceeded IS NULL AND si_matched AND capacity IS NOT NULL
                                   AND num_docks_available IS NULL),
            count(*) FILTER (WHERE si_matched AND capacity = 0)
        FROM {v} GROUP BY 1 ORDER BY 1""").fetchall()
    checks.append(Check("asof: kapasite dağılımı (aşım / uygun / NULL: eşleşmesiz, capacity NULL, docks NULL / capacity=0)",
                        True, "; ".join(f"{r[0]}: {r[1]} / {r[2]} / {r[3]}, {r[4]}, {r[5]} / {r[6]}" for r in cap)))
    return checks


STAGES = {
    "station_information": lambda con: check_effective(con, "station_information"),
    "station_status": lambda con: check_effective(con, "station_status"),
    "asof": check_asof,
}


def run(con: duckdb.DuckDBPyConnection, stages: list[str]) -> list[Check]:
    checks: list[Check] = []
    for stage in stages:
        checks.extend(STAGES[stage](con))
    return checks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.analytics.verify_temporal_views")
    parser.add_argument("--stage", choices=[*STAGES, "all"], default="all")
    parser.add_argument("--processed-dir", type=Path, default=None)
    args = parser.parse_args(argv)
    stages = list(STAGES) if args.stage == "all" else [args.stage]
    feeds = tuple(f for f in FEEDS if f in stages) if "asof" not in stages else FEEDS

    con = duckdb.connect(":memory:")
    create_temporal_views(con, args.processed_dir, feeds=feeds, include_asof="asof" in stages)
    checks = run(con, stages)
    for c in checks:
        print(f"[{'OK  ' if c.ok else 'HATA'}] {c.name}" + (f" — {c.info}" if c.info else ""), flush=True)
    passed = sum(c.ok for c in checks)
    print(f"SONUÇ: {passed}/{len(checks)} kontrol geçti")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
