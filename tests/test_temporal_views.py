"""src/analytics/temporal_views.py ve verify_temporal_views.py testleri.

Sentetik Parquet dosyaları yalnızca pytest tmp_path altına, DuckDB COPY ile yazılır (Spark kullanılmaz).
Dizin düzeni gerçek katmanlarla aynıdır: {processed}/raw_messages/{feed}/collected_date=.../*.parquet ve
{processed}/{feed}/collected_date=.../*.parquet.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest

from src.analytics import verify_temporal_views as verify
from src.analytics.temporal_views import (ALL_VIEWS, ASOF_VIEW, create_temporal_views, default_processed_dir,
                                          effective_view_sql)
from src.collectors.config_loader import PROJECT_ROOT

DAY = "2026-11-26"


def ts(hhmmss: str) -> datetime:
    return datetime.fromisoformat(f"{DAY}T{hhmmss}").replace(tzinfo=timezone.utc)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def raw(cid: str, system_id: str, slu: str, collected: str, content: str, offset: int, valid: bool = True) -> dict:
    return dict(topic="t", partition=0, offset=offset, collection_id=cid, system_id=system_id,
                source_last_updated=ts(slu), collected_at=ts(collected), value_sha256=sha(content),
                sha256_valid=valid)


def si_row(system_id: str, station_id: str, slu: str, cid: str, collected: str, capacity: int | None = 10) -> dict:
    return dict(system_id=system_id, station_id=station_id, name=f"{system_id}-{station_id}", lat=1.0, lon=2.0,
                capacity=capacity, source_last_updated=ts(slu), collection_id=cid, collected_at=ts(collected))


def ss_row(system_id: str, station_id: str, slu: str, cid: str, collected: str, bikes: int = 1,
           docks: int | None = 1) -> dict:
    return dict(system_id=system_id, station_id=station_id, collection_id=cid, num_bikes_available=bikes,
                num_docks_available=docks, source_last_updated=ts(slu), collected_at=ts(collected))


RAW_COLUMNS = ("topic VARCHAR, partition INTEGER, \"offset\" BIGINT, collection_id VARCHAR, system_id VARCHAR, "
               "source_last_updated TIMESTAMPTZ, collected_at TIMESTAMPTZ, value_sha256 VARCHAR, sha256_valid BOOLEAN")
SI_COLUMNS = ("system_id VARCHAR, station_id VARCHAR, name VARCHAR, lat DOUBLE, lon DOUBLE, capacity INTEGER, "
              "source_last_updated TIMESTAMPTZ, collection_id VARCHAR, collected_at TIMESTAMPTZ")
SS_COLUMNS = ("system_id VARCHAR, station_id VARCHAR, collection_id VARCHAR, num_bikes_available INTEGER, "
              "num_docks_available INTEGER, source_last_updated TIMESTAMPTZ, collected_at TIMESTAMPTZ")


def _write(con: duckdb.DuckDBPyConnection, rows: list[dict], columns: str, target: Path) -> None:
    names = [c.strip().split(" ")[0].strip('"') for c in columns.split(",")]
    con.execute(f"CREATE OR REPLACE TEMP TABLE w ({columns})")
    if rows:
        placeholders = ", ".join("?" for _ in names)
        con.executemany(f"INSERT INTO w VALUES ({placeholders})", [[r[n] for n in names] for r in rows])
    target.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY (SELECT *, CAST(timezone('UTC', collected_at) AS DATE) AS collected_date FROM w) "
                f"TO '{target.as_posix()}' (FORMAT parquet, PARTITION_BY (collected_date), OVERWRITE_OR_IGNORE)")


def build(tmp_path: Path, raw_si: list[dict], raw_ss: list[dict], si: list[dict], ss: list[dict]):
    processed = tmp_path / "processed"
    writer = duckdb.connect(":memory:")
    writer.execute("SET TimeZone = 'UTC'")
    _write(writer, raw_si, RAW_COLUMNS, processed / "raw_messages" / "station_information")
    _write(writer, raw_ss, RAW_COLUMNS, processed / "raw_messages" / "station_status")
    _write(writer, si, SI_COLUMNS, processed / "station_information")
    _write(writer, ss, SS_COLUMNS, processed / "station_status")
    writer.close()
    # DuckDB, dosyası olmayan bir glob için görünüm oluşturamaz; yalnızca verisi yazılmış feed'ler kurulur.
    feeds = tuple(feed for feed, data in (("station_information", si), ("station_status", ss)) if data)
    con = duckdb.connect(":memory:")
    create_temporal_views(con, processed, feeds=feeds, include_asof=len(feeds) == 2)
    return con


def rows(con, sql: str) -> list[tuple]:
    return con.execute(sql).fetchall()


# ------------------------------------------------------------------ küçük, tutarlı bir dünya

def simple_world() -> tuple[list, list, list, list]:
    raw_si = [raw("si1", "A", "08:00:00", "08:00:05", "si-A-0800", 0)]
    raw_ss = [raw("ss1", "A", "09:00:00", "09:00:05", "ss-A-0900", 0)]
    si = [si_row("A", "1", "08:00:00", "si1", "08:00:05")]
    ss = [ss_row("A", "1", "09:00:00", "ss1", "09:00:05")]
    return raw_si, raw_ss, si, ss


def test_views_created_and_queryable(tmp_path):
    con = build(tmp_path, *simple_world())
    for view in ALL_VIEWS:
        assert rows(con, f"SELECT count(*) FROM {view}")[0][0] >= 1


def test_si_and_ss_effective_use_identical_logic():
    si = effective_view_sql("station_information").replace("station_information", "FEED")
    ss = effective_view_sql("station_status").replace("station_status", "FEED")
    assert si == ss


# ------------------------------------------------------------------ effective_collected_at

def test_effective_is_earliest_identical_raw_copy_and_physical_collected_at_unchanged(tmp_path):
    # Seçilen çekim si2 (10:05). Aynı içerikli si1 kopyası 10:01'de gelmiş ama işlenmiş katmana geç girmemiş.
    raw_si = [raw("si2", "A", "10:00:00", "10:05:00", "snap", 0), raw("si1", "A", "10:00:00", "10:01:00", "snap", 1)]
    si = [si_row("A", "1", "10:00:00", "si2", "10:05:00"), si_row("A", "2", "10:00:00", "si2", "10:05:00")]
    con = build(tmp_path, raw_si, [], si, [])
    got = rows(con, "SELECT station_id, collected_at, effective_collected_at, collection_id "
                    "FROM station_information_effective ORDER BY station_id")
    assert got == [("1", ts("10:05:00"), ts("10:01:00"), "si2"), ("2", ts("10:05:00"), ts("10:01:00"), "si2")]


def test_effective_ignores_invalid_sha_and_different_content(tmp_path):
    raw_si = [
        raw("si2", "A", "10:00:00", "10:05:00", "snap", 0),
        raw("bad", "A", "10:00:00", "09:00:00", "snap", 1, valid=False),      # SHA geçersiz → sayılmaz
        raw("other", "A", "10:00:00", "09:30:00", "different", 2),           # aynı anahtar, farklı içerik → sayılmaz
    ]
    con = build(tmp_path, raw_si, [], [si_row("A", "1", "10:00:00", "si2", "10:05:00")], [])
    assert rows(con, "SELECT effective_collected_at FROM station_information_effective") == [(ts("10:05:00"),)]


def test_replayed_duplicate_raw_rows_do_not_multiply_processed_rows(tmp_path):
    # Replay: aynı collection_id iki offset'te (sözleşme 12.8).
    raw_ss = [raw("ss1", "A", "10:00:00", "10:00:05", "s", 0), raw("ss1", "A", "10:00:00", "10:00:05", "s", 7)]
    ss = [ss_row("A", "1", "10:00:00", "ss1", "10:00:05"), ss_row("A", "2", "10:00:00", "ss1", "10:00:05")]
    con = build(tmp_path, [], raw_ss, [], ss)
    assert rows(con, "SELECT count(*), count(DISTINCT effective_collected_at) FROM station_status_effective") == [(2, 1)]


def test_effective_is_per_system_and_snapshot(tmp_path):
    # İki sistemde aynı source_last_updated: biri diğerinin ham kopyasından etkilenmez.
    raw_si = [raw("a", "A", "10:00:00", "10:05:00", "x", 0), raw("b", "B", "10:00:00", "10:01:00", "x", 1)]
    si = [si_row("A", "1", "10:00:00", "a", "10:05:00"), si_row("B", "1", "10:00:00", "b", "10:01:00")]
    con = build(tmp_path, raw_si, [], si, [])
    assert rows(con, "SELECT system_id, effective_collected_at FROM station_information_effective ORDER BY 1") == [
        ("A", ts("10:05:00")), ("B", ts("10:01:00"))]


# ------------------------------------------------------------------ ASOF LEFT JOIN

def test_late_earlier_si_copy_changes_match_to_newer_snapshot(tmp_path):
    # SI snap2 fiziksel olarak 10:05'te, ilk gözlem 10:01'de. 10:03'teki SS, effective ile snap2'ye bağlanır
    # (fiziksel collected_at kullanılsaydı snap1 ile eşleşirdi).
    raw_si = [raw("s1", "A", "08:00:00", "08:00:05", "snap1", 0),
              raw("s2", "A", "10:00:00", "10:05:00", "snap2", 1), raw("s2early", "A", "10:00:00", "10:01:00", "snap2", 2)]
    si = [si_row("A", "1", "08:00:00", "s1", "08:00:05", capacity=5),
          si_row("A", "1", "10:00:00", "s2", "10:05:00", capacity=7)]
    raw_ss = [raw("t1", "A", "10:02:00", "10:03:00", "ss", 0)]
    ss = [ss_row("A", "1", "10:02:00", "t1", "10:03:00")]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    assert rows(con, f"SELECT si_matched, si_collection_id, si_source_last_updated, si_effective_collected_at, capacity "
                     f"FROM {ASOF_VIEW}") == [(True, "s2", ts("10:00:00"), ts("10:01:00"), 7)]


def test_late_earlier_ss_copy_moves_ss_back_and_keeps_unmatched_row(tmp_path):
    # SS snapshot'ı fiziksel olarak 10:10'da, ilk gözlem 10:02'de. Tek SI 10:05'te → SS eşleşmez ama silinmez.
    raw_si = [raw("s1", "A", "10:04:00", "10:05:00", "si", 0)]
    si = [si_row("A", "1", "10:04:00", "s1", "10:05:00")]
    raw_ss = [raw("t2", "A", "10:01:00", "10:10:00", "ss", 0), raw("t1", "A", "10:01:00", "10:02:00", "ss", 1)]
    ss = [ss_row("A", "1", "10:01:00", "t2", "10:10:00", bikes=3, docks=4)]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    got = rows(con, f"""SELECT collected_at, effective_collected_at, si_matched, si_collection_id, si_source_last_updated,
                               si_effective_collected_at, name, lat, lon, capacity, capacity_exceeded,
                               num_bikes_available, num_docks_available FROM {ASOF_VIEW}""")
    assert got == [(ts("10:10:00"), ts("10:02:00"), False, None, None, None, None, None, None, None, None, 3, 4)]


def test_equal_time_matches_and_future_si_never_matches(tmp_path):
    raw_si = [raw("s1", "A", "10:00:00", "10:00:00", "si", 0), raw("s2", "A", "11:00:00", "11:00:00", "si2", 1)]
    si = [si_row("A", "1", "10:00:00", "s1", "10:00:00"), si_row("A", "2", "11:00:00", "s2", "11:00:00")]
    raw_ss = [raw("t1", "A", "10:00:00", "10:00:00", "ss", 0)]
    ss = [ss_row("A", "1", "10:00:00", "t1", "10:00:00"), ss_row("A", "2", "10:00:00", "t1", "10:00:00")]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    assert rows(con, f"SELECT station_id, si_matched, si_collection_id FROM {ASOF_VIEW} ORDER BY 1") == [
        ("1", True, "s1"),      # eşit zaman: SI ≤ SS
        ("2", False, None)]     # tek SI görüntüsü gelecekte (11:00) → eşleşmez


def test_match_is_isolated_by_system_id(tmp_path):
    # station_id "1" iki sistemde de var; SI yalnızca A'da.
    raw_si = [raw("s1", "A", "08:00:00", "08:00:00", "si", 0)]
    si = [si_row("A", "1", "08:00:00", "s1", "08:00:00")]
    raw_ss = [raw("ta", "A", "09:00:00", "09:00:00", "ssa", 0), raw("tb", "B", "09:00:00", "09:00:00", "ssb", 1)]
    ss = [ss_row("A", "1", "09:00:00", "ta", "09:00:00"), ss_row("B", "1", "09:00:00", "tb", "09:00:00")]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    assert rows(con, f"SELECT system_id, si_matched, si_collection_id FROM {ASOF_VIEW} ORDER BY 1") == [
        ("A", True, "s1"), ("B", False, None)]


def test_station_missing_from_latest_si_matches_its_older_snapshot(tmp_path):
    # Karar 3: istasyon bazında ASOF. İstasyon 2, en güncel SI'de (s2) yok → s1'deki kaydıyla eşleşir;
    # kullanılan snapshot si_source_last_updated ile görünür.
    raw_si = [raw("s1", "A", "08:00:00", "08:00:00", "si1", 0), raw("s2", "A", "09:00:00", "09:00:00", "si2", 1)]
    si = [si_row("A", "1", "08:00:00", "s1", "08:00:00"), si_row("A", "2", "08:00:00", "s1", "08:00:00"),
          si_row("A", "1", "09:00:00", "s2", "09:00:00")]
    raw_ss = [raw("t1", "A", "10:00:00", "10:00:00", "ss", 0)]
    ss = [ss_row("A", "1", "10:00:00", "t1", "10:00:00"), ss_row("A", "2", "10:00:00", "t1", "10:00:00")]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    assert rows(con, f"SELECT station_id, si_collection_id, si_source_last_updated FROM {ASOF_VIEW} ORDER BY 1") == [
        ("1", "s2", ts("09:00:00")), ("2", "s1", ts("08:00:00"))]


def test_row_count_equals_status_rows_with_many_si_snapshots(tmp_path):
    raw_si = [raw(f"s{h}", "A", f"0{h}:00:00", f"0{h}:00:00", f"si{h}", h) for h in range(1, 6)]
    si = [si_row("A", "1", f"0{h}:00:00", f"s{h}", f"0{h}:00:00") for h in range(1, 6)]
    raw_ss = [raw(f"t{h}", "A", f"0{h}:30:00", f"0{h}:30:00", f"ss{h}", h) for h in range(0, 6)]
    ss = [ss_row("A", "1", f"0{h}:30:00", f"t{h}", f"0{h}:30:00") for h in range(0, 6)]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    assert rows(con, f"SELECT count(*), count(*) FILTER (WHERE si_matched) FROM {ASOF_VIEW}") == [(6, 5)]
    assert rows(con, f"SELECT count(*) FROM {ASOF_VIEW} WHERE si_effective_collected_at > effective_collected_at") == [(0,)]


# ------------------------------------------------------------------ kapasite (sözleşme 6.2 kural 9)

@pytest.mark.parametrize("capacity, bikes, docks, expected", [
    (10, 6, 5, True),        # 11 > 10
    (10, 6, 4, False),       # 10 = 10 → aşım değil
    (10, 2, 3, False),
    (None, 6, 5, None),      # capacity NULL → değerlendirilemez
    (10, 6, None, None),     # num_docks_available NULL → değerlendirilemez
    (0, 0, 0, False),        # capacity = 0 bir değerdir (6.2 kural 4)
    (0, 1, 0, True),
])
def test_capacity_exceeded(tmp_path, capacity, bikes, docks, expected):
    raw_si = [raw("s1", "A", "08:00:00", "08:00:00", "si", 0)]
    si = [si_row("A", "1", "08:00:00", "s1", "08:00:00", capacity=capacity)]
    raw_ss = [raw("t1", "A", "09:00:00", "09:00:00", "ss", 0)]
    ss = [ss_row("A", "1", "09:00:00", "t1", "09:00:00", bikes=bikes, docks=docks)]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    assert rows(con, f"SELECT capacity_exceeded, num_bikes_available, num_docks_available FROM {ASOF_VIEW}") == [
        (expected, bikes, docks)]


def test_capacity_not_evaluated_for_unmatched_rows(tmp_path):
    raw_ss = [raw("t1", "A", "09:00:00", "09:00:00", "ss", 0)]
    con = build(tmp_path, [raw("s1", "A", "10:00:00", "10:00:00", "si", 0)], raw_ss,
                [si_row("A", "1", "10:00:00", "s1", "10:00:00", capacity=1)],
                [ss_row("A", "1", "09:00:00", "t1", "09:00:00", bikes=50, docks=50)])
    assert rows(con, f"SELECT si_matched, capacity_exceeded FROM {ASOF_VIEW}") == [(False, None)]


# ------------------------------------------------------------------ doğrulama betiği ve yan etkiler

def test_verify_checks_pass_on_consistent_synthetic_data(tmp_path):
    raw_si = [raw("s1", "A", "08:00:00", "08:00:05", "snap1", 0),
              raw("s2", "A", "10:00:00", "10:05:00", "snap2", 1), raw("s2e", "A", "10:00:00", "10:01:00", "snap2", 2),
              raw("bad", "A", "10:00:00", "09:00:00", "snap2", 3, valid=False)]
    si = [si_row("A", "1", "08:00:00", "s1", "08:00:05"), si_row("A", "1", "10:00:00", "s2", "10:05:00")]
    raw_ss = [raw("t1", "A", "07:00:00", "07:00:01", "ss1", 0), raw("t2", "A", "10:02:00", "10:03:00", "ss2", 1)]
    ss = [ss_row("A", "1", "07:00:00", "t1", "07:00:01"), ss_row("A", "1", "10:02:00", "t2", "10:03:00", 9, 9)]
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    checks = verify.run(con, list(verify.STAGES))
    assert [c.name for c in checks if not c.ok] == []
    assert len(checks) == 9 + 9 + 11


def test_verify_detects_future_match(tmp_path):
    # ASOF görünümü bozulursa (ör. ters zaman koşulu) doğrulama başarısız olmalı.
    con = build(tmp_path, *simple_world())
    con.execute(f"""CREATE OR REPLACE VIEW {ASOF_VIEW} AS
        SELECT ss.*, si.collection_id AS si_collection_id, si.source_last_updated AS si_source_last_updated,
               ss.effective_collected_at + INTERVAL 1 HOUR AS si_effective_collected_at, si.name, si.lat, si.lon,
               si.capacity, si.station_id IS NOT NULL AS si_matched, NULL::BOOLEAN AS capacity_exceeded
        FROM station_status_effective ss LEFT JOIN station_information_effective si USING (system_id, station_id)""")
    failed = {c.name for c in verify.check_asof(con) if not c.ok}
    assert "asof: gelecekteki SI görüntüsüyle eşleşme yok" in failed


def test_views_do_not_modify_parquet_files(tmp_path):
    con = build(tmp_path, *simple_world())

    def snapshot() -> dict[str, str]:
        return {p.relative_to(tmp_path).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(tmp_path.rglob("*")) if p.is_file()}

    before = snapshot()
    for view in ALL_VIEWS:
        con.execute(f"SELECT * FROM {view}").fetchall()
    verify.run(con, list(verify.STAGES))
    assert snapshot() == before


def test_default_processed_dir_comes_from_settings():
    assert default_processed_dir() == PROJECT_ROOT / "data" / "processed"


# ------------------------------------------------------------------ ölçeklenebilir doğrulama (Gün 10.3)

def two_day_world() -> tuple[list, list, list, list]:
    """İki collected_date bölümü, iki sistem, birden çok SI görüntüsü ve geç gelen erken SI kopyası."""
    raw_si = [raw("s1", "A", "08:00:00", "08:00:05", "a1", 0), raw("s2", "A", "10:00:00", "10:05:00", "a2", 1),
              raw("s2e", "A", "10:00:00", "10:01:00", "a2", 2), raw("b1", "B", "07:00:00", "07:00:00", "b1", 3)]
    si = ([si_row("A", st, "08:00:00", "s1", "08:00:05", capacity=5) for st in "123"]
          + [si_row("A", st, "10:00:00", "s2", "10:05:00", capacity=6) for st in "12"]
          + [si_row("B", "1", "07:00:00", "b1", "07:00:00", capacity=None)])
    raw_ss, ss = [], []
    for n, (day, hhmmss, system_id) in enumerate((d, t, s) for d in ("2026-11-26", "2026-11-27")
                                                  for t in ("07:30:00", "10:02:00") for s in "AB"):
        at = datetime.fromisoformat(f"{day}T{hhmmss}").replace(tzinfo=timezone.utc)
        raw_ss.append(dict(raw(f"t{n}", system_id, hhmmss, hhmmss, f"ss{n}", n), source_last_updated=at, collected_at=at))
        ss += [dict(ss_row(system_id, st, hhmmss, f"t{n}", hhmmss, bikes=n, docks=None if st == "3" else 2),
                    source_last_updated=at, collected_at=at) for st in "123"]
    return raw_si, raw_ss, si, ss


def failed_names(checks) -> list[str]:
    return [c.name for c in checks if not c.ok]


def asof_view_with(select_suffix: str = "", join: str | None = None) -> str:
    """Bozuk bir ASOF görünümü (testler için). join verilmezse görünümün kendi ASOF eşleşmesi kullanılır."""
    join = join or ("ASOF LEFT JOIN station_information_effective si ON ss.system_id = si.system_id "
                    "AND ss.station_id = si.station_id AND ss.effective_collected_at >= si.effective_collected_at")
    return f"""CREATE OR REPLACE VIEW {ASOF_VIEW} AS SELECT * {select_suffix} FROM (
        SELECT ss.*, si.collection_id AS si_collection_id, si.source_last_updated AS si_source_last_updated,
               si.effective_collected_at AS si_effective_collected_at, si.name, si.lat, si.lon, si.capacity,
               si.station_id IS NOT NULL AS si_matched,
               CASE WHEN si.station_id IS NULL OR si.capacity IS NULL OR ss.num_docks_available IS NULL THEN NULL
                    ELSE CAST(ss.num_bikes_available AS BIGINT) + ss.num_docks_available > si.capacity
               END AS capacity_exceeded
        FROM station_status_effective ss {join})"""


def test_verify_multi_partition_world_passes_and_reports_partitions(tmp_path):
    con = build(tmp_path, *two_day_world())
    checks = verify.run(con, list(verify.STAGES), buckets=3)
    assert failed_names(checks) == []
    info = {c.name: c.info for c in checks}
    assert "2 bölüm, kapsanan 24/24" in info["asof: satır sayısı = Station Status satır sayısı"]
    assert "2 bölüm, kapsanan 24/24" in info[
        "station_status: işlenmiş kolonlar değişmeden taşınmış (fiziksel collected_at dahil)"]


@pytest.mark.parametrize("buckets", [1, 2, 7])
def test_bucket_count_does_not_change_results(tmp_path, buckets):
    con = build(tmp_path, *two_day_world())
    assert [(c.name, c.ok, c.info) for c in verify.run(con, list(verify.STAGES), buckets=buckets)] == \
        [(c.name, c.ok, c.info) for c in verify.run(con, list(verify.STAGES), buckets=1)]


def test_verify_detects_changed_value_in_second_partition_and_names_it(tmp_path):
    con = build(tmp_path, *two_day_world())
    con.execute(asof_view_with("REPLACE (CASE WHEN collection_id = 't5' AND station_id = '1' "
                               "THEN num_bikes_available + 1 ELSE num_bikes_available END AS num_bikes_available)"))
    checks = {c.name: c for c in verify.check_asof(con, buckets=2)}
    preserved = checks["asof: SS satırları birebir korunmuş (silinen/çoğalan/değişen yok)"]
    assert not preserved.ok
    assert preserved.info.startswith("eksik 1, fazla 1") and "2026-11-27: eksik 1, fazla 1" in preserved.info
    assert "2026-11-26" not in preserved.info


def test_verify_detects_duplicated_rows_per_partition(tmp_path):
    con = build(tmp_path, *two_day_world())
    con.execute(asof_view_with().replace("FROM station_status_effective ss",
                                         "FROM (SELECT * FROM station_status_effective UNION ALL SELECT * FROM "
                                         "station_status_effective WHERE collection_id = 't1') ss"))
    failed = failed_names(verify.check_asof(con, buckets=2))
    assert "asof: satır sayısı = Station Status satır sayısı" in failed
    assert "asof: SS satırları birebir korunmuş (silinen/çoğalan/değişen yok)" in failed


def test_verify_detects_match_with_older_si_snapshot(tmp_path):
    # Her istasyon her zaman ilk SI görüntüsüyle eşleşir: gelecek ihlali yok ama MAX'tan farklı.
    con = build(tmp_path, *two_day_world())
    con.execute(asof_view_with(join="LEFT JOIN (SELECT * FROM station_information_effective QUALIFY row_number() "
                                    "OVER (PARTITION BY system_id, station_id ORDER BY effective_collected_at) = 1) si "
                                    "ON ss.system_id = si.system_id AND ss.station_id = si.station_id "
                                    "AND ss.effective_collected_at >= si.effective_collected_at"))
    assert failed_names(verify.check_asof(con, buckets=2)) == ["asof: eşleşen SI zamanı bağımsız hesapla aynı (ASOF'suz MAX)"]


def test_verify_detects_duplicate_station_key_across_partitions(tmp_path):
    # Aynı (system_id, station_id, source_last_updated) iki farklı collected_date bölümünde: kovalarda yakalanır.
    raw_si, raw_ss, si, ss = two_day_world()
    ss.append(dict(ss[0], collected_at=datetime(2026, 11, 27, 7, 30, tzinfo=timezone.utc)))
    con = build(tmp_path, raw_si, raw_ss, si, ss)
    failed = failed_names(verify.check_effective(con, "station_status", buckets=4))
    assert ("station_status: (system_id, station_id, source_last_updated) benzersiz; mükerrer ham kopyalar "
            "satır çoğaltmıyor") in failed


def test_stage_error_is_reported_as_failed_check(tmp_path, monkeypatch):
    con = build(tmp_path, *simple_world())

    def out_of_memory(con, buckets):
        raise duckdb.OutOfMemoryException("Out of Memory Error: could not allocate block")

    monkeypatch.setitem(verify.STAGES, "asof", out_of_memory)
    checks = verify.run(con, list(verify.STAGES))
    assert failed_names(checks) == ["asof: aşama tamamlanamadı"]
    assert "OutOfMemoryException" in checks[-1].info


def test_main_fails_when_a_stage_cannot_complete(tmp_path, monkeypatch, capsys):
    build(tmp_path, *simple_world())
    monkeypatch.setitem(verify.STAGES, "asof", lambda con, buckets: (_ for _ in ()).throw(duckdb.OutOfMemoryException("oom")))
    assert verify.main(["--processed-dir", str(tmp_path / "processed"), "--temp-dir", str(tmp_path)]) == 1
    assert "[HATA] asof: aşama tamamlanamadı" in capsys.readouterr().out


def test_configure_resources_sets_limits(tmp_path):
    con = duckdb.connect(":memory:")
    verify.configure_resources(con, "300MB", 2, tmp_path / "spill", "1GB")
    limit, threads, temp, order = con.execute(
        "SELECT current_setting('memory_limit'), current_setting('threads'), current_setting('temp_directory'), "
        "current_setting('preserve_insertion_order')").fetchone()
    assert limit.replace(" ", "") in ("286.1MiB", "300.0MB", "300MB") and threads == 2 and not order
    assert Path(temp) == tmp_path / "spill"


def test_main_uses_private_spill_dir_and_removes_it(tmp_path, capsys):
    build(tmp_path, *two_day_world())
    parent = tmp_path / "spill-parent"
    parent.mkdir()
    code = verify.main(["--processed-dir", str(tmp_path / "processed"), "--temp-dir", str(parent),
                        "--memory-limit", "256MB", "--threads", "2", "--buckets", "3"])
    out = capsys.readouterr().out
    assert code == 0, out
    assert "memory_limit 256MB, threads 2" in out and "SONUÇ: 29/29 kontrol geçti" in out
    assert list(parent.iterdir()) == []          # taşma dizini silindi


def write_volume_world(processed: Path, systems: int = 2, snapshots: int = 400, stations: int = 120) -> int:
    """Doğrudan DuckDB SQL'iyle üretilen büyük sentetik katmanlar; Python'da satır tutulmaz. SS satır sayısını döndürür."""
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    start = "TIMESTAMPTZ '2026-11-26 00:00:00+00'"
    snap = f"""SELECT 'S' || s AS system_id, i, {start} + INTERVAL (i * 600) SECOND AS slu
               FROM range({systems}) a(s), range({snapshots}) b(i)"""
    targets = {
        "raw_messages/station_status": f"""SELECT 't' AS topic, 0 AS partition, i * {systems} + s AS "offset",
                'ss-' || system_id || '-' || i AS collection_id, system_id, slu AS source_last_updated,
                slu + INTERVAL 5 SECOND AS collected_at, sha256(system_id || i) AS value_sha256, true AS sha256_valid
            FROM ({snap}) JOIN range({systems}) c(s) ON system_id = 'S' || s""",
        "station_status": f"""SELECT system_id, 'st' || k AS station_id, 'ss-' || system_id || '-' || i AS collection_id,
                (i + k) % 20 AS num_bikes_available, CASE WHEN k % 9 = 0 THEN NULL ELSE k % 15 END AS num_docks_available,
                slu AS source_last_updated, slu + INTERVAL 5 SECOND AS collected_at
            FROM ({snap}), range({stations}) d(k)""",
        "raw_messages/station_information": f"""SELECT 't' AS topic, 0 AS partition, s * 10 + j AS "offset",
                'si-' || s || '-' || j AS collection_id, 'S' || s AS system_id,
                {start} + INTERVAL (j * 86400 - 3600) SECOND AS source_last_updated,
                {start} + INTERVAL (j * 86400 - 3600) SECOND AS collected_at, sha256('si' || s || j) AS value_sha256,
                true AS sha256_valid FROM range({systems}) a(s), range(2) b(j)""",
        "station_information": f"""SELECT 'S' || s AS system_id, 'st' || k AS station_id, 'n' || k AS name, 1.0 AS lat,
                2.0 AS lon, CASE WHEN k % 11 = 0 THEN NULL ELSE 25 END AS capacity,
                {start} + INTERVAL (j * 86400 - 3600) SECOND AS source_last_updated, 'si-' || s || '-' || j AS collection_id,
                {start} + INTERVAL (j * 86400 - 3600) SECOND AS collected_at
            FROM range({systems}) a(s), range(2) b(j), range({stations} - j * 5) d(k)""",
    }
    for sub, sql in targets.items():
        target = processed / sub
        target.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY (SELECT *, CAST(timezone('UTC', collected_at) AS DATE) AS collected_date FROM ({sql})) "
                    f"TO '{target.as_posix()}' (FORMAT parquet, PARTITION_BY (collected_date), OVERWRITE_OR_IGNORE)")
    con.close()
    return systems * snapshots * stations


class CountingConnection:
    """DuckDB bağlantısı vekili: her fetch çağrısında Python'a gelen satır sayısını kaydeder."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self.con, self.fetched = con, []

    def execute(self, sql, params=None):
        result = self.con.execute(sql, params or [])
        owner = self

        class Result:
            def fetchone(self):
                owner.fetched.append(1)
                return result.fetchone()

            def fetchall(self):
                rows = result.fetchall()
                owner.fetched.append(len(rows))
                return rows

        return Result()


def test_large_volume_under_small_memory_limit_without_row_fetches(tmp_path):
    processed = tmp_path / "processed"
    ss_rows = write_volume_world(processed)
    assert ss_rows == 96_000
    con = duckdb.connect(":memory:")
    verify.configure_resources(con, "128MB", 2, tmp_path / "spill")
    create_temporal_views(con, processed)
    counting = CountingConnection(con)
    checks = verify.run(counting, list(verify.STAGES), buckets=4)
    assert failed_names(checks) == []
    info = {c.name: c.info for c in checks}
    assert f"birleşik {ss_rows}, SS {ss_rows}" in info["asof: satır sayısı = Station Status satır sayısı"]
    # Python'a satır düzeyinde veri gelmez: en büyük fetch DESCRIBE (kolon listesi) veya bölüm/sistem listesidir.
    assert max(counting.fetched) <= 40 < ss_rows
