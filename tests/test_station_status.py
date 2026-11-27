"""Station Status işlenmiş katmanı birim testleri.

Spark testleri yerel SparkSession ile çalışır; Spark ile dosya yazmaz (Windows'ta winutils yok), Kafka'ya bağlanmaz.
foreachBatch akışının tamamı Spark container'ında docker/spark/e2e_station_status.py ile test edilir.
Paylaşılan bileşenler (dedup planı, dosya taşıma, korumalar) tests/test_station_information.py'de test edilir.
"""

from __future__ import annotations

import hashlib
import itertools
import json
from collections import Counter
from datetime import date, datetime, timedelta, timezone

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.collectors.config_loader import load_settings  # noqa: E402
from src.processors import station_information as si  # noqa: E402
from src.processors import station_status as ss  # noqa: E402

COLLECTED = datetime(2026, 11, 26, 19, 44, 16, 317685, tzinfo=timezone.utc)
LAST_UPDATED = 1795722165                        # 2026-11-26T19:42:45Z


def utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(tzinfo=None)


@pytest.fixture(scope="module")
def spark():
    try:
        builder = SparkSession.builder.master("local[1]").appName("test-station-status") \
            .config("spark.ui.enabled", "false")
        for key, value in si.SPARK_CONF.items():
            builder = builder.config(key, value)
        session = builder.getOrCreate()
    except Exception as exc:  # Java yoksa testler atlanır
        pytest.skip(f"SparkSession başlatılamadı: {exc}")
    yield session
    session.stop()


STATION_JSON = ('{"station_id":"s1","num_bikes_available":3,"num_docks_available":7,"is_installed":true,'
                '"is_renting":1,"is_returning":false,"last_reported":%d}' % (LAST_UPDATED - 60))


def station_json(**over) -> str:
    """STATION_JSON'daki alanları ham JSON metniyle değiştirir; değer ... ise alan çıkarılır."""
    fields = json.loads(STATION_JSON)
    parts = []
    for key, value in fields.items():
        text = over.pop(key, json.dumps(value))
        if text is not ...:
            parts.append(f'"{key}":{text}')
    parts += [f'"{k}":{v}' for k, v in over.items()]
    return "{" + ",".join(parts) + "}"


def raw_body(stations_json: str, last_updated: int = LAST_UPDATED) -> bytes:
    return ('{"last_updated":%d,"ttl":60,"version":"2.3","data":{"stations":%s}}'
            % (last_updated, stations_json)).encode("utf-8")


def raw_row(value, *, offset=0, system_id="citi_bike", collection_id=None, collected_at=COLLECTED,
            sha256_valid=True):
    sha = None if value is None else hashlib.sha256(value).hexdigest()
    values = dict(
        topic="gbfs.station_status.raw", partition=0, offset=offset, kafka_timestamp=collected_at, key=system_id,
        value=value, headers=[], collection_id=collection_id or f"cid-{offset}", system_id=system_id,
        feed_name="station_status", feed_url="https://example.test/ss.json", gbfs_version="2.3", language="en",
        raw_file="x/station_status/f.json", content_sha256=sha, collected_at=collected_at, source_last_updated=None,
        http_status=200, ttl=60, record_count=None, value_sha256=sha, sha256_valid=sha256_valid, collected_date=None)
    return tuple(values[f.name] for f in si.RAW_SCHEMA.fields)


def raw_df(spark, rows):
    return spark.createDataFrame(rows, si.RAW_SCHEMA)


TS_COLUMNS = ("last_reported", "source_last_updated", "collected_at")
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"


def iso(dt: datetime) -> str:
    return dt.isoformat(timespec="microseconds") + "Z"


def frame_rows(spark, stations_json: str, **kwargs):
    """Zaman damgaları Spark içinde UTC metnine çevrilir: PySpark collect() yerel saat dilimini (Windows'ta UTC+3)
    kullanır ve 1970 öncesi / 9999 sonu değerleri Windows'ta Python datetime'a çeviremez (test ortamı sınırı)."""
    df = ss.build_station_frame(raw_df(spark, [raw_row(raw_body(stations_json), **kwargs)]))
    df = df.select(*[F.date_format(c, TS_FORMAT).alias(c) if c in TS_COLUMNS else c for c in df.columns],
                   F.unix_seconds("last_reported").alias("last_reported_epoch"))
    return df.orderBy("station_index").collect()


def one(spark, **over):
    """Tek istasyonlu snapshot; dönüş: (geçerli komşu satır, test edilen satır)."""
    rows = frame_rows(spark, f"[{STATION_JSON},{station_json(**over)}]")
    assert len(rows) == 2 and rows[0]["reject_reason"] is None    # komşu kayıt etkilenmez
    return rows[1]


# --------------------------------------------------------------------------------------------------
# Şema, sabitler, paylaşılan bileşenler
# --------------------------------------------------------------------------------------------------

def test_constants_match_settings_and_paths():
    settings = load_settings()
    assert ss.MIN_VALID_EPOCH == settings.quality["min_valid_epoch"] == 946684800
    assert ss.FUTURE_TOLERANCE_SEC == settings.quality["future_tolerance_sec"] == 300
    assert ss.STALE_AFTER_SEC == settings.quality["stale_after_sec"] == 86400
    from src.processors import raw_messages as rm
    assert ss.INPUT_SUBDIR == next(f.output_subdir for f in rm.FEEDS if f.feed_name == "station_status")
    paths = ss.Paths("/opt/gbfs")
    assert (paths.input_dir, paths.output_dir, paths.checkpoint_dir, paths.staging_dir(3)) == (
        "/opt/gbfs/data/processed/raw_messages/station_status", "/opt/gbfs/data/processed/station_status",
        "/opt/gbfs/checkpoint/station_status", "/opt/gbfs/data/processed/_staging/station_status/batch-000003")
    assert paths.processed_root == "/opt/gbfs/data/processed"
    si_paths = si.Paths("/opt/gbfs")                          # SI dizinleri değişmedi
    assert si_paths.output_dir == "/opt/gbfs/data/processed/station_information"
    assert set(ss.STATION_REJECT_REASONS).isdisjoint(si.MESSAGE_REJECT_REASONS)


def test_processed_schema_column_order_and_types(spark):
    out = ss.processed_rows(ss.build_station_frame(raw_df(spark, [raw_row(raw_body(f"[{STATION_JSON}]"))])))
    assert out.columns == list(ss.PROCESSED_COLUMNS) == [
        "system_id", "station_id", "collection_id", "num_bikes_available", "num_docks_available", "is_installed",
        "is_renting", "is_returning", "last_reported_raw", "last_reported", "last_reported_age_sec",
        "last_reported_quality", "source_last_updated", "collected_at", "collected_date"]
    assert [(f.name, f.dataType) for f in out.schema.fields] == [(f.name, f.dataType) for f in ss.PROCESSED_SCHEMA]
    types = {f.name: f.dataType for f in out.schema.fields}
    assert types["num_bikes_available"] == T.IntegerType() and types["is_installed"] == T.BooleanType()
    assert types["last_reported_raw"] == T.LongType() and types["last_reported_age_sec"] == T.LongType()
    assert types["last_reported"] == T.TimestampType() and types["collected_date"] == T.DateType()
    assert "num_docks_available" not in ss.REQUIRED_COLUMNS and len(ss.REQUIRED_COLUMNS) == 14


def test_valid_station_values(spark):
    (r,) = frame_rows(spark, f"[{STATION_JSON}]", collection_id="cid-x")
    assert r["reject_reason"] is None
    assert (r["system_id"], r["station_id"], r["collection_id"]) == ("citi_bike", "s1", "cid-x")
    assert (r["num_bikes_available"], r["num_docks_available"]) == (3, 7)
    assert (r["is_installed"], r["is_renting"], r["is_returning"]) == (True, True, False)
    assert r["last_reported_raw"] == LAST_UPDATED - 60
    assert r["last_reported"] == "2026-11-26T19:41:45.000000Z"
    assert r["last_reported_age_sec"] == 60 and r["last_reported_quality"] == "OK"
    assert r["source_last_updated"] == "2026-11-26T19:42:45.000000Z"
    assert r["collected_at"] == "2026-11-26T19:44:16.317685Z"


def test_extra_fields_are_ignored(spark):
    r = one(spark, vehicle_types_available='[{"vehicle_type_id":"1","count":2}]', num_ebikes_available="1",
            _bluetooth_id='"x"', status='"IN_SERVICE"')
    assert r["reject_reason"] is None and set(r.asDict()) == {
        *ss.PROCESSED_COLUMNS, "station_index", "reject_reason", "last_reported_epoch"}


# --------------------------------------------------------------------------------------------------
# B. Boolean doğrulaması (üç alan da aynı kuralla)
# --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("field_name", ss.BOOLEAN_FIELDS)
@pytest.mark.parametrize("text, expected", [
    ("true", True),
    ("false", False),
    ("1", True),
    ("0", False),
    ("2", "invalid_value"),
    ("-1", "invalid_value"),
    ('"true"', "invalid_type"),
    ('"false"', "invalid_type"),
    ('"1"', "invalid_type"),
    ('"0"', "invalid_type"),
    ("1.0", "invalid_type"),
    ("0.5", "invalid_type"),
    ("1e0", "invalid_type"),
    ("[true]", "invalid_type"),
    ("null", "missing"),
    (..., "missing"),
])
def test_boolean_rules(spark, field_name, text, expected):
    r = one(spark, **{field_name: text})
    if isinstance(expected, bool):
        assert r["reject_reason"] is None and r[field_name] is expected
    else:
        assert r["reject_reason"] == f"{expected}_{field_name}"
        assert all(r[c] is None for c in (*ss.BOOLEAN_FIELDS, "num_bikes_available", "last_reported_raw"))
        assert r["reject_reason"] in ss.STATION_REJECT_REASONS


# --------------------------------------------------------------------------------------------------
# C. Sayaç doğrulaması
# --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("text, bikes_expected, docks_expected", [
    ("12", 12, 12),
    ("0", 0, 0),
    ("2147483647", 2147483647, 2147483647),
    ("-1", "negative", "negative"),
    ("2147483648", "invalid_type", "invalid_type"),
    ("3.0", "invalid_type", "invalid_type"),
    ("3.5", "invalid_type", "invalid_type"),
    ("3e0", "invalid_type", "invalid_type"),
    ('"3"', "invalid_type", "invalid_type"),
    ("true", "invalid_type", "invalid_type"),
    ("false", "invalid_type", "invalid_type"),
    ("[3]", "invalid_type", "invalid_type"),
    ("null", "missing", None),              # num_docks_available opsiyonel: NULL yazılır
    (..., "missing", None),
])
@pytest.mark.parametrize("field_name", ss.COUNTER_FIELDS)
def test_counter_rules(spark, field_name, text, bikes_expected, docks_expected):
    expected = bikes_expected if field_name == "num_bikes_available" else docks_expected
    r = one(spark, **{field_name: text})
    if expected is None or isinstance(expected, int):
        assert r["reject_reason"] is None and r[field_name] == expected
    else:
        assert r["reject_reason"] == f"{expected}_{field_name}"
        assert r["num_bikes_available"] is None and r["num_docks_available"] is None


def test_one_invalid_counter_rejects_the_whole_station(spark):
    r = one(spark, num_bikes_available="4", num_docks_available="-2")
    assert r["reject_reason"] == "negative_num_docks_available" and r["station_id"] is None


# --------------------------------------------------------------------------------------------------
# D. last_reported: dönüşüm, birim, yaş, kalite
# --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, quality, age", [
    (LAST_UPDATED - 60, "OK", 60),
    (LAST_UPDATED, "OK", 0),                                             # docomo: last_reported = last_updated
    (LAST_UPDATED - 86400, "OK", 86400),                                 # eşik dahil: > değil
    (LAST_UPDATED - 86401, "STALE", 86401),
    (LAST_UPDATED - 46003792, "STALE", 46003792),                        # Bicing'de gözlenen yaş
    (946684800, "STALE", LAST_UPDATED - 946684800),                      # min_valid_epoch: anormal değil
    (946684799, "ANOMALOUS", LAST_UPDATED - 946684799),
    (86400, "ANOMALOUS", LAST_UPDATED - 86400),                          # Citi Bike'ta gözlenen en küçük değer
    (0, "ANOMALOUS", LAST_UPDATED),
    (-1, "ANOMALOUS", LAST_UPDATED + 1),                                 # negatif: korunur, ANOMALOUS
    (-62135596800, "ANOMALOUS", LAST_UPDATED + 62135596800),             # 0001-01-01: aralığın alt sınırı
    (LAST_UPDATED + 300, "OK", -300),                                    # gelecek toleransı dahil
    (LAST_UPDATED + 301, "ANOMALOUS", -301),                             # gelecek
    (LAST_UPDATED + 365 * 86400, "ANOMALOUS", -365 * 86400),
    (253402300799, "ANOMALOUS", LAST_UPDATED - 253402300799),            # 9999-12-31T23:59:59Z: üst sınır
])
def test_last_reported_conversion_age_and_quality(spark, raw, quality, age):
    r = one(spark, last_reported=str(raw))
    assert r["reject_reason"] is None
    assert r["last_reported_raw"] == raw                                 # ham değer korunur
    assert r["last_reported_epoch"] == raw                               # birim dönüşümü yok
    assert r["last_reported"] == iso(datetime(1970, 1, 1) + timedelta(seconds=raw))   # UTC
    assert r["last_reported_age_sec"] == age == LAST_UPDATED - raw      # source_last_updated − raw
    assert r["last_reported_quality"] == quality


@pytest.mark.parametrize("text, reason", [
    (str((LAST_UPDATED - 60) * 1000), "last_reported_out_of_range"),        # milisaniye: dönüştürülmez
    (str((LAST_UPDATED - 60) * 1000000), "last_reported_out_of_range"),     # mikrosaniye
    ("253402300800", "last_reported_out_of_range"),
    ("-62135596801", "last_reported_out_of_range"),
    ("12345678901234567890123", "invalid_type_last_reported"),             # BIGINT'e sığmaz
    ("1795722105.0", "invalid_type_last_reported"),
    ("1.795722105e9", "invalid_type_last_reported"),
    ('"1795722105"', "invalid_type_last_reported"),
    ("true", "invalid_type_last_reported"),
    ("null", "missing_last_reported"),
    (..., "missing_last_reported"),
])
def test_invalid_last_reported_is_rejected_not_converted(spark, text, reason):
    r = one(spark, last_reported=text)
    assert r["reject_reason"] == reason
    assert r["last_reported_raw"] is None and r["last_reported"] is None and r["last_reported_quality"] is None


def test_age_uses_source_last_updated_not_collected_at_or_clock(spark):
    late = COLLECTED + timedelta(days=30)                                # toplama zamanı yaşı etkilemez
    (r,) = frame_rows(spark, f"[{STATION_JSON}]", collected_at=late)
    assert r["last_reported_age_sec"] == 60 and r["last_reported_quality"] == "OK"
    assert r["collected_date"] == date(2026, 12, 26)


def test_utc_dates_and_microseconds(spark):
    edge = datetime(2026, 11, 26, 23, 59, 59, 999999, tzinfo=timezone.utc)   # Windows yerel saatiyle 27.11
    (r,) = frame_rows(spark, f"[{STATION_JSON}]", collected_at=edge)
    assert r["collected_at"] == "2026-11-26T23:59:59.999999Z"
    assert r["collected_date"] == date(2026, 11, 26)


def test_quality_distribution_over_mixed_snapshot(spark):
    stations = [station_json(station_id=f'"{i}"', last_reported=str(v)) for i, v in enumerate(
        [LAST_UPDATED, LAST_UPDATED - 90000, 86400, LAST_UPDATED + 1000, LAST_UPDATED * 1000])]
    rows = frame_rows(spark, "[" + ",".join(stations) + "]")
    assert Counter((r["reject_reason"], r["last_reported_quality"]) for r in rows) == Counter({
        (None, "OK"): 1, (None, "STALE"): 1, (None, "ANOMALOUS"): 2, ("last_reported_out_of_range", None): 1})


# --------------------------------------------------------------------------------------------------
# Station kimliği
# --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("over, reason", [
    ({"station_id": "1131"}, "invalid_type_station_id"),
    ({"station_id": "null"}, "missing_station_id"),
    ({"station_id": ...}, "missing_station_id"),
])
def test_station_id_rules(spark, over, reason):
    assert one(spark, **over)["reject_reason"] == reason


@pytest.mark.parametrize("element", ['"istasyon"', "null", "[1]", "5"])
def test_non_object_station_is_rejected(spark, element):
    rows = frame_rows(spark, f"[{STATION_JSON},{element}]")
    assert rows[1]["reject_reason"] == "invalid_type_station"


# --------------------------------------------------------------------------------------------------
# E. Deduplication (SS mesajları, paylaşılan plan_batch)
# --------------------------------------------------------------------------------------------------

def messages(spark, rows):
    return [si.MessageInfo(**r.asDict()) for r in si.parse_messages(raw_df(spark, rows)).collect()]


def test_dedup_same_key_same_content_keeps_earliest_and_is_order_independent(spark):
    body = raw_body(f"[{STATION_JSON}]")
    rows = [raw_row(body, offset=0, collection_id="c-late", collected_at=COLLECTED + timedelta(seconds=35)),
            raw_row(body, offset=1, collection_id="c-first", collected_at=COLLECTED),
            raw_row(body, offset=2, collection_id="c-mid", collected_at=COLLECTED + timedelta(seconds=4))]
    infos = messages(spark, rows)
    for perm in itertools.permutations(infos):
        plan = si.plan_batch(perm, {})
        assert [m.collection_id for m in plan.selected] == ["c-first"]
        assert sorted(d.collection_id for d, _ in plan.duplicates_in_batch) == ["c-late", "c-mid"]


def test_dedup_equal_collected_at_breaks_tie_on_collection_id(spark):
    body = raw_body(f"[{STATION_JSON}]")
    infos = messages(spark, [raw_row(body, offset=0, collection_id="b"), raw_row(body, offset=1, collection_id="a")])
    for perm in itertools.permutations(infos):
        assert [m.collection_id for m in si.plan_batch(perm, {}).selected] == ["a"]


def test_dedup_same_key_different_content_is_a_conflict(spark):
    a = raw_body(f"[{STATION_JSON}]")
    b = raw_body(f"[{station_json(num_bikes_available='4')}]")
    plan = si.plan_batch(messages(spark, [raw_row(a, offset=0), raw_row(b, offset=1)]), {})
    assert plan.selected == [] and len(plan.conflicts) == 1
    assert plan.conflicts[0].collection_ids == ("cid-0", "cid-1")


def test_dedup_different_keys_and_systems_are_kept(spark):
    body = raw_body(f"[{STATION_JSON}]")
    rows = [raw_row(body, offset=0), raw_row(raw_body(f"[{STATION_JSON}]", LAST_UPDATED + 60), offset=1),
            raw_row(body, offset=2, system_id="bicing")]
    plan = si.plan_batch(messages(spark, rows), {})
    assert sorted((m.system_id, m.offset) for m in plan.selected) == [("bicing", 2), ("citi_bike", 0), ("citi_bike", 1)]


def test_dedup_previously_written_copy_with_earlier_collected_at_is_skipped(spark):
    body = raw_body(f"[{STATION_JSON}]")
    (info,) = messages(spark, [raw_row(body, offset=5, collected_at=COLLECTED - timedelta(minutes=5))])
    written = {info.key: frozenset({info.value_sha256})}
    plan = si.plan_batch([info], written)
    assert plan.duplicates_of_written == [info] and plan.selected == []


def test_ss_message_level_rules_are_shared_with_si(spark):
    rows = [raw_row(raw_body(f"[{STATION_JSON}]"), offset=0, sha256_valid=False),
            raw_row(b'{"last_updated":"1795722165","data":{"stations":[]}}', offset=1),
            raw_row(raw_body("{}"), offset=2)]
    assert [m.reject_reason for m in sorted(messages(spark, rows), key=lambda m: m.offset)] == [
        "sha256_invalid", "invalid_type_last_updated", "invalid_type_stations"]
