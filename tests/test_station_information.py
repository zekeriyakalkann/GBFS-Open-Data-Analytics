"""Station Information işlenmiş katmanı birim testleri.

Spark testleri yerel SparkSession ile çalışır; Spark ile dosya yazmaz (Windows'ta winutils yok), Kafka'ya bağlanmaz.
Dosya taşıma ve dedup planı saf Python'dur ve tmp_path üzerinde test edilir. foreachBatch akışının tamamı
(staging yazımı, checkpoint, tekrar çalıştırma, çakışmada durma) Spark container'ında
docker/spark/e2e_station_information.py ile test edilir.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import os
from collections import Counter
from datetime import date, datetime, timedelta, timezone

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.collectors.config_loader import load_settings, load_sources  # noqa: E402
from src.processors import raw_messages as rm  # noqa: E402
from src.processors import station_information as si  # noqa: E402

# PySpark saat dilimsiz datetime'ları yerel saat dilimiyle çevirir (Windows'ta UTC+3). Girdiler saat dilimli
# verilir, collect() sonuçları utc() ile UTC'ye çevrilerek karşılaştırılır.
COLLECTED = datetime(2026, 11, 26, 19, 44, 16, 82425, tzinfo=timezone.utc)
LAST_UPDATED = 1795722164                        # 2026-11-26T19:42:44Z


def utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(tzinfo=None)


@pytest.fixture(scope="module")
def spark():
    try:
        builder = SparkSession.builder.master("local[1]").appName("test-station-information") \
            .config("spark.ui.enabled", "false")
        for key, value in si.SPARK_CONF.items():
            builder = builder.config(key, value)
        session = builder.getOrCreate()
    except Exception as exc:  # Java yoksa testler atlanır
        pytest.skip(f"SparkSession başlatılamadı: {exc}")
    yield session
    session.stop()


def station(station_id="s1", name="Ad", lat=40.74405, lon=-73.99392888, capacity=10, **extra):
    values = dict(station_id=station_id, name=name, lat=lat, lon=lon, capacity=capacity, **extra)
    return {k: v for k, v in values.items() if v is not ...}


def body(stations=None, last_updated=LAST_UPDATED) -> bytes:
    payload = {"last_updated": last_updated, "ttl": 60, "version": "2.3",
               "data": {"stations": [station()] if stations is None else stations}}
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def raw_body(stations_json: str, last_updated_json: str = str(LAST_UPDATED)) -> bytes:
    """Python'un json modülünün üretemeyeceği JSON metinleri için (10.0, 1e1, yinelenen anahtar)."""
    return ('{"last_updated":%s,"ttl":60,"version":"2.3","data":{"stations":%s}}'
            % (last_updated_json, stations_json)).encode("utf-8")


def raw_row(value, *, offset=0, system_id="citi_bike", collection_id=None, collected_at=COLLECTED,
            sha256_valid=True, kafka_timestamp=None, raw_collected_date=None):
    sha = None if value is None else hashlib.sha256(value).hexdigest()
    values = dict(
        topic="gbfs.station_information.raw", partition=0, offset=offset,
        kafka_timestamp=kafka_timestamp or collected_at or COLLECTED, key=system_id, value=value, headers=[],
        collection_id=collection_id if collection_id is not None else f"cid-{offset}", system_id=system_id,
        feed_name="station_information", feed_url="https://example.test/si.json", gbfs_version="2.3",
        language="en", raw_file="x/station_information/f.json", content_sha256=sha, collected_at=collected_at,
        source_last_updated=None, http_status=200, ttl=60, record_count=None, value_sha256=sha,
        sha256_valid=sha256_valid, collected_date=raw_collected_date)
    if collection_id is ...:
        values["collection_id"] = None
    return tuple(values[f.name] for f in si.RAW_SCHEMA.fields)


def raw_df(spark, rows):
    return spark.createDataFrame(rows, si.RAW_SCHEMA)


def stations_of(spark, value, **kwargs):
    return si.build_station_frame(raw_df(spark, [raw_row(value, **kwargs)])).orderBy("station_index").collect()


# --------------------------------------------------------------------------------------------------
# Şema ve sabitler
# --------------------------------------------------------------------------------------------------

def test_constants_match_config_and_raw_layer(spark):
    assert si.SYSTEM_IDS == tuple(s.system_id for s in load_sources().sources)
    settings = load_settings()
    processed = settings.paths["processed"].relative_to(settings.paths["processed"].parents[1]).as_posix()
    assert si.INPUT_SUBDIR == f"{processed}/raw_messages/station_information"
    assert si.INPUT_SUBDIR == next(f.output_subdir for f in rm.FEEDS if f.feed_name == "station_information")
    assert si.OUTPUT_SUBDIR == f"{processed}/station_information"
    assert si.CHECKPOINT_SUBDIR == "checkpoint/station_information"
    assert si.SPARK_CONF["spark.sql.parquet.compression.codec"] == "zstd"
    assert si.SPARK_CONF["spark.sql.parquet.outputTimestampType"] == "TIMESTAMP_MICROS"
    assert si.SPARK_CONF["spark.sql.session.timeZone"] == "UTC"
    # Girdi şeması, Raw Message Layer'ın ürettiği şemayla aynı (sıra ve tipler)
    kafka = spark.createDataFrame([], T.StructType([
        T.StructField("key", T.BinaryType()), T.StructField("value", T.BinaryType()),
        T.StructField("topic", T.StringType()), T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()), T.StructField("timestamp", T.TimestampType()),
        T.StructField("timestampType", T.IntegerType()),
        T.StructField("headers", si.RAW_SCHEMA["headers"].dataType)]))
    raw_schema = rm.build_raw_frame(kafka).schema
    assert [f.name for f in raw_schema.fields] == [f.name for f in si.RAW_SCHEMA.fields] == list(rm.RAW_COLUMNS)
    assert [f.dataType.simpleString() for f in raw_schema.fields] == \
        [f.dataType.simpleString() for f in si.RAW_SCHEMA.fields]


def test_processed_schema_column_order_and_types(spark):
    out = si.processed_rows(si.build_station_frame(raw_df(spark, [raw_row(body())])))
    assert out.columns == list(si.PROCESSED_COLUMNS) == [
        "system_id", "station_id", "name", "lat", "lon", "capacity", "source_last_updated", "collection_id",
        "collected_at", "collected_date"]
    assert [(f.name, f.dataType) for f in out.schema.fields] == [(f.name, f.dataType) for f in si.PROCESSED_SCHEMA]
    assert dict((f.name, f.dataType) for f in out.schema.fields) == {
        "system_id": T.StringType(), "station_id": T.StringType(), "name": T.StringType(),
        "lat": T.DoubleType(), "lon": T.DoubleType(), "capacity": T.IntegerType(),
        "source_last_updated": T.TimestampType(), "collection_id": T.StringType(),
        "collected_at": T.TimestampType(), "collected_date": T.DateType()}
    assert "capacity" not in si.REQUIRED_COLUMNS and len(si.REQUIRED_COLUMNS) == 9


# --------------------------------------------------------------------------------------------------
# İstasyon düzeyi: değerler, opsiyonel alanlar, tip kontrolü
# --------------------------------------------------------------------------------------------------

def test_valid_station_values_are_copied_exactly(spark):
    stations = [
        station("66dc292c-0aca-11e7-82f6-3863bb44ef7c", "W 52 St & 11 Ave", 40.76727216, -73.99392888, 39),
        station("1131", "日本橋室町一丁目", 35.687, 139.774, 0),           # capacity 0 korunur
        station("1", "", 41, 2, 20),                                        # boş ad değerdir; tamsayı koordinat
        station("0", "Sıfır", 0, 0, 5),                                     # genel (0,0) kuralı yok
        station("b", "Sınır", 90, -180.0, 2147483647),
        station("c", "Sınır", -90.0, 180, 1),
    ]
    rows = stations_of(spark, body(stations), collection_id="cid-x")
    assert all(r["reject_reason"] is None for r in rows)
    got = [(r["station_id"], r["name"], r["lat"], r["lon"], r["capacity"]) for r in rows]
    assert got == [(s["station_id"], s["name"], float(s["lat"]), float(s["lon"]), s["capacity"]) for s in stations]
    assert all(type(r["lat"]) is float and type(r["lon"]) is float for r in rows)
    assert {r["system_id"] for r in rows} == {"citi_bike"} and {r["collection_id"] for r in rows} == {"cid-x"}
    assert [r["station_index"] for r in rows] == list(range(len(stations)))


def test_decimal_coordinates_match_python_float_parsing(spark):
    texts = ["40.76133006408453", "-73.993928880000006", "41.3467746", "139.846383", "35.5061420000000001",
             "-0.000001", "1e1", "4.074405E1"]
    stations_json = "[" + ",".join(
        '{"station_id":"%d","name":"n","lat":0,"lon":%s}' % (i, t) for i, t in enumerate(texts)) + "]"
    rows = stations_of(spark, raw_body(stations_json))
    assert [r["reject_reason"] for r in rows] == [None] * len(texts)
    assert [r["lon"] for r in rows] == [float(t) for t in texts]


def test_missing_or_null_optional_capacity_is_null(spark):
    stations = [station("a", capacity=...), station("b", capacity=None), station("c", capacity=0)]
    rows = stations_of(spark, body(stations))
    assert [(r["station_id"], r["capacity"], r["reject_reason"]) for r in rows] == [
        ("a", None, None), ("b", None, None), ("c", 0, None)]


@pytest.mark.parametrize("station_json, reason", [
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":"10"}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":10.0}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":10.5}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":1e1}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":true}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":[10]}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":2147483648}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":123456789012345678901234}', "invalid_type_capacity"),
    ('{"station_id":"a","name":"n","lat":1,"lon":1,"capacity":-1}', "negative_capacity"),
    ('{"name":"n","lat":1,"lon":1}', "missing_station_id"),
    ('{"station_id":null,"name":"n","lat":1,"lon":1}', "missing_station_id"),
    ('{"station_id":1131,"name":"n","lat":1,"lon":1}', "invalid_type_station_id"),
    ('{"station_id":"a","lat":1,"lon":1}', "missing_name"),
    ('{"station_id":"a","name":null,"lat":1,"lon":1}', "missing_name"),
    ('{"station_id":"a","name":5,"lat":1,"lon":1}', "invalid_type_name"),
    ('{"station_id":"a","name":"n","lon":1}', "missing_lat"),
    ('{"station_id":"a","name":"n","lat":"40.7","lon":1}', "invalid_type_lat"),
    ('{"station_id":"a","name":"n","lat":true,"lon":1}', "invalid_type_lat"),
    ('{"station_id":"a","name":"n","lat":90.000001,"lon":1}', "lat_out_of_range"),
    ('{"station_id":"a","name":"n","lat":-91,"lon":1}', "lat_out_of_range"),
    ('{"station_id":"a","name":"n","lat":1}', "missing_lon"),
    ('{"station_id":"a","name":"n","lat":1,"lon":"2.1"}', "invalid_type_lon"),
    ('{"station_id":"a","name":"n","lat":1,"lon":180.5}', "lon_out_of_range"),
    ('"istasyon"', "invalid_type_station"),
    ('null', "invalid_type_station"),
    ('[1,2]', "invalid_type_station"),
    ('{"station_id":5,"name":5,"lat":"x","lon":"y","capacity":"z"}', "invalid_type_station_id"),  # ilk kural
])
def test_wrong_types_and_invalid_values_are_rejected_not_converted(spark, station_json, reason):
    good = '{"station_id":"ok","name":"n","lat":1,"lon":2,"capacity":3}'
    rows = stations_of(spark, raw_body(f"[{good},{station_json}]"))
    assert len(rows) == 2                                          # geçersiz kayıt kaybolmaz, sayılır
    assert rows[0]["reject_reason"] is None and rows[0]["station_id"] == "ok"   # komşu kayıt etkilenmez
    bad = rows[1]
    assert bad["reject_reason"] == reason
    assert all(bad[c] is None for c in ("station_id", "name", "lat", "lon", "capacity"))
    assert reason in si.STATION_REJECT_REASONS


def test_rejected_rows_are_excluded_from_processed_rows(spark):
    stations = [station("a"), station("b", capacity="7"), station("c", lat="1")]
    frame = si.build_station_frame(raw_df(spark, [raw_row(body(stations))]))
    assert [r["station_id"] for r in si.processed_rows(frame).collect()] == ["a"]
    reasons = Counter(r["reject_reason"] for r in frame.collect())
    assert reasons == Counter({None: 1, "invalid_type_capacity": 1, "invalid_type_lat": 1})


def test_extra_fields_are_ignored(spark):
    s = station("a", short_name="A1", rental_uris={"ios": "x"}, _bluetooth_id="b", is_charging=True)
    rows = stations_of(spark, body([s]))
    assert rows[0]["reject_reason"] is None and set(rows[0].asDict()) == {
        *si.PROCESSED_COLUMNS, "station_index", "reject_reason"}


# --------------------------------------------------------------------------------------------------
# Mesaj düzeyi
# --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value, kwargs, reason", [
    (body(), {}, None),
    (body(), {"sha256_valid": False}, "sha256_invalid"),
    (body(), {"sha256_valid": None}, "sha256_invalid"),
    (body(), {"system_id": None}, "missing_system_id"),
    (body(), {"system_id": "lyft_nyc"}, "unknown_system_id"),
    (body(), {"collection_id": ...}, "missing_collection_id"),
    (body(), {"collected_at": None, "kafka_timestamp": COLLECTED}, "missing_collected_at"),
    (b"not json", {}, "invalid_json"),
    (None, {}, "invalid_json"),
    (b'{"last_updated":1,"last_updated":2,"data":{"stations":[]}}', {}, "invalid_json"),  # yinelenen anahtar
    (b'{"data":{"stations":[]}}', {}, "missing_last_updated"),
    (raw_body("[]", "null"), {}, "missing_last_updated"),
    (raw_body("[]", '"1795722164"'), {}, "invalid_type_last_updated"),
    (raw_body("[]", "1795722164.0"), {}, "invalid_type_last_updated"),
    (raw_body("[]", "1.795722164e9"), {}, "invalid_type_last_updated"),
    (raw_body("[]", "1000000000000"), {}, "last_updated_out_of_range"),
    (b'{"last_updated":1795722164,"data":{}}', {}, "missing_stations"),
    (b'{"last_updated":1795722164}', {}, "missing_stations"),
    (raw_body("null"), {}, "missing_stations"),
    (raw_body("{}"), {}, "invalid_type_stations"),
    (raw_body('"x"'), {}, "invalid_type_stations"),
    (b"[]", {}, "missing_last_updated"),
])
def test_message_validation(spark, value, kwargs, reason):
    out = si.parse_messages(raw_df(spark, [raw_row(value, **kwargs)])).collect()
    assert len(out) == 1
    assert out[0]["reject_reason"] == reason
    assert reason is None or reason in si.MESSAGE_REJECT_REASONS
    if reason is None:
        assert utc(out[0]["source_last_updated"]) == datetime(2026, 11, 26, 19, 42, 44)
        assert out[0]["station_count"] == 1
    else:
        assert out[0]["source_last_updated"] is None and out[0]["station_count"] is None


def test_parse_messages_keeps_every_message_and_metadata(spark):
    rows = [raw_row(body(), offset=i, collection_id=f"c{i}") for i in range(3)] + [raw_row(b"x", offset=3)]
    out = si.parse_messages(raw_df(spark, rows)).orderBy("offset").collect()
    assert [r["offset"] for r in out] == [0, 1, 2, 3]
    infos = [si.MessageInfo(**r.asDict()) for r in out]
    assert infos[0].value_sha256 == hashlib.sha256(body()).hexdigest()
    assert infos[0].key == ("citi_bike", out[0]["source_last_updated"])
    assert infos[3].reject_reason == "invalid_json"


# --------------------------------------------------------------------------------------------------
# Zaman damgaları ve bölümleme
# --------------------------------------------------------------------------------------------------

def test_timestamps_are_utc_and_collected_date_comes_from_collected_at(spark):
    late = datetime(2026, 11, 26, 23, 59, 59, 999999, tzinfo=timezone.utc)   # Windows yerel saatiyle 27.11
    rows = stations_of(spark, body(), collected_at=late, kafka_timestamp=late + timedelta(days=3),
                       raw_collected_date=date(2030, 1, 1))
    r = rows[0]
    assert utc(r["collected_at"]) == datetime(2026, 11, 26, 23, 59, 59, 999999)   # mikrosaniye korunur
    assert utc(r["source_last_updated"]) == datetime(2026, 11, 26, 19, 42, 44)    # last_updated POSIX sn
    assert r["collected_date"] == date(2026, 11, 26)
    first = stations_of(spark, body(), collected_at=datetime(2026, 11, 27, 0, 0, 0, tzinfo=timezone.utc))[0]
    assert first["collected_date"] == date(2026, 11, 27)


def test_source_last_updated_comes_from_json_not_header(spark):
    row = list(raw_row(body(last_updated=946684800)))
    row[[f.name for f in si.RAW_SCHEMA.fields].index("source_last_updated")] = COLLECTED   # farklı header
    out = si.build_station_frame(raw_df(spark, [tuple(row)])).collect()[0]
    assert utc(out["source_last_updated"]) == datetime(2000, 1, 1)


# --------------------------------------------------------------------------------------------------
# Dedup planı (saf Python)
# --------------------------------------------------------------------------------------------------

T0 = datetime(2026, 11, 26, 19, 42, 44)


def info(offset, *, system_id="citi_bike", slu=T0, sha="a" * 64, collected_at=None, cid=None, reason=None):
    return si.MessageInfo(topic="t", partition=0, offset=offset, system_id=system_id,
                          collection_id=cid or f"cid-{offset:02d}",
                          collected_at=collected_at or T0 + timedelta(minutes=offset), value_sha256=sha,
                          record_count=1, source_last_updated=None if reason else slu,
                          station_count=None if reason else 1, reject_reason=reason)


def test_identical_duplicates_keep_earliest_collected_at_independent_of_order():
    msgs = [info(5, collected_at=T0 + timedelta(seconds=3)), info(6, collected_at=T0 + timedelta(seconds=1)),
            info(9, collected_at=T0 + timedelta(seconds=2))]
    for perm in itertools.permutations(msgs):
        plan = si.plan_batch(perm, {})
        assert [m.offset for m in plan.selected] == [6]
        assert sorted(d.offset for d, chosen in plan.duplicates_in_batch) == [5, 9]
        assert all(chosen.offset == 6 for _, chosen in plan.duplicates_in_batch)
        assert not plan.conflicts and not plan.duplicates_of_written


def test_equal_collected_at_tie_breaks_on_collection_id():
    msgs = [info(1, collected_at=T0, cid="ffff"), info(2, collected_at=T0, cid="0000"),
            info(3, collected_at=T0, cid="0000")]                     # aynı collection_id: replay
    for perm in itertools.permutations(msgs):
        plan = si.plan_batch(perm, {})
        assert [(m.collection_id, m.offset) for m in plan.selected] == [("0000", 2)]


def test_dedup_key_is_system_id_and_source_last_updated():
    msgs = [info(0), info(1, slu=T0 + timedelta(seconds=1)), info(2, system_id="bicing"),
            info(3, system_id="bicing", sha="b" * 64)]                # bicing'in iki mesajı çakışır
    plan = si.plan_batch(msgs, {})
    assert sorted(m.offset for m in plan.selected) == [0, 1]
    assert [(c.system_id, c.collection_ids) for c in plan.conflicts] == [("bicing", ("cid-02", "cid-03"))]


def test_same_key_different_content_is_a_conflict_and_nothing_is_selected():
    msgs = [info(0, sha="a" * 64), info(1, sha="b" * 64), info(2, sha="a" * 64)]
    plan = si.plan_batch(msgs, {})
    assert plan.selected == [] and plan.duplicates_in_batch == []
    (conflict,) = plan.conflicts
    assert conflict.content_sha256 == ("a" * 64, "b" * 64) and conflict.written_before is False
    assert conflict.collection_ids == ("cid-00", "cid-01", "cid-02")
    error = si.SnapshotConflictError(plan.conflicts)
    assert "citi_bike" in str(error) and "2026-11-26T19:42:44" in str(error)


def test_key_written_in_previous_batch_is_skipped_even_with_earlier_collected_at():
    written = {("citi_bike", T0): frozenset({"a" * 64})}
    replayed = info(7, collected_at=T0 - timedelta(hours=1))           # replay ile gelen eski kopya
    plan = si.plan_batch([replayed, info(8, slu=T0 + timedelta(days=1))], written)
    assert [m.offset for m in plan.duplicates_of_written] == [7]
    assert [m.offset for m in plan.selected] == [8]


def test_conflict_with_previously_written_content():
    written = {("citi_bike", T0): frozenset({"a" * 64})}
    plan = si.plan_batch([info(1, sha="b" * 64)], written)
    assert plan.selected == [] and plan.conflicts[0].written_before is True
    assert plan.conflicts[0].content_sha256 == ("a" * 64, "b" * 64)


def test_rejected_messages_are_not_deduplicated_or_selected():
    plan = si.plan_batch([info(0, reason="invalid_json"), info(1)], {})
    assert [m.offset for m in plan.rejected_messages] == [0]
    assert [m.offset for m in plan.selected] == [1]


def test_spark_messages_through_plan_and_station_frame(spark):
    same = body([station("a"), station("b")], last_updated=LAST_UPDATED)
    other = body([station("a"), station("b"), station("c")], last_updated=LAST_UPDATED + 60)
    rows = [raw_row(same, offset=0, collected_at=COLLECTED + timedelta(seconds=4)),
            raw_row(same, offset=1, collected_at=COLLECTED),
            raw_row(other, offset=2),
            raw_row(same, offset=3, system_id="bicing")]
    df = raw_df(spark, rows)
    plan = si.plan_batch([si.MessageInfo(**r.asDict()) for r in si.parse_messages(df).collect()], {})
    assert sorted((m.system_id, m.offset) for m in plan.selected) == [("bicing", 3), ("citi_bike", 1), ("citi_bike", 2)]
    chosen = {(m.partition, m.offset) for m in plan.selected}
    out = si.processed_rows(si.build_station_frame(df.where(
        " OR ".join(f"(partition = {p} AND offset = {o})" for p, o in chosen)))).collect()
    assert len(out) == 2 + 3 + 2
    keys = Counter((r["system_id"], r["station_id"], r["source_last_updated"]) for r in out)
    assert max(keys.values()) == 1
    assert {r["collection_id"] for r in out if r["system_id"] == "citi_bike"} == {"cid-1", "cid-2"}


# --------------------------------------------------------------------------------------------------
# Çıktı dosyaları ve checkpoint koruması (saf Python, tmp_path)
# --------------------------------------------------------------------------------------------------

def touch(path, content=b"x"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(content)


def test_batch_file_names():
    assert si.batch_file_name(0) == "batch-000000.zstd.parquet"
    assert si.batch_file_name(123) == "batch-000123.zstd.parquet"
    assert si.BATCH_FILE_PATTERN.match(si.batch_file_name(42)).group(1) == "000042"


def test_list_output_files_and_unexpected_entries(tmp_path):
    out = tmp_path / "out"
    touch(out / "collected_date=2026-11-26" / "batch-000000.zstd.parquet")
    touch(out / "collected_date=2026-11-27" / "batch-000002.zstd.parquet")
    files = si.list_output_files(str(out))
    assert [(f.partition_dir, f.batch_id) for f in files] == [
        ("collected_date=2026-11-26", 0), ("collected_date=2026-11-27", 2)]
    assert si.list_output_files(str(tmp_path / "yok")) == []
    touch(out / "collected_date=2026-11-26" / ".batch-000000.zstd.parquet.crc")
    with pytest.raises(si.OutputStateError):
        si.list_output_files(str(out))


def test_system_id_partition_dir_is_not_allowed(tmp_path):
    touch(tmp_path / "out" / "system_id=bicing" / "batch-000000.zstd.parquet")
    with pytest.raises(si.OutputStateError):
        si.list_output_files(str(tmp_path / "out"))


def test_leftover_files_and_checkpoint_behind_output():
    files = [si.OutputFile("collected_date=2026-11-26", si.batch_file_name(b), b) for b in (0, 1, 2)]
    assert [f.batch_id for f in si.leftover_files(files, 2)] == [2]
    assert si.leftover_files(files, 3) == []
    with pytest.raises(si.OutputStateError, match="ileri batch"):
        si.leftover_files(files, 1)


def test_publish_staged_files_moves_one_file_per_date(tmp_path):
    staging, out = tmp_path / "staging" / "batch-000003", tmp_path / "out"
    touch(staging / "_SUCCESS")
    touch(staging / "collected_date=2026-11-26" / "part-00000-u.c000.zstd.parquet", b"yeni-26")
    touch(staging / "collected_date=2026-11-26" / ".part-00000-u.c000.zstd.parquet.crc")
    touch(staging / "collected_date=2026-11-27" / "part-00000-u.c000.zstd.parquet", b"yeni-27")
    touch(out / "collected_date=2026-11-26" / "batch-000003.zstd.parquet", b"yarim-kalmis")  # önceki deneme
    touch(out / "collected_date=2026-11-26" / "batch-000001.zstd.parquet", b"eski")
    published = si.publish_staged_files(str(staging), str(out), 3)
    assert published == ["collected_date=2026-11-26/batch-000003.zstd.parquet",
                         "collected_date=2026-11-27/batch-000003.zstd.parquet"]
    assert (out / "collected_date=2026-11-26" / "batch-000003.zstd.parquet").read_bytes() == b"yeni-26"
    assert (out / "collected_date=2026-11-27" / "batch-000003.zstd.parquet").read_bytes() == b"yeni-27"
    assert (out / "collected_date=2026-11-26" / "batch-000001.zstd.parquet").read_bytes() == b"eski"
    assert [f.relative_path for f in si.list_output_files(str(out))] == [
        "collected_date=2026-11-26/batch-000001.zstd.parquet",
        "collected_date=2026-11-26/batch-000003.zstd.parquet",
        "collected_date=2026-11-27/batch-000003.zstd.parquet"]


def test_publish_rejects_more_than_one_file_per_date(tmp_path):
    staging = tmp_path / "staging"
    touch(staging / "collected_date=2026-11-26" / "part-00000-a.c000.zstd.parquet")
    touch(staging / "collected_date=2026-11-26" / "part-00001-b.c000.zstd.parquet")
    with pytest.raises(si.OutputStateError):
        si.publish_staged_files(str(staging), str(tmp_path / "out"), 0)


def test_remove_staging_keeps_processed_root(tmp_path):
    paths = si.Paths(str(tmp_path).replace("\\", "/"))
    touch(paths.staging_dir(4) + "/collected_date=2026-11-26/x.parquet")
    si.remove_staging(paths.staging_dir(4), paths.processed_root)
    assert not os.path.exists(paths.staging_root) and not os.path.exists(f"{paths.processed_root}/_staging")
    assert os.path.isdir(paths.processed_root)


def test_preflight_refuses_output_without_checkpoint(tmp_path):
    paths = si.Paths(str(tmp_path).replace("\\", "/"))
    with pytest.raises(si.OutputStateError, match="Girdi dizini yok"):
        si.preflight(paths)
    os.makedirs(paths.input_dir)
    si.preflight(paths)                                                 # ilk çalıştırma: ikisi de boş
    touch(paths.output_dir + "/collected_date=2026-11-26/batch-000000.zstd.parquet")
    with pytest.raises(si.OutputStateError, match="birlikte"):
        si.preflight(paths)
    touch(paths.checkpoint_dir + "/commits/0")
    si.preflight(paths)
