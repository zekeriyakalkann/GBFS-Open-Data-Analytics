"""Raw Message Layer birim testleri (yerel SparkSession, dosya yazmaz, Kafka'ya bağlanmaz)."""

from __future__ import annotations

import hashlib
from datetime import date, datetime, timezone

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.collectors.config_loader import load_settings  # noqa: E402
from src.processors import raw_messages as rm  # noqa: E402

KAFKA_SCHEMA = T.StructType([
    T.StructField("key", T.BinaryType()),
    T.StructField("value", T.BinaryType()),
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("timestamp", T.TimestampType()),
    T.StructField("timestampType", T.IntegerType()),
    T.StructField("headers", T.ArrayType(T.StructType([
        T.StructField("key", T.StringType()), T.StructField("value", T.BinaryType())]))),
])
# PySpark, saat dilimsiz Python datetime'larını Python sürecinin yerel saat dilimiyle çevirir (Windows'ta UTC+3).
# Bu yüzden girdiler saat dilimli verilir, collect() sonuçları utc() ile UTC'ye çevrilerek karşılaştırılır.
KAFKA_TS = datetime(2026, 11, 27, 0, 0, 1, 123000, tzinfo=timezone.utc)


def utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(tzinfo=None)
BODY = b'{"last_updated":1795714723,"ttl":60,"version":"2.3","data":{"stations":[]}}\n'


@pytest.fixture(scope="module")
def spark():
    try:
        builder = SparkSession.builder.master("local[1]").appName("test-raw-messages") \
            .config("spark.ui.enabled", "false")
        for key, value in rm.SPARK_CONF.items():
            builder = builder.config(key, value)
        session = builder.getOrCreate()
    except Exception as exc:  # Java yoksa testler atlanır
        pytest.skip(f"SparkSession başlatılamadı: {exc}")
    yield session
    session.stop()


def headers(**values):
    return [(k, None if v is None else str(v).encode("utf-8")) for k, v in values.items()]


def full_headers(body=BODY, **overrides):
    values = dict(collection_id="cid-1", system_id="citi_bike", feed_name="station_status",
                  feed_url="https://gbfs.lyft.com/x.json", gbfs_version="2.3", language="en",
                  collected_at="2026-11-26T19:16:58.341472Z", http_status=200,
                  source_last_updated="2026-11-26T19:16:47.000000Z", ttl=60, record_count=0,
                  raw_file="citi_bike/station_status/f.json", content_sha256=hashlib.sha256(body).hexdigest())
    values.update(overrides)
    return headers(**{k: v for k, v in values.items() if v is not ...})


def kafka_row(value=BODY, hdrs=None, offset=0, ts=KAFKA_TS, key=b"citi_bike"):
    return (key, value, "gbfs.station_status.raw", 0, offset, ts, 0, hdrs)


def transform(spark, rows):
    return rm.build_raw_frame(spark.createDataFrame(rows, KAFKA_SCHEMA))


def test_schema_and_types(spark):
    out = transform(spark, [kafka_row(hdrs=full_headers())])
    types = {f.name: f.dataType for f in out.schema.fields}
    assert tuple(types) == rm.RAW_COLUMNS
    assert types["value"] == T.BinaryType() and types["key"] == T.StringType()
    assert types["partition"] == T.IntegerType() and types["offset"] == T.LongType()
    assert types["kafka_timestamp"] == T.TimestampType() and types["collected_at"] == T.TimestampType()
    assert types["headers"] == KAFKA_SCHEMA["headers"].dataType
    assert types["http_status"] == T.IntegerType() and types["collected_date"] == T.DateType()
    assert types["sha256_valid"] == T.BooleanType()


def test_full_headers_are_extracted_and_value_is_unchanged(spark):
    hdrs = full_headers()
    row = transform(spark, [kafka_row(hdrs=hdrs, offset=7)]).collect()[0]
    assert bytes(row["value"]) == BODY
    assert row["key"] == "citi_bike" and row["topic"] == "gbfs.station_status.raw" and row["offset"] == 7
    assert [(h["key"], bytes(h["value"])) for h in row["headers"]] == hdrs  # header'lar olduğu gibi
    assert row["collection_id"] == "cid-1" and row["system_id"] == "citi_bike" and row["language"] == "en"
    assert utc(row["collected_at"]) == datetime(2026, 11, 26, 19, 16, 58, 341472)  # mikrosaniye korunur (UTC)
    assert utc(row["source_last_updated"]) == datetime(2026, 11, 26, 19, 16, 47)
    assert utc(row["kafka_timestamp"]) == datetime(2026, 11, 27, 0, 0, 1, 123000)
    assert (row["http_status"], row["ttl"], row["record_count"]) == (200, 60, 0)
    assert row["value_sha256"] == hashlib.sha256(BODY).hexdigest() and row["sha256_valid"] is True
    # collected_date collected_at'ten gelir (kafka_timestamp bir gün sonrası)
    assert row["collected_date"] == date(2026, 11, 26)


def test_sha256_rules(spark):
    rows = [
        kafka_row(hdrs=full_headers(), offset=0),                                   # eşleşiyor
        kafka_row(hdrs=full_headers(content_sha256="0" * 64), offset=1),           # eşleşmiyor
        kafka_row(hdrs=full_headers(content_sha256=...), offset=2),                # header yok
        kafka_row(value=None, hdrs=full_headers(), offset=3),                      # value NULL
    ]
    out = {r["offset"]: r for r in transform(spark, rows).collect()}
    assert [out[i]["sha256_valid"] for i in range(4)] == [True, False, False, False]
    assert out[2]["content_sha256"] is None and out[3]["value_sha256"] is None


def test_missing_headers_do_not_drop_message(spark):
    rows = [kafka_row(hdrs=None, offset=0), kafka_row(hdrs=[], offset=1)]
    out = transform(spark, rows).orderBy("offset").collect()
    assert len(out) == 2
    for r in out:
        assert all(r[c] is None for c in (*rm.STRING_HEADERS, *rm.TIMESTAMP_HEADERS, *rm.INT_HEADERS))
        assert r["sha256_valid"] is False
        assert r["collected_date"] == date(2026, 11, 27)  # kafka_timestamp'e düşer
        assert bytes(r["value"]) == BODY


def test_invalid_header_values_become_null_without_failing(spark):
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"  # Spark 4 varsayılanı; geçersiz cast normalde hata verir
    hdrs = full_headers(http_status="iki yüz", ttl="", record_count="1.5", collected_at="26/11/2026",
                        source_last_updated="yok")
    row = transform(spark, [kafka_row(hdrs=hdrs)]).collect()[0]
    assert (row["http_status"], row["ttl"], row["record_count"]) == (None, None, None)
    assert row["collected_at"] is None and row["source_last_updated"] is None
    assert row["collected_date"] == date(2026, 11, 27)


def test_both_timestamps_missing_keeps_message_with_null_date(spark):
    out = transform(spark, [kafka_row(hdrs=None, ts=None)]).collect()
    assert len(out) == 1 and out[0]["collected_date"] is None


def test_non_utf8_value_bytes_preserved(spark):
    body = b"\xff\xfe\x00{\"bozuk\": true}\x80"
    row = transform(spark, [kafka_row(value=body, hdrs=full_headers(body=body))]).collect()[0]
    assert bytes(row["value"]) == body and row["sha256_valid"] is True


def test_duplicates_are_kept_and_first_duplicate_header_wins(spark):
    hdrs = full_headers() + [("collection_id", b"cid-ikinci")]
    rows = [kafka_row(hdrs=hdrs, offset=0), kafka_row(hdrs=hdrs, offset=1)]  # aynı collection_id (replay gibi)
    out = transform(spark, rows).collect()
    assert len(out) == 2 and {r["collection_id"] for r in out} == {"cid-1"}


def test_feed_defaults_match_settings():
    settings = load_settings()
    assert {f.feed_name: f.topic for f in rm.FEEDS} == dict(settings.kafka.topics)
    for feed in rm.FEEDS:
        assert feed.output_subdir == f"data/processed/raw_messages/{feed.feed_name}"
        assert feed.checkpoint_subdir == f"checkpoint/raw_messages_{feed.feed_name}"
        assert feed.output_subdir.startswith(settings.paths["processed"].relative_to(
            settings.paths["processed"].parents[1]).as_posix())
    assert rm.SPARK_CONF["spark.sql.parquet.compression.codec"] == "zstd"
    assert rm.SPARK_CONF["spark.sql.parquet.outputTimestampType"] == "TIMESTAMP_MICROS"
    assert rm.SPARK_CONF["spark.sql.session.timeZone"] == "UTC"
