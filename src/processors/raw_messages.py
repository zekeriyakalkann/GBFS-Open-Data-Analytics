"""Spark Raw Message Layer: Kafka raw topic'lerindeki mesajları değiştirmeden Parquet'e yazar (sözleşme 12).

Spark container'ında çalışır (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /opt/gbfs/src/processors/raw_messages.py

Her topic için bağımsız bir streaming query çalışır (trigger availableNow): yeni mesajları işler ve durur.
- Mesajlar silinmez, ayıklanmaz, değiştirilmez; value bayt bayt saklanır, mükerrerler korunur.
- Header'lardan metadata kolonları çıkarılır; eksik veya bozuk header NULL olur, mesajı engellemez.
- value_sha256 = sha2(value, 256); sha256_valid = (content_sha256 header'ı var ve eşleşiyor).
- collected_date = UTC tarih(collected_at header'ı, yoksa kafka_timestamp); bölümleme kolonu.

Bu modül yalnızca pyspark ve standart kütüphane kullanır (Spark imajında PyYAML yok). Topic ve dizin
varsayılanları config/settings.yaml ile aynıdır; tests/test_raw_messages.py bu uyumu doğrular.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

DEFAULT_PROJECT_ROOT = "/opt/gbfs"
DEFAULT_BOOTSTRAP_SERVERS = "kafka:29092"
# maxOffsetsPerTrigger: bir micro-batch'te işlenecek Kafka mesajı (offset) SAYISINI sınırlar.
# Veri boyutunu veya bellek kullanımını doğrudan sınırlamaz; bir bellek garantisi değildir.
# Producer'ın tek mesaj sınırı 5 MiB olduğundan (settings.yaml kafka.message_max_bytes, sözleşme 11.1)
# teorik üst sınır batch başına 300 × 5 MiB = 1500 MiB sıkıştırmasız value'dur; bu, 1536m driver
# belleğine sığacağı anlamına gelmez.
DEFAULT_MAX_OFFSETS_PER_TRIGGER = 300
HEADER_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSX"  # 2026-11-26T19:16:58.341472Z (sözleşme 11.1)

SPARK_CONF = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.parquet.compression.codec": "zstd",
    "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
}


@dataclass(frozen=True)
class RawFeed:
    feed_name: str
    topic: str

    @property
    def output_subdir(self) -> str:
        return f"data/processed/raw_messages/{self.feed_name}"

    @property
    def checkpoint_subdir(self) -> str:
        return f"checkpoint/raw_messages_{self.feed_name}"

    @property
    def query_name(self) -> str:
        return f"raw_messages_{self.feed_name}"


FEEDS: tuple[RawFeed, ...] = (
    RawFeed("station_information", "gbfs.station_information.raw"),
    RawFeed("station_status", "gbfs.station_status.raw"),
)

STRING_HEADERS = ("collection_id", "system_id", "feed_name", "feed_url", "gbfs_version", "language",
                  "raw_file", "content_sha256")
TIMESTAMP_HEADERS = ("collected_at", "source_last_updated")
INT_HEADERS = ("http_status", "ttl", "record_count")

# Parquet kolon sırası (sözleşme 12.2)
RAW_COLUMNS = (
    "topic", "partition", "offset", "kafka_timestamp", "key", "value", "headers",
    *STRING_HEADERS, *TIMESTAMP_HEADERS, *INT_HEADERS,
    "value_sha256", "sha256_valid", "collected_date",
)


def header_value(name: str) -> Column:
    """Adı verilen ilk header'ın değeri (UTF-8 metin); header yoksa NULL. ANSI modunda da hata vermez."""
    matches = F.filter("headers", lambda h: h["key"] == F.lit(name))
    return F.try_element_at(matches, F.lit(1))["value"].cast("string")


def build_raw_frame(kafka_df: DataFrame) -> DataFrame:
    """Kafka source satırlarını Raw Message Layer şemasına getirir. Satır eklemez, silmez, değiştirmez."""
    df = kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key"),
        F.col("value"),
        F.col("headers"),
    )
    df = df.withColumns({name: header_value(name) for name in STRING_HEADERS})
    df = df.withColumns({name: F.try_to_timestamp(header_value(name), F.lit(HEADER_TIMESTAMP_FORMAT))
                         for name in TIMESTAMP_HEADERS})
    df = df.withColumns({name: header_value(name).try_cast("int") for name in INT_HEADERS})
    df = df.withColumn("value_sha256", F.sha2(F.col("value"), 256))
    df = df.withColumn("sha256_valid", F.coalesce(F.col("content_sha256") == F.col("value_sha256"), F.lit(False)))
    df = df.withColumn("collected_date", F.to_date(F.coalesce(F.col("collected_at"), F.col("kafka_timestamp"))))
    return df.select(*RAW_COLUMNS)


def start_raw_query(spark: SparkSession, feed: RawFeed, project_root: str, bootstrap_servers: str,
                    max_offsets_per_trigger: int | None):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap_servers)
              .option("subscribe", feed.topic)
              .option("startingOffsets", "earliest")   # yalnızca checkpoint yokken; sonra checkpoint'ten devam
              .option("includeHeaders", "true")
              .option("failOnDataLoss", "true"))
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    # coalesce(1): topic'ler tek partition'lı ve batch başına veri birkaç MB; bir batch = tarih başına tek dosya.
    raw = build_raw_frame(reader.load()).coalesce(1)
    return (raw.writeStream
            .queryName(feed.query_name)
            .format("parquet")
            .option("path", f"{project_root}/{feed.output_subdir}")
            .option("checkpointLocation", f"{project_root}/{feed.checkpoint_subdir}")
            .option("compression", "zstd")
            .partitionBy("collected_date")
            .outputMode("append")
            .trigger(availableNow=True)
            .start())


def create_spark(app_name: str = "gbfs-raw-messages") -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    for key, value in SPARK_CONF.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kafka raw topic'lerini Raw Message Layer Parquet'ine yazar.")
    parser.add_argument("--project-root", default=DEFAULT_PROJECT_ROOT)
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--feeds", nargs="+", choices=[f.feed_name for f in FEEDS], default=[f.feed_name for f in FEEDS])
    parser.add_argument("--max-offsets-per-trigger", type=int, default=DEFAULT_MAX_OFFSETS_PER_TRIGGER)
    args = parser.parse_args(argv)

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    feeds = [f for f in FEEDS if f.feed_name in args.feeds]
    queries = [(feed, start_raw_query(spark, feed, args.project_root, args.bootstrap_servers,
                                      args.max_offsets_per_trigger)) for feed in feeds]
    failed = False
    for feed, query in queries:
        query.awaitTermination()
        progress = query.recentProgress
        rows = sum(int(p.get("numInputRows", 0)) for p in progress)
        batches = [p["batchId"] for p in progress if int(p.get("numInputRows", 0)) > 0]
        end_offsets = progress[-1]["sources"][0].get("endOffset") if progress else None
        status = "OK" if query.exception() is None else f"HATA: {query.exception()}"
        failed |= query.exception() is not None
        print(f"[raw_messages] {feed.topic}: {status} | yeni mesaj {rows} | veri içeren batch {batches} | "
              f"son offset {end_offsets} -> {args.project_root}/{feed.output_subdir}", flush=True)
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
