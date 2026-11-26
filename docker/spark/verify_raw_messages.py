"""Raw Message Layer doğrulaması: Parquet satırlarını kaynak Kafka mesajlarıyla birebir karşılaştırır (salt okunur).

Çalıştırma (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /opt/gbfs/docker/spark/verify_raw_messages.py

Kafka batch sorgusu ile okunur (earliest → latest); offset commit edilmez, hiçbir şey yazılmaz.
Karşılaştırma (topic, partition, offset) anahtarıyla yapılır: value baytları, key, timestamp ve header'lar.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT = "/opt/gbfs"
BOOTSTRAP = "kafka:29092"
FEEDS = {"station_information": "gbfs.station_information.raw", "station_status": "gbfs.station_status.raw"}
results: list[bool] = []


def check(name: str, ok: bool, info: str = "") -> None:
    results.append(bool(ok))
    print(f"[{'OK  ' if ok else 'HATA'}] {name}" + (f" — {info}" if info else ""), flush=True)


def main() -> int:
    spark = SparkSession.builder.appName("gbfs-verify-raw-messages") \
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    all_ids = []
    for feed, topic in FEEDS.items():
        path = f"{PROJECT}/data/processed/raw_messages/{feed}"
        parquet = spark.read.parquet(path)  # _spark_metadata günlüğündeki dosyalar
        kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
                 .option("subscribe", topic).option("startingOffsets", "earliest")
                 .option("endingOffsets", "latest").option("includeHeaders", "true").load())
        p, k = parquet.alias("p"), kafka.alias("k")
        n_parquet, n_kafka = parquet.count(), kafka.count()
        check(f"{feed}: satır sayısı = Kafka mesaj sayısı", n_parquet == n_kafka, f"Parquet {n_parquet}, Kafka {n_kafka}")
        key = ["topic", "partition", "offset"]
        check(f"{feed}: (topic, partition, offset) benzersiz", parquet.select(*key).distinct().count() == n_parquet)
        joined = p.join(k, on=key, how="full_outer")
        cmp = joined.select(
            *key,
            (F.col("p.value") == F.col("k.value")).alias("value_eq"),
            (F.sha2("p.value", 256) == F.sha2("k.value", 256)).alias("sha_eq"),
            (F.length("p.value") == F.length("k.value")).alias("len_eq"),
            (F.col("p.key") == F.col("k.key").cast("string")).alias("key_eq"),
            (F.col("p.kafka_timestamp") == F.col("k.timestamp")).alias("ts_eq"),
            (F.col("p.headers") == F.col("k.headers")).alias("headers_eq"),
            F.col("p.sha256_valid").alias("sha256_valid"),
            F.length("p.value").alias("bytes"),
        ).collect()
        for label, column in [("value baytları Kafka ile birebir aynı", "value_eq"),
                              ("value SHA-256 ve uzunluk Kafka ile aynı", "sha_eq"),
                              ("key korunmuş", "key_eq"), ("kafka_timestamp korunmuş", "ts_eq"),
                              ("headers dizisi birebir aynı", "headers_eq"), ("sha256_valid", "sha256_valid")]:
            good = sum(1 for r in cmp if r[column] is True and (column != "sha_eq" or r["len_eq"] is True))
            check(f"{feed}: {label}", good == len(cmp) == n_kafka, f"{good}/{len(cmp)}")
        check(f"{feed}: toplam value baytı", True, f"{sum(r['bytes'] or 0 for r in cmp):,} bayt")

        # header'dan çıkarılan kolonlar ham header değerleriyle aynı mı
        header_cols = ["collection_id", "system_id", "feed_name", "feed_url", "gbfs_version", "language",
                       "raw_file", "content_sha256", "http_status", "ttl", "record_count"]
        exploded = parquet.select("offset", F.explode("headers").alias("h")).select(
            "offset", F.col("h.key").alias("hk"), F.col("h.value").cast("string").alias("hv"))
        flat = parquet.select("offset", *[F.col(c).cast("string").alias(c) for c in header_cols],
                              F.date_format("collected_at", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("collected_at"),
                              F.date_format("source_last_updated", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("source_last_updated"))
        melted = flat.select("offset", F.explode(F.map_from_arrays(
            F.array(*[F.lit(c) for c in header_cols + ["collected_at", "source_last_updated"]]),
            F.array(*[F.col(c) for c in header_cols + ["collected_at", "source_last_updated"]]))).alias("hk", "cv"))
        mismatch = melted.join(exploded, ["offset", "hk"], "full_outer").where(
            ~F.coalesce(F.col("cv") == F.col("hv"), F.lit(False))).count()
        check(f"{feed}: 13 metadata kolonu = header değerleri", mismatch == 0, f"uyuşmayan {mismatch}")
        dates_ok = parquet.where(F.col("collected_date") != F.to_date("collected_at")).count() == 0
        check(f"{feed}: collected_date = UTC tarih(collected_at)", dates_ok,
              ", ".join(sorted({str(r[0]) for r in parquet.select("collected_date").distinct().collect()})))
        check(f"{feed}: feed_name header'ı = topic'in feed'i", parquet.where(F.col("feed_name") != feed).count() == 0)
        types = {f.name: f.dataType for f in parquet.schema.fields}
        check(f"{feed}: value BINARY, headers ARRAY<STRUCT<key,value BINARY>>",
              types["value"] == T.BinaryType() and types["headers"] == kafka.schema["headers"].dataType)
        all_ids += [r[0] for r in parquet.select("collection_id").collect()]
    check("collection_id'ler kaybolmamış ve benzersiz", len(all_ids) == len(set(all_ids)) and None not in all_ids,
          f"{len(all_ids)} kayıt, {len(set(all_ids))} benzersiz")
    spark.stop()
    print(f"SONUÇ: {sum(results)}/{len(results)} kontrol geçti")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
