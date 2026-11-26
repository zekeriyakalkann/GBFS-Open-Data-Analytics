"""Spark 4.2.0 ortamı için salt okunur Kafka smoke test'i.

Çalıştırma (proje kökünde, Windows PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /opt/gbfs/docker/spark/kafka_smoke_test.py

Ne yapar:
  - SparkSession açar; Spark, Java, Scala, Python ve PySpark sürümlerini yazdırır.
  - Kafka connector JAR'larının yüklendiğini kontrol eder.
  - İki raw topic'i Structured Streaming Kafka source ile okur
    (kafka:29092, startingOffsets=earliest, includeHeaders=true, trigger availableNow) ve konsola yazar.
  - Header'ları, value SHA-256 / content_sha256 eşleşmesini ve proje dizini erişimini kontrol eder.

Ne yapmaz: Kafka'ya yazmaz, offset commit etmez, veri dönüştürmez, Parquet üretmez.
Checkpoint container içindeki geçici /tmp klasöründedir ve sonunda silinir. data/processed ve
checkpoint dizinlerine yalnızca yazılabilirlik için geçici bir dosya yazılıp hemen silinir.
"""

from __future__ import annotations

import os
import platform
import shutil
import sys
import tempfile
import uuid

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BOOTSTRAP = "kafka:29092"
TOPICS = ["gbfs.station_information.raw", "gbfs.station_status.raw"]
PROJECT = "/opt/gbfs"
EXPECTED_HEADERS = {"collection_id", "system_id", "feed_name", "feed_url", "gbfs_version", "language",
                    "collected_at", "http_status", "source_last_updated", "ttl", "record_count",
                    "raw_file", "content_sha256"}
EXPECTED_JARS = ("spark-sql-kafka-0-10_2.13-4.2.0.jar", "spark-token-provider-kafka-0-10_2.13-4.2.0.jar",
                 "kafka-clients-3.9.2.jar", "commons-pool2-2.13.1.jar")

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, info: str = "") -> None:
    results.append((name, ok, info))
    print(f"[{'OK  ' if ok else 'HATA'}] {name}" + (f" — {info}" if info else ""), flush=True)


def project_access() -> None:
    settings = open(f"{PROJECT}/config/settings.yaml", encoding="utf-8").read()
    check("proje dizini okunabiliyor (config/settings.yaml)", all(t in settings for t in TOPICS),
          "topic adları settings.yaml'da")
    raw_files = sum(len(files) for _, _, files in os.walk(f"{PROJECT}/data/raw"))
    check("data/raw okunabiliyor", raw_files > 0, f"{raw_files} dosya")
    try:
        open(f"{PROJECT}/.ro_probe", "w").close()
        os.remove(f"{PROJECT}/.ro_probe")
        check("proje kökü salt okunur", False, "yazılabildi")
    except OSError as exc:
        check("proje kökü salt okunur", True, type(exc).__name__)
    for sub in ("data/processed", "checkpoint"):
        probe = f"{PROJECT}/{sub}/.write_probe_{uuid.uuid4().hex}"
        try:
            with open(probe, "w") as fh:
                fh.write("ok")
            os.replace(probe, probe + ".renamed")  # checkpoint'in kullandığı atomik rename
            os.remove(probe + ".renamed")
            check(f"{sub} yazılabilir (yaz + rename + sil, uid {os.getuid()})", True)
        except OSError as exc:
            check(f"{sub} yazılabilir", False, f"{type(exc).__name__}: {exc}")


def read_topic(spark: SparkSession, topic: str) -> list:
    rows: list = []
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", BOOTSTRAP)
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .option("includeHeaders", "true")
          .load())
    view = df.select(
        "topic", "partition", "offset", "timestamp",
        F.col("key").cast("string").alias("key"),
        F.length("value").alias("value_bytes"),
        F.sha2("value", 256).alias("value_sha256"),
        F.map_from_entries(F.transform("headers", lambda h: F.struct(h["key"], h["value"].cast("string"))))
        .alias("headers"),
    )

    def on_batch(batch_df, batch_id):
        print(f"\n--- {topic} | mikro-batch {batch_id} ---", flush=True)
        batch_df.select(
            "topic", "partition", "offset", "timestamp", "key", "value_bytes",
            F.col("headers")["collection_id"].alias("collection_id"),
            F.col("headers")["collected_at"].alias("collected_at"),
            (F.col("headers")["content_sha256"] == F.col("value_sha256")).alias("sha_ok"),
        ).orderBy("offset").show(50, truncate=False)
        rows.extend(batch_df.collect())

    checkpoint = tempfile.mkdtemp(prefix="gbfs-smoke-", dir="/tmp")
    try:
        query = (view.writeStream.foreachBatch(on_batch)
                 .option("checkpointLocation", checkpoint)
                 .trigger(availableNow=True)
                 .start())
        query.awaitTermination()
        if query.exception() is not None:
            raise RuntimeError(str(query.exception()))
    finally:
        shutil.rmtree(checkpoint, ignore_errors=True)
    return rows


def main() -> int:
    spark = SparkSession.builder.appName("gbfs-kafka-smoke-test").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark.sparkContext._jvm
    check("SparkSession başlatıldı", True, f"master={spark.sparkContext.master}")
    check("Spark 4.2.0", spark.version == "4.2.0", spark.version)
    check("PySpark 4.2.0", pyspark.__version__ == "4.2.0", pyspark.__version__)
    java = jvm.System.getProperty("java.version")
    check("Java 21", java.startswith("21."), f"{java} ({jvm.System.getProperty('java.vendor')})")
    check("Scala 2.13", jvm.scala.util.Properties.versionNumberString().startswith("2.13"),
          jvm.scala.util.Properties.versionNumberString())
    check("Python 3.10", platform.python_version().startswith("3.10"), platform.python_version())
    check("driver belleği", spark.conf.get("spark.driver.memory") == "1536m", spark.conf.get("spark.driver.memory"))
    # --packages ile çözülen JAR'lar spark.jars ayarında virgülle listelenir
    jars = sorted(os.path.basename(j) for j in spark.sparkContext.getConf().get("spark.jars", "").split(",") if j)
    check("Kafka connector ve bağımlılıkları yüklendi", all(any(j.endswith(e) for j in jars) for e in EXPECTED_JARS),
          ", ".join(jars))

    project_access()

    all_ids = []
    for topic in TOPICS:
        rows = read_topic(spark, topic)
        offsets = sorted(r["offset"] for r in rows)
        check(f"{topic}: mesaj okundu", len(rows) > 0, f"{len(rows)} mesaj, offset {offsets[:1]}…{offsets[-1:]}")
        check(f"{topic}: topic/partition bilgisi", {r["topic"] for r in rows} == {topic} and {r["partition"] for r in rows} == {0})
        names = set().union(*(set(r["headers"]) for r in rows)) if rows else set()
        check(f"{topic}: header'lar", names == EXPECTED_HEADERS, f"{len(names)} header")
        check(f"{topic}: value SHA-256 = content_sha256", all(r["headers"]["content_sha256"] == r["value_sha256"] for r in rows))
        check(f"{topic}: key = system_id header", all(r["key"] == r["headers"]["system_id"] for r in rows),
              ", ".join(sorted({r["key"] for r in rows})))
        all_ids += [r["headers"]["collection_id"] for r in rows]
    check("collection_id'ler benzersiz", len(all_ids) == len(set(all_ids)), f"{len(all_ids)} mesaj")

    spark.stop()
    failed = [n for n, ok, _ in results if not ok]
    print(f"\nSONUÇ: {len(results) - len(failed)}/{len(results)} kontrol geçti" + (f"; başarısız: {failed}" if failed else ""))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
