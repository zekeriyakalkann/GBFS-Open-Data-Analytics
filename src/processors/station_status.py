"""Station Status işlenmiş katmanı: Raw Message Layer → Spark Structured Streaming → Parquet (sözleşme 14).

Spark container'ında, Raw Message Layer çalıştırıldıktan SONRA çalıştırılır (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        /opt/gbfs/src/processors/station_status.py

Girdi:      data/processed/raw_messages/station_status/   (file source; yalnızca _spark_metadata günlüğündeki dosyalar)
Çıktı:      data/processed/station_status/collected_date=YYYY-MM-DD/batch-NNNNNN.zstd.parquet
Checkpoint: checkpoint/station_status/
Geçici:     data/processed/_staging/station_status/batch-NNNNNN/   (yalnızca bir batch yazılırken var)

Mimari Station Information katmanıyla aynıdır (sözleşme 13). Şu bileşenler station_information.py'den
değiştirilmeden kullanılır: mesaj doğrulaması (parse_messages), dedup planı (plan_batch, SnapshotConflictError),
dosya taşıma ve checkpoint/çıktı korumaları, VARIANT tip yardımcıları. Bu modüle özgü olan kısım istasyon
doğrulaması, last_reported dönüşümü, kalite bayrağı ve çıktı şemasıdır.

- Boolean: yalnızca JSON true/false ile JSON tamsayısı 1/0 (sözleşme 6.2 kural 5). "true", "1", 2, 1.0 reddedilir.
- Sayaçlar: JSON tamsayısı, negatif olmayan, INTEGER'a sığan. num_docks_available opsiyoneldir (yoksa NULL).
- last_reported: JSON tamsayısı (POSIX sn). Birim dönüşümü yapılmaz. Spark TIMESTAMP aralığının dışındaysa
  (ör. milisaniye/mikrosaniye birimi) istasyon reddedilir; aralık içindeki anormal değerler ANOMALOUS olarak
  korunur. Yaş = source_last_updated − last_reported_raw (sözleşme 4, 8.2; kullanıcı kararı 27.11.2026).

Bu modül yalnızca pyspark ve standart kütüphane kullanır. Kalite eşikleri config/settings.yaml → quality ile
aynıdır (container'da PyYAML yok); tests/test_station_status.py bu uyumu doğrular.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Callable, Iterable

if __package__ in (None, ""):  # spark-submit dosyayı doğrudan çalıştırır: proje kökü import yoluna eklenir
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from pyspark.sql import Column, DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.processors import station_information as si  # noqa: E402

INPUT_SUBDIR = "data/processed/raw_messages/station_status"
OUTPUT_SUBDIR = "data/processed/station_status"
STAGING_SUBDIR = "data/processed/_staging/station_status"
CHECKPOINT_SUBDIR = "checkpoint/station_status"
QUERY_NAME = "station_status"

# Sözleşme 8.2 kalite eşikleri; config/settings.yaml → quality ile aynı olmalı.
MIN_VALID_EPOCH = 946684800        # 2000-01-01T00:00:00Z
FUTURE_TOLERANCE_SEC = 300
STALE_AFTER_SEC = 86400            # 24 saat
QUALITY_VALUES = ("OK", "STALE", "ANOMALOUS")

COUNTER_FIELDS = ("num_bikes_available", "num_docks_available")
REQUIRED_COUNTERS = ("num_bikes_available",)
BOOLEAN_FIELDS = ("is_installed", "is_renting", "is_returning")

PROCESSED_SCHEMA = T.StructType([
    T.StructField("system_id", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("collection_id", T.StringType()),
    T.StructField("num_bikes_available", T.IntegerType()),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("is_installed", T.BooleanType()),
    T.StructField("is_renting", T.BooleanType()),
    T.StructField("is_returning", T.BooleanType()),
    T.StructField("last_reported_raw", T.LongType()),
    T.StructField("last_reported", T.TimestampType()),
    T.StructField("last_reported_age_sec", T.LongType()),
    T.StructField("last_reported_quality", T.StringType()),
    T.StructField("source_last_updated", T.TimestampType()),
    T.StructField("collected_at", T.TimestampType()),
    T.StructField("collected_date", T.DateType()),
])
PROCESSED_COLUMNS = tuple(f.name for f in PROCESSED_SCHEMA.fields)
REQUIRED_COLUMNS = tuple(c for c in PROCESSED_COLUMNS if c != "num_docks_available")

STATION_REJECT_REASONS = (
    "invalid_type_station",
    "missing_station_id", "invalid_type_station_id",
    "missing_num_bikes_available", "invalid_type_num_bikes_available", "negative_num_bikes_available",
    "invalid_type_num_docks_available", "negative_num_docks_available",
    *[f"{kind}_{name}" for name in BOOLEAN_FIELDS for kind in ("missing", "invalid_type", "invalid_value")],
    "missing_last_reported", "invalid_type_last_reported", "last_reported_out_of_range",
)


@dataclass(frozen=True)
class Paths(si.Paths):
    """Station Information ile aynı arayüz; Station Status dizinleri."""

    @property
    def input_dir(self) -> str:
        return self._join(INPUT_SUBDIR)

    @property
    def output_dir(self) -> str:
        return self._join(OUTPUT_SUBDIR)

    @property
    def staging_root(self) -> str:
        return self._join(STAGING_SUBDIR)

    @property
    def checkpoint_dir(self) -> str:
        return self._join(CHECKPOINT_SUBDIR)


# --------------------------------------------------------------------------------------------------
# İstasyon düzeyi
# --------------------------------------------------------------------------------------------------

def _counter_rules(name: str, fv: Column, value: Column, required: bool) -> list[tuple[Column, str]]:
    present = ~si._missing(fv)
    rules = [(si._missing(fv), f"missing_{name}")] if required else []
    return rules + [
        # JSON tamsayısı ve INTEGER'a sığıyor; 3.0 DECIMAL(2,0), true BOOLEAN, "3" STRING olur.
        (present & ~(si._is_integer(fv) & (value <= si.INT_MAX)), f"invalid_type_{name}"),
        (present & (value < 0), f"negative_{name}"),
    ]


def _boolean_rules(name: str, fv: Column) -> list[tuple[Column, str]]:
    t = si._vtype(fv)
    as_int = F.try_variant_get(fv, "$", "bigint")
    return [
        (si._missing(fv), f"missing_{name}"),
        (~((t == F.lit("BOOLEAN")) | (t == F.lit("BIGINT"))), f"invalid_type_{name}"),   # "true", "1", 1.0
        ((t == F.lit("BIGINT")) & ~as_int.isin(0, 1), f"invalid_value_{name}"),        # 2, -1
    ]


def _boolean_value(fv: Column) -> Column:
    """JSON true/false olduğu gibi; JSON tamsayısı 1 → true, 0 → false. Kurallardan geçmiş değerler için."""
    return F.when(si._vtype(fv) == F.lit("BOOLEAN"), F.try_variant_get(fv, "$", "boolean")) \
        .otherwise(F.try_variant_get(fv, "$", "bigint") == F.lit(1))


def quality_flag(raw: Column, source_epoch: Column, age: Column) -> Column:
    """Sözleşme 8.2: ANOMALOUS, sonra STALE, sonra OK. Eşikler sözleşmenin varsayılanlarıdır."""
    return (F.when((raw < MIN_VALID_EPOCH) | (raw > source_epoch + FUTURE_TOLERANCE_SEC), F.lit("ANOMALOUS"))
            .when(age > STALE_AFTER_SEC, F.lit("STALE"))
            .otherwise(F.lit("OK")))


def build_station_frame(raw: DataFrame) -> DataFrame:
    """Mesaj doğrulamasını geçmiş ham SS mesajlarını istasyon satırlarına açar ve her satırı doğrular.

    Çıktı: PROCESSED_COLUMNS + station_index + reject_reason. Geçerli satırda reject_reason NULL'dır;
    geçersiz satırda değer kolonları NULL'dır.
    """
    df = raw.select("system_id", "collection_id", "collected_at",
                    F.try_parse_json(F.col("value").cast("string")).alias("_v"))
    df = df.select(
        "system_id", "collection_id", "collected_at",
        F.try_variant_get("_v", "$.last_updated", "bigint").alias("_source_epoch"),
        F.posexplode(F.try_variant_get("_v", "$.data.stations", "array<variant>")).alias("station_index", "_s"),
    )
    s = F.col("_s")
    fv = {name: si._field(s, name) for name in ("station_id", *COUNTER_FIELDS, *BOOLEAN_FIELDS, "last_reported")}
    counters = {name: F.try_variant_get(fv[name], "$", "bigint") for name in COUNTER_FIELDS}
    reported = F.try_variant_get(fv["last_reported"], "$", "bigint")
    rules = [
        (~F.coalesce(si._vtype(s).startswith("OBJECT"), F.lit(False)), "invalid_type_station"),
        (si._missing(fv["station_id"]), "missing_station_id"),
        (~si._is_string(fv["station_id"]), "invalid_type_station_id"),
    ]
    for name in COUNTER_FIELDS:
        rules += _counter_rules(name, fv[name], counters[name], required=name in REQUIRED_COUNTERS)
    for name in BOOLEAN_FIELDS:
        rules += _boolean_rules(name, fv[name])
    rules += [
        (si._missing(fv["last_reported"]), "missing_last_reported"),
        (~si._is_integer(fv["last_reported"]), "invalid_type_last_reported"),           # 1.79e9, "…", 1.0
        (~reported.between(si.MIN_EPOCH_SECONDS, si.MAX_EPOCH_SECONDS), "last_reported_out_of_range"),
    ]
    reason = si._first_reason(*rules)
    valid = reason.isNull()
    source_epoch = F.col("_source_epoch")
    age = source_epoch - reported                                     # sözleşme 4: source_last_updated − raw
    return df.select(
        "system_id",
        F.when(valid, F.try_variant_get(fv["station_id"], "$", "string")).alias("station_id"),
        "collection_id",
        *[F.when(valid & ~si._missing(fv[name]), counters[name].try_cast("int")).alias(name)
          for name in COUNTER_FIELDS],
        *[F.when(valid, _boolean_value(fv[name])).alias(name) for name in BOOLEAN_FIELDS],
        F.when(valid, reported).alias("last_reported_raw"),
        F.when(valid, F.timestamp_seconds(reported)).alias("last_reported"),
        F.when(valid, age).alias("last_reported_age_sec"),
        F.when(valid, quality_flag(reported, source_epoch, age)).alias("last_reported_quality"),
        F.timestamp_seconds(source_epoch).alias("source_last_updated"),
        "collected_at",
        F.to_date("collected_at").alias("collected_date"),   # oturum saat dilimi UTC
        "station_index",
        reason.alias("reject_reason"),
    )


def processed_rows(stations: DataFrame) -> DataFrame:
    """Geçerli istasyon satırları, PROCESSED_SCHEMA sırasıyla."""
    return stations.where(F.col("reject_reason").isNull()).select(*PROCESSED_COLUMNS)


# --------------------------------------------------------------------------------------------------
# Batch işleme
# --------------------------------------------------------------------------------------------------

@dataclass
class BatchSummary(si.BatchSummary):
    quality: dict[str, Counter] = field(default_factory=dict)   # collection_id → kalite dağılımı

    def lines(self) -> list[str]:
        out = super().lines()
        for s in self.snapshots:
            q = self.quality.get(s.message.collection_id, Counter())
            out.insert(-1, f"  kalite {s.message.system_id} collection_id={s.message.collection_id}: "
                           + ", ".join(f"{k} {q.get(k, 0)}" for k in QUALITY_VALUES))
        return out


def load_written_snapshots(spark: SparkSession, paths: Paths, before_batch: int,
                           keys: Iterable[si.SnapshotKey]) -> dict[si.SnapshotKey, frozenset[str]]:
    """Bu batch'teki anahtarlardan önceki batch'lerde yazılmış olanlar ve içerik SHA-256'ları (sözleşme 13.5 ile
    aynı yöntem: anahtar ve collection_id işlenmiş katmandan, içerik özeti Raw Message Layer'daki value_sha256'dan).

    plan_batch yalnızca batch'teki anahtarlara bakar; bu yüzden sonuç bu anahtarlarla sınırlıdır. Bir anahtarın
    bütün yazılmış kopyaları ve onların bütün ham SHA'ları okunur (tarih veya bölüm budaması yoktur).
    Anahtar yoksa hiçbir şey okunmaz.
    """
    keys = sorted(set(keys))
    if not keys:
        return {}
    written_df = (spark.read.schema(PROCESSED_SCHEMA).parquet(paths.output_dir)
                  .select("system_id", "source_last_updated", "collection_id",
                          F.regexp_extract(F.col("_metadata.file_name"), si.BATCH_FILE_PATTERN.pattern, 1)
                          .cast("int").alias("batch_id")))
    return _written_for_keys(spark, written_df, lambda: spark.read.schema(si.RAW_SCHEMA).parquet(paths.input_dir),
                             before_batch, keys)


def _written_for_keys(spark: SparkSession, written_df: DataFrame, read_raw: Callable[[], DataFrame],
                      before_batch: int, keys: list[si.SnapshotKey]) -> dict[si.SnapshotKey, frozenset[str]]:
    """load_written_snapshots'ın sorgu kısmı. written_df: (system_id, source_last_updated, collection_id, batch_id);
    read_raw: Raw Message Layer'ı okuyan fonksiyon (yalnızca gerekirse çağrılır; dosya listelemesi dahil).

    Küçük taraflar (batch anahtarları, eşleşen collection_id'ler) broadcast edilir; geçmiş veri broadcast edilmez.
    Büyük isin() literal listesi kullanılmaz. Ham SHA sorgusu yalnızca eşleşen yazılmış anahtar varsa çalışır.
    """
    key_df = spark.createDataFrame(keys, "system_id string, source_last_updated timestamp")
    written = (written_df.where(F.col("batch_id") < before_batch)
               .join(F.broadcast(key_df), ["system_id", "source_last_updated"])
               .select("system_id", "source_last_updated", "collection_id").distinct().collect())
    if not written:
        return {}
    collection_ids = sorted({r["collection_id"] for r in written})
    cid_df = spark.createDataFrame([(cid,) for cid in collection_ids], "collection_id string")
    raw = (read_raw().where(F.col("sha256_valid"))
           .join(F.broadcast(cid_df), "collection_id")
           .select("collection_id", "value_sha256").distinct().collect())
    sha_by_cid: dict[str, set[str]] = defaultdict(set)
    for r in raw:
        sha_by_cid[r["collection_id"]].add(r["value_sha256"])
    missing = [cid for cid in collection_ids if cid not in sha_by_cid]
    if missing:
        raise si.OutputStateError(f"İşlenmiş katmandaki collection_id'ler Raw Message Layer'da yok: {missing}")
    result: dict[si.SnapshotKey, set[str]] = defaultdict(set)
    for r in written:
        result[(r["system_id"], r["source_last_updated"])] |= sha_by_cid[r["collection_id"]]
    return {key: frozenset(shas) for key, shas in result.items()}


class StationStatusBatchWriter:
    """foreachBatch fonksiyonu. Akış StationInformationBatchWriter ile aynıdır (sözleşme 13.5, 13.6)."""

    def __init__(self, paths: Paths, log: Callable[[str], None] | None = None) -> None:
        self.paths = paths
        self.log = log or (lambda line: print(f"[station_status] {line}", flush=True))
        self.summaries: list[BatchSummary] = []

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        paths = self.paths
        existing = si.list_output_files(paths.output_dir)
        leftovers = si.leftover_files(existing, batch_id)
        messages = [si.MessageInfo(**row.asDict()) for row in si.parse_messages(batch_df).collect()]
        keys = {m.key for m in messages if m.reject_reason is None}       # plan_batch'in baktığı anahtarlar
        written = (load_written_snapshots(spark, paths, batch_id, keys)
                   if keys and any(f.batch_id < batch_id for f in existing) else {})
        plan = si.plan_batch(messages, written)
        if plan.conflicts:
            for conflict in plan.conflicts:
                self.log(f"batch {batch_id}: VERİ TUTARSIZLIĞI {conflict.describe()}")
            raise si.SnapshotConflictError(plan.conflicts)

        snapshots: list[si.SnapshotResult] = []
        quality: dict[str, Counter] = {}
        files: list[str] = []
        if plan.selected:
            selected = spark.createDataFrame([(m.topic, m.partition, m.offset) for m in plan.selected],
                                             "topic string, partition int, offset long")
            stations = build_station_frame(
                batch_df.join(F.broadcast(selected), ["topic", "partition", "offset"])).persist()
            try:
                counts: dict[str, Counter] = defaultdict(Counter)
                quality = defaultdict(Counter)
                for row in stations.groupBy("collection_id", "reject_reason", "last_reported_quality").count().collect():
                    counts[row["collection_id"]][row["reject_reason"]] += row["count"]
                    if row["reject_reason"] is None:
                        quality[row["collection_id"]][row["last_reported_quality"]] += row["count"]
                for m in plan.selected:
                    c = counts.get(m.collection_id, Counter())
                    snapshots.append(si.SnapshotResult(m, c.pop(None, 0), c))
                staging = paths.staging_dir(batch_id)
                si.remove_staging(staging, paths.processed_root)
                if sum(s.valid for s in snapshots):
                    (stations.where(F.col("reject_reason").isNull())
                     .select(*PROCESSED_COLUMNS, "station_index")
                     .coalesce(1)
                     .sortWithinPartitions("collected_date", "system_id", "source_last_updated", "station_index")
                     .select(*PROCESSED_COLUMNS)
                     .write.mode("overwrite").option("compression", "zstd")
                     .partitionBy("collected_date").parquet(staging))
                    files = si.publish_staged_files(staging, paths.output_dir, batch_id)
                si.remove_staging(staging, paths.processed_root)
            finally:
                stations.unpersist()

        not_replaced = [f.relative_path for f in leftovers if f.relative_path not in files]
        if not_replaced:
            raise si.OutputStateError(f"Batch {batch_id}'in önceki denemesinden kalan dosyalar bu denemede "
                                      f"üretilmedi: {not_replaced}")
        summary = BatchSummary(batch_id, len(messages), plan, snapshots, files,
                               [f.relative_path for f in leftovers], dict(quality))
        self.summaries.append(summary)
        for line in summary.lines():
            self.log(line)


def start_query(spark: SparkSession, paths: Paths, writer: StationStatusBatchWriter,
                max_files_per_trigger: int | None):
    reader = spark.readStream.schema(si.RAW_SCHEMA).option("maxFileAge", si.SOURCE_MAX_FILE_AGE)
    if max_files_per_trigger:
        reader = reader.option("maxFilesPerTrigger", str(max_files_per_trigger))
    return (reader.parquet(paths.input_dir)
            .writeStream
            .queryName(QUERY_NAME)
            .foreachBatch(writer)
            .option("checkpointLocation", paths.checkpoint_dir)
            .trigger(availableNow=True)
            .start())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Raw Message Layer'daki Station Status mesajlarını işlenmiş "
                                                 "Parquet katmanına dönüştürür.")
    parser.add_argument("--project-root", default=si.DEFAULT_PROJECT_ROOT)
    parser.add_argument("--max-files-per-trigger", type=int, default=si.DEFAULT_MAX_FILES_PER_TRIGGER)
    args = parser.parse_args(argv)

    paths = Paths(args.project_root)
    si.preflight(paths)
    spark = si.create_spark("gbfs-station-status")
    spark.sparkContext.setLogLevel("WARN")
    writer = StationStatusBatchWriter(paths)
    query = start_query(spark, paths, writer, args.max_files_per_trigger)
    error = None
    try:
        query.awaitTermination()
    except Exception as exc:  # StreamingQueryException: SnapshotConflictError, OutputStateError vb.
        error = exc
    error = error or query.exception()
    messages = sum(s.messages for s in writer.summaries)
    rejected_messages = sum(len(s.plan.rejected_messages) for s in writer.summaries)
    snapshots = sum(len(s.plan.selected) for s in writer.summaries)
    duplicates = sum(len(s.plan.duplicates_in_batch) + len(s.plan.duplicates_of_written) for s in writer.summaries)
    rows = sum(s.rows_written for s in writer.summaries)
    rejected: Counter = Counter()
    quality: Counter = Counter()
    for s in writer.summaries:
        rejected.update(s.rows_rejected)
        for q in s.quality.values():
            quality.update(q)
    status = "OK" if error is None else f"HATA: {error}"
    print(f"[station_status] {status} | batch {[s.batch_id for s in writer.summaries]} | mesaj {messages} "
          f"(geçersiz {rejected_messages}) | yeni snapshot {snapshots} | mükerrer {duplicates} | "
          f"istasyon yazılan {rows}, reddedilen {sum(rejected.values())} {dict(rejected) or ''} | "
          f"kalite {dict(quality) or '-'} -> {paths.output_dir}", flush=True)
    spark.stop()
    return 1 if error is not None else 0


if __name__ == "__main__":
    sys.exit(main())
