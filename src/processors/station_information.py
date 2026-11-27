"""Station Information işlenmiş katmanı: Raw Message Layer → Spark Structured Streaming → Parquet (sözleşme 13).

Spark container'ında, Raw Message Layer çalıştırıldıktan SONRA çalıştırılır (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        /opt/gbfs/src/processors/station_information.py

Girdi:      data/processed/raw_messages/station_information/   (file source; yalnızca _spark_metadata günlüğündeki dosyalar)
Çıktı:      data/processed/station_information/collected_date=YYYY-MM-DD/batch-NNNNNN.zstd.parquet
Checkpoint: checkpoint/station_information/
Geçici:     data/processed/_staging/station_information/batch-NNNNNN/   (yalnızca bir batch yazılırken var)

Trigger availableNow: yeni ham dosyaları işler ve durur. Her micro-batch foreachBatch ile işlenir:
1. Mesaj doğrulama: sha256_valid, system_id, collection_id, collected_at, JSON, last_updated, data.stations.
   Geçersiz mesaj işlenmiş katmana girmez; sayısı ve nedeni raporlanır. Ham katmanda olduğu gibi kalır.
2. Snapshot dedup, anahtar (system_id, source_last_updated). Watermark kullanılmaz, eski kayıt elenmez.
   - Aynı anahtar, aynı içerik (value_sha256): tek snapshot yazılır. Seçim deterministiktir: en erken
     collected_at, eşitlikte collection_id, sonra (partition, offset). Daha önceki bir batch'te yazılmış
     anahtarın kopyası yazılmaz.
   - Aynı anahtar, farklı içerik: veri tutarsızlığıdır. SnapshotConflictError ile query durur; o batch'ten
     hiçbir şey yazılmaz, checkpoint ilerlemez. Karantina mekanizması yoktur (sözleşme 13.5).
3. İstasyon doğrulama: JSON tipleri VARIANT ile açıkça kontrol edilir; tip tahmini ve sessiz dönüşüm yoktur.
   Geçersiz istasyon yazılmaz; sayısı ve nedeni snapshot bazında raporlanır.
4. Idempotent yazım: geçerli satırlar staging dizinine Spark ile yazılır (ZSTD, TIMESTAMP_MICROS), sonra
   aynı mount içinde os.replace ile batch id'li sabit dosya adına taşınır. Yarıda kalan bir batch yeniden
   çalıştığında aynı adlı dosyalar aynı içerikle değiştirilir.

Bu modül yalnızca pyspark ve standart kütüphane kullanır (Spark imajında PyYAML, pandas ve pyarrow yok). Sabitler
config/ ile ve raw_messages.py şemasıyla aynıdır; tests/test_station_information.py bu uyumu doğrular.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Callable, Iterable, Mapping

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

DEFAULT_PROJECT_ROOT = "/opt/gbfs"
INPUT_SUBDIR = "data/processed/raw_messages/station_information"
OUTPUT_SUBDIR = "data/processed/station_information"
STAGING_SUBDIR = "data/processed/_staging/station_information"
CHECKPOINT_SUBDIR = "checkpoint/station_information"
QUERY_NAME = "station_information"
SYSTEM_IDS = ("citi_bike", "docomo_tokyo", "bicing")   # sözleşme 1 ve 3; config/sources.yaml ile aynı
# Bir micro-batch en fazla bu kadar ham Parquet dosyası alır. Ham katmanda bir dosya en fazla 300 mesajdır
# (raw_messages.py maxOffsetsPerTrigger); bu bir bellek garantisi değildir.
DEFAULT_MAX_FILES_PER_TRIGGER = 1
# File source, en yeni dosyadan maxFileAge (varsayılan 7 gün) daha eski görünen yeni dosyaları sessizce
# atlar. Eski kayıtlar elenmesin diye sınır pratikte kaldırılır (sözleşme 13.4).
SOURCE_MAX_FILE_AGE = "36500d"
INT_MAX = 2**31 - 1
# Spark TIMESTAMP aralığı 0001-01-01 .. 9999-12-31; dışındaki last_updated dönüştürülemez.
MIN_EPOCH_SECONDS = -62135596800
MAX_EPOCH_SECONDS = 253402300799

SPARK_CONF = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.parquet.compression.codec": "zstd",
    "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
    "spark.sql.shuffle.partitions": "2",   # local[2]; veri küçük
}

# Raw Message Layer şeması (sözleşme 12.2; raw_messages.RAW_COLUMNS ile aynı sıra ve tipler)
RAW_SCHEMA = T.StructType([
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("kafka_timestamp", T.TimestampType()),
    T.StructField("key", T.StringType()),
    T.StructField("value", T.BinaryType()),
    T.StructField("headers", T.ArrayType(T.StructType([
        T.StructField("key", T.StringType()), T.StructField("value", T.BinaryType())]))),
    *[T.StructField(name, T.StringType()) for name in (
        "collection_id", "system_id", "feed_name", "feed_url", "gbfs_version", "language", "raw_file",
        "content_sha256")],
    T.StructField("collected_at", T.TimestampType()),
    T.StructField("source_last_updated", T.TimestampType()),
    *[T.StructField(name, T.IntegerType()) for name in ("http_status", "ttl", "record_count")],
    T.StructField("value_sha256", T.StringType()),
    T.StructField("sha256_valid", T.BooleanType()),
    T.StructField("collected_date", T.DateType()),
])

# İşlenmiş Station Information şeması (sözleşme 3 ve 13.2)
PROCESSED_SCHEMA = T.StructType([
    T.StructField("system_id", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("capacity", T.IntegerType()),
    T.StructField("source_last_updated", T.TimestampType()),
    T.StructField("collection_id", T.StringType()),
    T.StructField("collected_at", T.TimestampType()),
    T.StructField("collected_date", T.DateType()),
])
PROCESSED_COLUMNS = tuple(f.name for f in PROCESSED_SCHEMA.fields)
REQUIRED_COLUMNS = tuple(c for c in PROCESSED_COLUMNS if c != "capacity")

# Ret nedenleri, kontrol sırasıyla. Bir kayıt ilk sağlamadığı kuralın nedeniyle sayılır.
MESSAGE_REJECT_REASONS = (
    "sha256_invalid", "missing_system_id", "unknown_system_id", "missing_collection_id",
    "missing_collected_at", "invalid_json", "missing_last_updated", "invalid_type_last_updated",
    "last_updated_out_of_range", "missing_stations", "invalid_type_stations",
)
STATION_REJECT_REASONS = (
    "invalid_type_station",
    "missing_station_id", "invalid_type_station_id",
    "missing_name", "invalid_type_name",
    "missing_lat", "invalid_type_lat", "lat_out_of_range",
    "missing_lon", "invalid_type_lon", "lon_out_of_range",
    "invalid_type_capacity", "negative_capacity",
)

BATCH_FILE_PATTERN = re.compile(r"^batch-(\d{6})\.zstd\.parquet$")
PARTITION_DIR_PATTERN = re.compile(r"^collected_date=\d{4}-\d{2}-\d{2}$")


class SnapshotConflictError(RuntimeError):
    """Aynı (system_id, source_last_updated) anahtarı farklı içerikle geldi (sözleşme 13.5)."""

    def __init__(self, conflicts: Iterable["SnapshotConflict"]) -> None:
        self.conflicts = tuple(conflicts)
        lines = "; ".join(c.describe() for c in self.conflicts)
        super().__init__(f"Veri tutarsızlığı: {len(self.conflicts)} snapshot anahtarı farklı içerikle geldi. "
                         f"Batch yazılmadı, checkpoint ilerlemedi. {lines}")


class OutputStateError(RuntimeError):
    """Çıktı dizini checkpoint ile tutarlı değil veya beklenmeyen dosya içeriyor."""


# --------------------------------------------------------------------------------------------------
# VARIANT yardımcıları. JSON tipleri parse_json ile korunur: tamsayı → BIGINT, ondalık → DECIMAL(p,s),
# üslü sayı → DOUBLE, metin → STRING, null → VOID. try_variant_get metni sayıya çevirebildiği için tip,
# değer okunmadan önce schema_of_variant ile kontrol edilir.
# --------------------------------------------------------------------------------------------------

def _field(variant: Column, name: str) -> Column:
    return F.variant_get(variant, f"$.{name}", "variant")


def _vtype(variant: Column) -> Column:
    return F.schema_of_variant(variant)


def _missing(variant: Column) -> Column:
    """Alan yok (SQL NULL) veya JSON null."""
    return variant.isNull() | F.is_variant_null(variant)


def _is_string(variant: Column) -> Column:
    return _vtype(variant) == F.lit("STRING")


def _is_integer(variant: Column) -> Column:
    # JSON tamsayı literali BIGINT olur. 10.0 DECIMAL(2,0), 64 bit'e sığmayan tamsayı DECIMAL(p,0) olur;
    # ikisi de INTEGER değildir.
    return _vtype(variant) == F.lit("BIGINT")


def _is_number(variant: Column) -> Column:
    t = _vtype(variant)
    return t.isin("BIGINT", "DOUBLE") | t.startswith("DECIMAL")


def _first_reason(*rules: tuple[Column, str]) -> Column:
    """Sağlanmayan ilk kuralın nedeni; hepsi sağlanıyorsa NULL. NULL koşul sağlanmış sayılmaz."""
    return F.coalesce(*[F.when(condition, F.lit(reason)) for condition, reason in rules])


# --------------------------------------------------------------------------------------------------
# Mesaj düzeyi
# --------------------------------------------------------------------------------------------------

def parse_messages(raw: DataFrame) -> DataFrame:
    """Her ham mesaj için dedup ve doğrulama metadatası (value döndürmez). Satır eklemez veya silmez."""
    df = raw.select("topic", "partition", "offset", "system_id", "collection_id", "collected_at",
                    "value_sha256", "sha256_valid", "record_count",
                    F.try_parse_json(F.col("value").cast("string")).alias("_v"))
    v = F.col("_v")
    last_updated = _field(v, "last_updated")
    stations = _field(v, "data.stations")
    stations_array = F.try_variant_get(v, "$.data.stations", "array<variant>")
    epoch = F.try_variant_get(last_updated, "$", "bigint")
    reason = _first_reason(
        (~F.coalesce(F.col("sha256_valid"), F.lit(False)), "sha256_invalid"),
        (F.col("system_id").isNull(), "missing_system_id"),
        (~F.col("system_id").isin(*SYSTEM_IDS), "unknown_system_id"),
        (F.col("collection_id").isNull(), "missing_collection_id"),
        (F.col("collected_at").isNull(), "missing_collected_at"),
        (v.isNull(), "invalid_json"),
        (_missing(last_updated), "missing_last_updated"),
        (~_is_integer(last_updated), "invalid_type_last_updated"),
        (~epoch.between(MIN_EPOCH_SECONDS, MAX_EPOCH_SECONDS), "last_updated_out_of_range"),
        (_missing(stations), "missing_stations"),
        (stations_array.isNull(), "invalid_type_stations"),
    )
    return df.select(
        "topic", "partition", "offset", "system_id", "collection_id", "collected_at", "value_sha256",
        "record_count",
        F.when(reason.isNull(), F.timestamp_seconds(epoch)).alias("source_last_updated"),
        F.when(reason.isNull(), F.size(stations_array)).alias("station_count"),
        reason.alias("reject_reason"),
    )


# --------------------------------------------------------------------------------------------------
# İstasyon düzeyi
# --------------------------------------------------------------------------------------------------

def build_station_frame(raw: DataFrame) -> DataFrame:
    """Mesaj doğrulamasını geçmiş ham mesajları istasyon satırlarına açar ve her satırı doğrular.

    Çıktı: PROCESSED_COLUMNS + station_index (stations dizisindeki sıra) + reject_reason. Geçerli satırda
    reject_reason NULL'dır; geçersiz satırda değer kolonları NULL'dır.
    """
    df = raw.select("system_id", "collection_id", "collected_at",
                    F.try_parse_json(F.col("value").cast("string")).alias("_v"))
    df = df.select(
        "system_id", "collection_id", "collected_at",
        F.timestamp_seconds(F.try_variant_get("_v", "$.last_updated", "bigint")).alias("source_last_updated"),
        F.posexplode(F.try_variant_get("_v", "$.data.stations", "array<variant>")).alias("station_index", "_s"),
    )
    s = F.col("_s")
    fv = {name: _field(s, name) for name in ("station_id", "name", "lat", "lon", "capacity")}
    lat = F.try_variant_get(fv["lat"], "$", "double")
    lon = F.try_variant_get(fv["lon"], "$", "double")
    capacity = F.try_variant_get(fv["capacity"], "$", "bigint")
    reason = _first_reason(
        (~F.coalesce(_vtype(s).startswith("OBJECT"), F.lit(False)), "invalid_type_station"),
        (_missing(fv["station_id"]), "missing_station_id"),
        (~_is_string(fv["station_id"]), "invalid_type_station_id"),
        (_missing(fv["name"]), "missing_name"),
        (~_is_string(fv["name"]), "invalid_type_name"),
        (_missing(fv["lat"]), "missing_lat"),
        (~_is_number(fv["lat"]), "invalid_type_lat"),
        (~lat.between(-90.0, 90.0), "lat_out_of_range"),
        (_missing(fv["lon"]), "missing_lon"),
        (~_is_number(fv["lon"]), "invalid_type_lon"),
        (~lon.between(-180.0, 180.0), "lon_out_of_range"),
        # capacity opsiyonel: yoksa veya JSON null ise NULL yazılır (sözleşme 6.2 kural 3).
        (~_missing(fv["capacity"]) & ~(_is_integer(fv["capacity"]) & (capacity <= INT_MAX)),
         "invalid_type_capacity"),
        (~_missing(fv["capacity"]) & (capacity < 0), "negative_capacity"),
    )
    valid = reason.isNull()
    return df.select(
        "system_id",
        F.when(valid, F.try_variant_get(fv["station_id"], "$", "string")).alias("station_id"),
        F.when(valid, F.try_variant_get(fv["name"], "$", "string")).alias("name"),
        F.when(valid, lat).alias("lat"),
        F.when(valid, lon).alias("lon"),
        F.when(valid & ~_missing(fv["capacity"]), capacity.try_cast("int")).alias("capacity"),
        "source_last_updated", "collection_id", "collected_at",
        F.to_date("collected_at").alias("collected_date"),   # oturum saat dilimi UTC
        "station_index",
        reason.alias("reject_reason"),
    )


def processed_rows(stations: DataFrame) -> DataFrame:
    """Geçerli istasyon satırları, PROCESSED_SCHEMA sırasıyla."""
    return stations.where(F.col("reject_reason").isNull()).select(*PROCESSED_COLUMNS)


# --------------------------------------------------------------------------------------------------
# Snapshot dedup planı (saf Python; Spark gerektirmez)
# --------------------------------------------------------------------------------------------------

SnapshotKey = tuple[str, datetime]


@dataclass(frozen=True)
class MessageInfo:
    topic: str
    partition: int
    offset: int
    system_id: str | None
    collection_id: str | None
    collected_at: datetime | None
    value_sha256: str | None
    record_count: int | None
    source_last_updated: datetime | None
    station_count: int | None
    reject_reason: str | None

    @property
    def key(self) -> SnapshotKey:
        return (self.system_id, self.source_last_updated)

    def selection_order(self) -> tuple:
        return (self.collected_at, self.collection_id, self.partition, self.offset)


@dataclass(frozen=True)
class SnapshotConflict:
    system_id: str
    source_last_updated: datetime
    content_sha256: tuple[str, ...]
    collection_ids: tuple[str, ...]          # bu batch'teki mesajlar
    written_before: bool                     # anahtar daha önceki bir batch'te yazılmış mı

    def describe(self) -> str:
        return (f"{self.system_id} {fmt_ts(self.source_last_updated)}: içerik {list(self.content_sha256)}, "
                f"collection_id {list(self.collection_ids)}, önceden yazılmış={self.written_before}")


@dataclass
class BatchPlan:
    selected: list[MessageInfo] = field(default_factory=list)
    duplicates_in_batch: list[tuple[MessageInfo, MessageInfo]] = field(default_factory=list)  # (kopya, seçilen)
    duplicates_of_written: list[MessageInfo] = field(default_factory=list)
    rejected_messages: list[MessageInfo] = field(default_factory=list)
    conflicts: list[SnapshotConflict] = field(default_factory=list)


def plan_batch(messages: Iterable[MessageInfo], written: Mapping[SnapshotKey, frozenset[str]]) -> BatchPlan:
    """Bir batch'teki mesajlar için hangi snapshot'ın yazılacağını belirler. Girdi sırasından bağımsızdır.

    written: önceki batch'lerde yazılmış anahtar → içerik SHA-256 kümesi.
    """
    plan = BatchPlan()
    groups: dict[SnapshotKey, list[MessageInfo]] = defaultdict(list)
    for m in sorted(messages, key=lambda m: (m.partition, m.offset)):
        if m.reject_reason is not None:
            plan.rejected_messages.append(m)
        else:
            groups[m.key].append(m)
    for key in sorted(groups, key=lambda k: (k[0], k[1])):
        group = sorted(groups[key], key=MessageInfo.selection_order)
        previous = written.get(key)
        contents = {m.value_sha256 for m in group} | set(previous or ())
        if len(contents) > 1:
            plan.conflicts.append(SnapshotConflict(
                system_id=key[0], source_last_updated=key[1], content_sha256=tuple(sorted(contents)),
                collection_ids=tuple(m.collection_id for m in group), written_before=previous is not None))
        elif previous is not None:
            plan.duplicates_of_written.extend(group)
        else:
            chosen = group[0]
            plan.selected.append(chosen)
            plan.duplicates_in_batch.extend((m, chosen) for m in group[1:])
    return plan


# --------------------------------------------------------------------------------------------------
# Çıktı dosyaları (saf Python)
# --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class OutputFile:
    partition_dir: str          # collected_date=YYYY-MM-DD
    file_name: str              # batch-NNNNNN.zstd.parquet
    batch_id: int

    @property
    def relative_path(self) -> str:
        return f"{self.partition_dir}/{self.file_name}"


def batch_file_name(batch_id: int) -> str:
    return f"batch-{batch_id:06d}.zstd.parquet"


def list_output_files(output_dir: str) -> list[OutputFile]:
    """Çıktı dizinindeki batch dosyaları. Beklenmeyen dosya veya dizin varsa OutputStateError."""
    if not os.path.isdir(output_dir):
        return []
    files = []
    for entry in sorted(os.listdir(output_dir)):
        path = os.path.join(output_dir, entry)
        if not (os.path.isdir(path) and PARTITION_DIR_PATTERN.match(entry)):
            raise OutputStateError(f"Çıktı dizininde beklenmeyen öğe: {path}")
        for name in sorted(os.listdir(path)):
            match = BATCH_FILE_PATTERN.match(name)
            if not match or not os.path.isfile(os.path.join(path, name)):
                raise OutputStateError(f"Çıktı dizininde beklenmeyen öğe: {os.path.join(path, name)}")
            files.append(OutputFile(entry, name, int(match.group(1))))
    return files


def leftover_files(files: Iterable[OutputFile], batch_id: int) -> list[OutputFile]:
    """Bu batch'in yarıda kalmış önceki denemesinden kalan dosyalar. Daha ileri bir batch'in dosyası varsa
    checkpoint çıktıdan geride demektir (ör. checkpoint silinmiş): üzerine yazmamak için durulur."""
    files = list(files)
    ahead = [f.relative_path for f in files if f.batch_id > batch_id]
    if ahead:
        raise OutputStateError(f"Çıktıda batch {batch_id}'den ileri batch dosyaları var: {ahead}. "
                               "Checkpoint ile çıktı dizini tutarsız (sözleşme 12.7, 13.6).")
    return [f for f in files if f.batch_id == batch_id]


def publish_staged_files(staging_dir: str, output_dir: str, batch_id: int) -> list[str]:
    """Spark'ın staging'e yazdığı tarih başına tek dosyayı batch id'li adla çıktıya taşır (os.replace)."""
    published = []
    if not os.path.isdir(staging_dir):
        return published
    for entry in sorted(os.listdir(staging_dir)):
        source_dir = os.path.join(staging_dir, entry)
        if not os.path.isdir(source_dir):
            continue                                          # _SUCCESS ve .crc dosyaları
        if not PARTITION_DIR_PATTERN.match(entry):
            raise OutputStateError(f"Staging'de beklenmeyen bölüm dizini: {source_dir}")
        parts = sorted(n for n in os.listdir(source_dir) if n.startswith("part-") and n.endswith(".parquet"))
        if len(parts) != 1:
            raise OutputStateError(f"{source_dir}: tarih başına 1 dosya bekleniyordu, {len(parts)} var.")
        target_dir = os.path.join(output_dir, entry)
        os.makedirs(target_dir, exist_ok=True)
        os.replace(os.path.join(source_dir, parts[0]), os.path.join(target_dir, batch_file_name(batch_id)))
        published.append(f"{entry}/{batch_file_name(batch_id)}")
    return published


def remove_staging(staging_dir: str, stop_at: str) -> None:
    """Batch'in staging dizinini ve boş kalan üst dizinlerini (stop_at hariç) siler."""
    if os.path.isdir(staging_dir):
        shutil.rmtree(staging_dir)
    parent = os.path.dirname(os.path.normpath(staging_dir))
    stop = os.path.normpath(stop_at)
    while parent.startswith(stop) and parent != stop:
        try:
            os.rmdir(parent)
        except OSError:
            break
        parent = os.path.dirname(parent)


# --------------------------------------------------------------------------------------------------
# Batch işleme
# --------------------------------------------------------------------------------------------------

def fmt_ts(value: datetime | None) -> str:
    return "NULL" if value is None else value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass(frozen=True)
class Paths:
    project_root: str

    def _join(self, subdir: str) -> str:
        return f"{self.project_root.rstrip('/')}/{subdir}"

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

    @property
    def processed_root(self) -> str:
        return self._join("data/processed")

    def staging_dir(self, batch_id: int) -> str:
        return f"{self.staging_root}/batch-{batch_id:06d}"


@dataclass
class SnapshotResult:
    message: MessageInfo
    valid: int
    rejected: Counter


@dataclass
class BatchSummary:
    batch_id: int
    messages: int
    plan: BatchPlan
    snapshots: list[SnapshotResult]
    files: list[str]
    replaced_leftovers: list[str]

    @property
    def rows_written(self) -> int:
        return sum(s.valid for s in self.snapshots)

    @property
    def rows_rejected(self) -> Counter:
        total: Counter = Counter()
        for s in self.snapshots:
            total.update(s.rejected)
        return total

    def lines(self) -> list[str]:
        p = self.plan
        out = [f"batch {self.batch_id}: {self.messages} mesaj | geçersiz mesaj {len(p.rejected_messages)} | "
               f"yeni snapshot {len(p.selected)} | mükerrer {len(p.duplicates_in_batch) + len(p.duplicates_of_written)} "
               f"(batch içinde {len(p.duplicates_in_batch)}, önceden yazılmış {len(p.duplicates_of_written)}) | "
               f"istasyon yazılan {self.rows_written}, reddedilen {sum(self.rows_rejected.values())}"]
        for m in p.rejected_messages:
            out.append(f"  geçersiz mesaj: offset {m.offset} {m.system_id} {m.collection_id}: {m.reject_reason}")
        for s in self.snapshots:
            m = s.message
            reasons = ", ".join(f"{r} {n}" for r, n in sorted(s.rejected.items())) or "-"
            expected = "?" if m.record_count is None else m.record_count - s.valid
            out.append(f"  snapshot {m.system_id} {fmt_ts(m.source_last_updated)} collection_id={m.collection_id}: "
                       f"stations {m.station_count}, record_count {m.record_count}, yazılan {s.valid}, "
                       f"reddedilen {sum(s.rejected.values())} (record_count − yazılan = {expected}) [{reasons}]")
        for dup, chosen in p.duplicates_in_batch:
            out.append(f"  mükerrer (batch içi): {dup.system_id} {fmt_ts(dup.source_last_updated)} "
                       f"collection_id={dup.collection_id} → seçilen {chosen.collection_id}")
        for dup in p.duplicates_of_written:
            out.append(f"  mükerrer (önceden yazılmış): {dup.system_id} {fmt_ts(dup.source_last_updated)} "
                       f"collection_id={dup.collection_id}")
        for name in self.replaced_leftovers:
            out.append(f"  yarıda kalmış önceki denemeden kalan dosya aynı adla yeniden yazıldı: {name}")
        out.append(f"  dosyalar: {self.files or '-'}")
        return out


def load_written_snapshots(spark: SparkSession, paths: Paths, before_batch: int) -> dict[SnapshotKey, frozenset[str]]:
    """Önceki batch'lerde (batch id < before_batch) yazılmış snapshot anahtarları ve içerik SHA-256'ları.

    İçerik özeti işlenmiş katmanda tutulmaz; collection_id ile Raw Message Layer'daki value_sha256'dan okunur.
    """
    written = (spark.read.schema(PROCESSED_SCHEMA).parquet(paths.output_dir)
               .select("system_id", "source_last_updated", "collection_id",
                       F.regexp_extract(F.col("_metadata.file_name"), BATCH_FILE_PATTERN.pattern, 1)
                       .cast("int").alias("batch_id"))
               .where(F.col("batch_id") < before_batch)
               .select("system_id", "source_last_updated", "collection_id").distinct().collect())
    if not written:
        return {}
    collection_ids = sorted({r["collection_id"] for r in written})
    raw = (spark.read.schema(RAW_SCHEMA).parquet(paths.input_dir)
           .where(F.col("sha256_valid") & F.col("collection_id").isin(collection_ids))
           .select("collection_id", "value_sha256").distinct().collect())
    sha_by_cid: dict[str, set[str]] = defaultdict(set)
    for r in raw:
        sha_by_cid[r["collection_id"]].add(r["value_sha256"])
    missing = [cid for cid in collection_ids if cid not in sha_by_cid]
    if missing:
        raise OutputStateError(f"İşlenmiş katmandaki collection_id'ler Raw Message Layer'da yok: {missing}")
    result: dict[SnapshotKey, set[str]] = defaultdict(set)
    for r in written:
        result[(r["system_id"], r["source_last_updated"])] |= sha_by_cid[r["collection_id"]]
    return {key: frozenset(shas) for key, shas in result.items()}


class StationInformationBatchWriter:
    """foreachBatch fonksiyonu. Her batch'in özeti summaries listesine eklenir ve yazdırılır."""

    def __init__(self, paths: Paths, log: Callable[[str], None] | None = None) -> None:
        self.paths = paths
        self.log = log or (lambda line: print(f"[station_information] {line}", flush=True))
        self.summaries: list[BatchSummary] = []

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        paths = self.paths
        existing = list_output_files(paths.output_dir)
        leftovers = leftover_files(existing, batch_id)
        messages = [MessageInfo(**row.asDict()) for row in parse_messages(batch_df).collect()]
        written = (load_written_snapshots(spark, paths, batch_id)
                   if any(f.batch_id < batch_id for f in existing) else {})
        plan = plan_batch(messages, written)
        if plan.conflicts:
            for conflict in plan.conflicts:
                self.log(f"batch {batch_id}: VERİ TUTARSIZLIĞI {conflict.describe()}")
            raise SnapshotConflictError(plan.conflicts)

        snapshots: list[SnapshotResult] = []
        files: list[str] = []
        if plan.selected:
            selected = spark.createDataFrame([(m.topic, m.partition, m.offset) for m in plan.selected],
                                             "topic string, partition int, offset long")
            stations = build_station_frame(
                batch_df.join(F.broadcast(selected), ["topic", "partition", "offset"])).persist()
            try:
                counts: dict[str, Counter] = defaultdict(Counter)
                for row in stations.groupBy("collection_id", "reject_reason").count().collect():
                    counts[row["collection_id"]][row["reject_reason"]] += row["count"]
                for m in plan.selected:
                    c = counts.get(m.collection_id, Counter())
                    snapshots.append(SnapshotResult(m, c.pop(None, 0), c))
                staging = paths.staging_dir(batch_id)
                remove_staging(staging, paths.processed_root)        # önceki denemeden kalmışsa
                if sum(s.valid for s in snapshots):
                    (stations.where(F.col("reject_reason").isNull())
                     .select(*PROCESSED_COLUMNS, "station_index")
                     .coalesce(1)
                     .sortWithinPartitions("collected_date", "system_id", "source_last_updated", "station_index")
                     .select(*PROCESSED_COLUMNS)
                     .write.mode("overwrite").option("compression", "zstd")
                     .partitionBy("collected_date").parquet(staging))
                    files = publish_staged_files(staging, paths.output_dir, batch_id)
                remove_staging(staging, paths.processed_root)
            finally:
                stations.unpersist()

        not_replaced = [f.relative_path for f in leftovers if f.relative_path not in files]
        if not_replaced:
            raise OutputStateError(f"Batch {batch_id}'in önceki denemesinden kalan dosyalar bu denemede "
                                   f"üretilmedi: {not_replaced}")
        summary = BatchSummary(batch_id, len(messages), plan, snapshots, files,
                               [f.relative_path for f in leftovers])
        self.summaries.append(summary)
        for line in summary.lines():
            self.log(line)


def preflight(paths: Paths) -> None:
    """Checkpoint silinmiş ama çıktı duruyorsa batch id'ler 0'dan başlar ve eski dosyaların üzerine yazılırdı."""
    if not os.path.isdir(paths.input_dir):
        raise OutputStateError(f"Girdi dizini yok: {paths.input_dir} (önce Raw Message Layer çalıştırılmalı)")
    commits = os.path.join(paths.checkpoint_dir, "commits")
    has_commits = os.path.isdir(commits) and any(not n.startswith(".") for n in os.listdir(commits))
    if list_output_files(paths.output_dir) and not has_commits:
        raise OutputStateError(f"{paths.output_dir} dolu ama {paths.checkpoint_dir} içinde tamamlanmış batch yok. "
                               "Checkpoint ve çıktı birlikte korunmalı veya birlikte silinmeli (sözleşme 13.6).")


def start_query(spark: SparkSession, paths: Paths, writer: StationInformationBatchWriter,
                max_files_per_trigger: int | None):
    reader = spark.readStream.schema(RAW_SCHEMA).option("maxFileAge", SOURCE_MAX_FILE_AGE)
    if max_files_per_trigger:
        reader = reader.option("maxFilesPerTrigger", str(max_files_per_trigger))
    return (reader.parquet(paths.input_dir)
            .writeStream
            .queryName(QUERY_NAME)
            .foreachBatch(writer)
            .option("checkpointLocation", paths.checkpoint_dir)
            .trigger(availableNow=True)
            .start())


def create_spark(app_name: str = "gbfs-station-information") -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    for key, value in SPARK_CONF.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Raw Message Layer'daki Station Information mesajlarını işlenmiş "
                                                 "Parquet katmanına dönüştürür.")
    parser.add_argument("--project-root", default=DEFAULT_PROJECT_ROOT)
    parser.add_argument("--max-files-per-trigger", type=int, default=DEFAULT_MAX_FILES_PER_TRIGGER)
    args = parser.parse_args(argv)

    paths = Paths(args.project_root)
    preflight(paths)
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    writer = StationInformationBatchWriter(paths)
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
    rejected = Counter()
    for s in writer.summaries:
        rejected.update(s.rows_rejected)
    status = "OK" if error is None else f"HATA: {error}"
    print(f"[station_information] {status} | batch {[s.batch_id for s in writer.summaries]} | mesaj {messages} "
          f"(geçersiz {rejected_messages}) | yeni snapshot {snapshots} | mükerrer {duplicates} | "
          f"istasyon yazılan {rows}, reddedilen {sum(rejected.values())} {dict(rejected) or ''} "
          f"-> {paths.output_dir}", flush=True)
    spark.stop()
    return 1 if error is not None else 0


if __name__ == "__main__":
    sys.exit(main())
