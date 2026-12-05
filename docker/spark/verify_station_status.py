"""Station Status işlenmiş katmanının doğrulaması (salt okunur; hiçbir proje dosyası yazmaz).

Çalıştırma (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        /opt/gbfs/docker/spark/verify_station_status.py

Beklenen çıktı, Raw Message Layer'daki orijinal JSON'lardan Python'un json modülüyle, Spark'tan ve
station_status.py'nin VARIANT kodundan bağımsız olarak yeniden hesaplanır ve işlenmiş katmanla satır satır
karşılaştırılır. Mesaj düzeyi referans doğrulayıcı ve Parquet footer okuyucu verify_station_information.py'dendir.

Ölçeklenebilirlik (Gün 10.3): ham JSON'lar ve istasyon satırları Spark Driver'ına çekilmez.
- Referans doğrulayıcı (saf Python, json modülü) Spark'ın Python worker'larında, mesaj mesaj çalışır.
- Driver'a yalnızca mesaj başına bir metadata satırı (value yok) gelir; snapshot seçimi ve çakışma kontrolü
  önceki sürümdeki Python mantığıyla aynıdır. Diğer her şey snapshot veya sistem düzeyinde özetlerdir.
- Beklenen satırlar ile işlenmiş satırlar Spark'ta çoklu küme olarak karşılaştırılır: iki taraf +1/−1 ile
  işaretlenip bütün kolonlara göre gruplanır (iki yönlü exceptAll ile aynı sonuç, tek shuffle; önceki sürümdeki
  Counter(got) == Counter(expected) ile aynı). Uyuşmazlık varsa örnek satırlar yazdırılır.
- Zaman değerleri her iki tarafta da epoch mikrosaniyesi (tamsayı) olarak karşılaştırılır; böylece referans
  tarafında Spark'ın zaman dönüşümü kullanılmaz.
- Beklenen satırlar bir kez hesaplanıp Spark'ın yerel diskinde tutulur (DISK_ONLY) ve iş sonunda bırakılır.
"""

from __future__ import annotations

import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, "/opt/gbfs")
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

import verify_station_information as vsi  # noqa: E402  (aynı dizin)
from src.processors import station_information as si  # noqa: E402
from src.processors import station_status as ss  # noqa: E402

results: list[tuple[str, bool, str]] = []
BIGINT_MAX = 2**63 - 1
MICROS = 1_000_000
VERIFY_SHUFFLE_PARTITIONS = 64      # yalnızca bu oturum için; işleme hattının ayarı (2) değişmez
SAMPLE_ROWS = 3


def check(name: str, ok: bool, info: str = "") -> None:
    results.append((name, bool(ok), info))
    print(f"[{'OK  ' if ok else 'HATA'}] {name}" + (f" — {info}" if info else ""), flush=True)


# ---- Bağımsız referans doğrulayıcı (sözleşme 4, 6.2, 8.1, 8.2, 14.3) ----

def _int(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


def ref_station(s, last_updated: int):
    """(neden, değerler) — neden None ise geçerli."""
    if not isinstance(s, dict):
        return "invalid_type_station", None
    if s.get("station_id") is None:
        return "missing_station_id", None
    if not isinstance(s["station_id"], str):
        return "invalid_type_station_id", None
    counters = {}
    for name, required in (("num_bikes_available", True), ("num_docks_available", False)):
        v = s.get(name)
        if v is None:
            if required:
                return f"missing_{name}", None
            counters[name] = None
            continue
        if not (_int(v) and v <= si.INT_MAX):
            return f"invalid_type_{name}", None
        if v < 0:
            return f"negative_{name}", None
        counters[name] = v
    flags = {}
    for name in ss.BOOLEAN_FIELDS:
        v = s.get(name)
        if v is None:
            return f"missing_{name}", None
        if isinstance(v, bool):
            flags[name] = v
        elif _int(v):
            if v not in (0, 1):
                return f"invalid_value_{name}", None
            flags[name] = v == 1
        else:
            return f"invalid_type_{name}", None
    lr = s.get("last_reported")
    if lr is None:
        return "missing_last_reported", None
    if not (_int(lr) and -BIGINT_MAX - 1 <= lr <= BIGINT_MAX):
        return "invalid_type_last_reported", None
    if not si.MIN_EPOCH_SECONDS <= lr <= si.MAX_EPOCH_SECONDS:
        return "last_reported_out_of_range", None
    age = last_updated - lr
    if lr < ss.MIN_VALID_EPOCH or lr > last_updated + ss.FUTURE_TOLERANCE_SEC:
        quality = "ANOMALOUS"
    elif age > ss.STALE_AFTER_SEC:
        quality = "STALE"
    else:
        quality = "OK"
    return None, (s["station_id"], counters["num_bikes_available"], counters["num_docks_available"],
                  flags["is_installed"], flags["is_renting"], flags["is_returning"], lr, age, quality)


def ref_message(r):
    """vsi.ref_message + Spark TIMESTAMP aralığı (sözleşme 6.2: last_updated_out_of_range). Önceki sürüm bu
    durumda datetime taşmasıyla dururdu; artık mesaj bu nedenle geçersiz sayılır."""
    reason, lu, stations = vsi.ref_message(r)
    if reason is None and not si.MIN_EPOCH_SECONDS <= lu <= si.MAX_EPOCH_SECONDS:
        return "last_updated_out_of_range", None, None
    return reason, lu, stations


# ---- Python worker'larında çalışan kısımlar (saf Python; satırlar akış hâlinde işlenir) ----

MESSAGE_SCHEMA = T.StructType([
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("system_id", T.StringType()),
    T.StructField("collection_id", T.StringType()),
    T.StructField("collected_at_us", T.LongType()),
    T.StructField("value_sha256", T.StringType()),
    T.StructField("record_count", T.IntegerType()),
    T.StructField("reason", T.StringType()),
    T.StructField("last_updated", T.LongType()),
    T.StructField("station_count", T.LongType()),
])

# İşlenmiş satırla karşılaştırılan kolonlar (collected_date hariç; önceki sürümle aynı). Zamanlar epoch µs.
COMPARE_COLUMNS = ("system_id", "station_id", "collection_id", "num_bikes_available", "num_docks_available",
                   "is_installed", "is_renting", "is_returning", "last_reported_raw", "last_reported_us",
                   "last_reported_age_sec", "last_reported_quality", "source_last_updated_us", "collected_at_us")
TYPE_COLUMNS = tuple(f"{name}_type" for name in ss.BOOLEAN_FIELDS)
EXPECTED_SCHEMA = T.StructType([
    T.StructField("system_id", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("collection_id", T.StringType()),
    T.StructField("num_bikes_available", T.IntegerType()),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("is_installed", T.BooleanType()),
    T.StructField("is_renting", T.BooleanType()),
    T.StructField("is_returning", T.BooleanType()),
    T.StructField("last_reported_raw", T.LongType()),
    T.StructField("last_reported_us", T.LongType()),
    T.StructField("last_reported_age_sec", T.LongType()),
    T.StructField("last_reported_quality", T.StringType()),
    T.StructField("source_last_updated_us", T.LongType()),
    T.StructField("collected_at_us", T.LongType()),
    T.StructField("reject_reason", T.StringType()),
    *[T.StructField(name, T.StringType()) for name in TYPE_COLUMNS],
])


def message_rows(rows):
    """Ham mesaj → (kimlik, metadata, ret nedeni, last_updated, istasyon sayısı). value döndürülmez."""
    for r in rows:
        reason, lu, stations = ref_message(r)
        yield (r["topic"], r["partition"], r["offset"], r["system_id"], r["collection_id"], r["collected_at"],
               r["value_sha256"], r["record_count"], reason, lu, None if stations is None else len(stations))


def station_rows(rows):
    """Seçilen ham mesaj → referans istasyon satırları (geçerli veya ret nedeniyle). Zamanlar epoch µs."""
    for r in rows:
        reason, lu, stations = ref_message(r)
        if reason is not None:
            raise ValueError(f"Seçilen mesaj referans doğrulamadan geçmiyor: {r['collection_id']} ({reason})")
        system_id, cid, collected_us = r["system_id"], r["collection_id"], r["collected_at"]
        for s in stations:
            types = tuple(type(s.get(name)).__name__ if isinstance(s, dict) else "-" for name in ss.BOOLEAN_FIELDS)
            reason, values = ref_station(s, lu)
            if reason is not None:
                yield (system_id, None, cid, *([None] * 9), lu * MICROS, collected_us, reason, *types)
                continue
            station_id, bikes, docks, installed, renting, returning, lr, age, quality = values
            yield (system_id, station_id, cid, bikes, docks, installed, renting, returning, lr, lr * MICROS, age,
                   quality, lu * MICROS, collected_us, None, *types)


def _executor(function_name: str, import_paths: list[str]):
    """Worker'da bu modülü içe aktarıp fonksiyonu çağıran kapanış. Kapanış yalnızca dizgi taşır; bu sayede
    worker'ın sys.path'i ayarlanmadan önce proje modüllerinin yüklenmesi gerekmez."""
    paths = list(import_paths)

    def run(rows):
        import importlib
        import sys as worker_sys
        for path in reversed(paths):
            if path not in worker_sys.path:
                worker_sys.path.insert(0, path)
        return getattr(importlib.import_module("verify_station_status"), function_name)(rows)

    return run


EXPECTED_PARQUET_SCHEMA = (
    "message spark_schema {\n"
    "  optional binary system_id (STRING);\n"
    "  optional binary station_id (STRING);\n"
    "  optional binary collection_id (STRING);\n"
    "  optional int32 num_bikes_available;\n"
    "  optional int32 num_docks_available;\n"
    "  optional boolean is_installed;\n"
    "  optional boolean is_renting;\n"
    "  optional boolean is_returning;\n"
    "  optional int64 last_reported_raw;\n"
    "  optional int64 last_reported (TIMESTAMP(MICROS,true));\n"
    "  optional int64 last_reported_age_sec;\n"
    "  optional binary last_reported_quality (STRING);\n"
    "  optional int64 source_last_updated (TIMESTAMP(MICROS,true));\n"
    "  optional int64 collected_at (TIMESTAMP(MICROS,true));\n"
    "}\n")


def normalized_output(out_df):
    """İşlenmiş satırlar, karşılaştırma kolonlarıyla: zamanlar Parquet'teki değerleriyle (epoch µs)."""
    return out_df.select(
        "system_id", "station_id", "collection_id", "num_bikes_available", "num_docks_available",
        "is_installed", "is_renting", "is_returning", "last_reported_raw",
        F.unix_micros("last_reported").alias("last_reported_us"), "last_reported_age_sec", "last_reported_quality",
        F.unix_micros("source_last_updated").alias("source_last_updated_us"),
        F.unix_micros("collected_at").alias("collected_at_us"))


def multiset_diff(left, right):
    """Çoklu küme farkı: aynı kolonlu iki DataFrame'in satır adetleri. _n > 0 yalnız solda, _n < 0 yalnız sağda
    kalan kopya sayısıdır. left.exceptAll(right) ve right.exceptAll(left) ile aynı sonuç (NULL'lar eşit sayılır);
    iki yön tek bir gruplamayla (tek shuffle) hesaplanır."""
    columns = list(left.columns)
    return (left.withColumn("_n", F.lit(1)).unionByName(right.withColumn("_n", F.lit(-1)))
            .groupBy(*columns).agg(F.sum("_n").alias("_n")).where(F.col("_n") != 0))


def _fmt_us(us: int) -> str:
    return datetime.fromtimestamp(us / MICROS, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def message_metadata(spark, raw_df, import_paths: list[str]) -> list:
    """Her ham mesaj için bir metadata satırı (referans doğrulayıcı worker'larda çalışır; value Driver'a gelmez)."""
    message_input = raw_df.select("topic", "partition", "offset", "system_id", "collection_id",
                                  F.unix_micros("collected_at").alias("collected_at"), "value_sha256",
                                  "record_count", "content_sha256", "value")
    return spark.createDataFrame(message_input.rdd.mapPartitions(_executor("message_rows", import_paths)),
                                 MESSAGE_SCHEMA).collect()


def expected_station_frame(spark, raw_df, selected_ids: list[tuple], import_paths: list[str]):
    """Seçilen mesajların referans istasyon satırları (EXPECTED_SCHEMA); dağıtık, Driver'a çekilmez."""
    selected_df = spark.createDataFrame(selected_ids, "topic string, partition int, offset long")
    station_input = (raw_df.join(F.broadcast(selected_df), ["topic", "partition", "offset"])
                     .select("system_id", "collection_id", F.unix_micros("collected_at").alias("collected_at"),
                             "content_sha256", "value"))
    return spark.createDataFrame(station_input.rdd.mapPartitions(_executor("station_rows", import_paths)),
                                 EXPECTED_SCHEMA)


def run_checks(spark, raw_df, out_df, files, read_footer, import_paths) -> list[tuple[str, bool, str]]:
    """Bütün kontroller. raw_df: Raw Message Layer (SS), out_df: işlenmiş katman, files: çıktı dosyaları,
    read_footer(file) → (şema, codec kümesi, satır sayısı), import_paths: worker'ların sys.path'ine eklenecekler."""
    results.clear()

    # ---- A. Ham katman (worker'larda) ve snapshot seçimi (Driver; mesaj başına bir küçük satır) ----
    messages = message_metadata(spark, raw_df, import_paths)
    by_system = Counter(m["system_id"] for m in messages)
    check("A: ham SS mesaj sayısı", len(messages) > 0, f"{len(messages)} {dict(sorted(by_system.items()))}")
    msg_reasons: Counter = Counter()
    groups: dict[tuple, list] = defaultdict(list)
    for m in messages:
        msg_reasons[m["reason"]] += 1
        if m["reason"] is None:
            groups[(m["system_id"], m["last_updated"])].append(m)
    valid_messages = msg_reasons.pop(None, 0)
    check("A: geçerli / geçersiz mesaj", True, f"geçerli {valid_messages}, geçersiz {dict(msg_reasons) or 0}")
    conflicts = {k: sorted({m["value_sha256"] for m in v}) for k, v in groups.items()
                 if len({m["value_sha256"] for m in v}) > 1}
    check("C: ham katmanda aynı anahtar + farklı içerik yok", not conflicts, str(conflicts or "0 çakışma"))

    selected: dict[str, tuple] = {}
    selected_ids: list[tuple] = []
    for (system_id, lu), items in sorted(groups.items()):
        m = min(items, key=lambda it: (it["collected_at_us"], it["collection_id"], it["partition"], it["offset"]))
        selected[m["collection_id"]] = (system_id, lu, m["station_count"], m["record_count"], len(items))
        selected_ids.append((m["topic"], m["partition"], m["offset"]))
    duplicates = valid_messages - len(groups)
    print(f"Snapshot anahtarı {len(groups)}, mükerrer mesaj {duplicates}", flush=True)
    for cid, (system_id, lu, n, rc, copies) in sorted(selected.items(), key=lambda kv: (kv[1][0], kv[1][1])):
        print(f"  seçilen {system_id} last_updated={lu} ({_fmt_us(lu * MICROS)}) "
              f"collection_id={cid}: stations {n}, record_count {rc}, kopya {copies}", flush=True)

    expected = expected_station_frame(spark, raw_df, selected_ids, import_paths).persist(StorageLevel.DISK_ONLY)
    try:
        _check_against_output(spark, raw_df, out_df, files, read_footer, expected, selected, groups, duplicates,
                              by_system)
    finally:
        expected.unpersist()
    return list(results)


def _check_against_output(spark, raw_df, out_df, files, read_footer, expected, selected, groups, duplicates,
                          by_system) -> None:
    # Referans özeti: snapshot × ret nedeni × kalite × tip; satır sayısı snapshot sayısıyla orantılı.
    summary = (expected.groupBy("system_id", "collection_id", "reject_reason", "last_reported_quality",
                                (F.col("reject_reason").isNull() & F.col("num_docks_available").isNull())
                                .alias("docks_null"), *TYPE_COLUMNS)
               .count().collect())
    exp_by_sys: Counter = Counter()
    reasons: dict[str, Counter] = defaultdict(Counter)
    quality: dict[str, Counter] = defaultdict(Counter)
    rejected_by_cid: Counter = Counter({cid: 0 for cid in selected})
    raw_json_types: dict[tuple, Counter] = defaultdict(Counter)
    exp_docks_null = 0
    for r in summary:
        n = r["count"]
        for name in ss.BOOLEAN_FIELDS:
            raw_json_types[(r["system_id"], name)][r[f"{name}_type"]] += n
        if r["reject_reason"] is not None:
            reasons[r["system_id"]][r["reject_reason"]] += n
            rejected_by_cid[r["collection_id"]] += n
            continue
        exp_by_sys[r["system_id"]] += n
        quality[r["system_id"]][r["last_reported_quality"]] += n
        exp_docks_null += n if r["docks_null"] else 0

    # ---- İşlenmiş katman ----
    got = normalized_output(out_df)
    got_by_sys = Counter({r["system_id"]: r["count"] for r in out_df.groupBy("system_id").count().collect()})
    got_total, exp_total = sum(got_by_sys.values()), sum(exp_by_sys.values())
    check("A: işlenmiş satır = beklenen geçerli istasyon", got_total == exp_total,
          f"işlenmiş {got_total} {dict(sorted(got_by_sys.items()))}, beklenen {exp_total} "
          f"{dict(sorted(exp_by_sys.items()))}")
    check("A: reddedilen istasyon (referans)", True,
          str({s: dict(reasons.get(s, {})) or 0 for s in sorted(by_system)}))
    exp_rows = expected.where(F.col("reject_reason").isNull()).select(*COMPARE_COLUMNS)
    diff = multiset_diff(got, exp_rows)
    extra, missing = diff.agg(F.sum(F.when(F.col("_n") > 0, F.col("_n"))),
                              F.sum(F.when(F.col("_n") < 0, -F.col("_n")))).collect()[0]
    extra, missing = extra or 0, missing or 0
    check("A: satırlar referansla birebir aynı (değerler, boolean, last_reported, yaş, kalite, zaman)",
          extra == 0 and missing == 0, f"fazla {extra}, eksik {missing}")
    for label, condition, n in (("fazla (işlenmişte var, referansta yok)", F.col("_n") > 0, extra),
                                ("eksik (referansta var, işlenmişte yok)", F.col("_n") < 0, missing)):
        for row in (diff.where(condition).limit(SAMPLE_ROWS).collect() if n else []):
            values = row.asDict()
            copies = abs(values.pop("_n"))
            print(f"    örnek {label}: {values}" + (f" ×{copies}" if copies > 1 else ""), flush=True)
    written_by_cid = Counter({r["collection_id"]: r["count"]
                              for r in out_df.groupBy("collection_id").count().collect()})
    check("A: yalnızca seçilen snapshot'lar yazıldı", set(written_by_cid) == set(selected), f"{len(written_by_cid)}")
    diffs = {cid: v[3] - written_by_cid.get(cid, 0) for cid, v in selected.items()}
    check("A: record_count − yazılan = reddedilen (snapshot bazında)",
          all(diffs[c] == rejected_by_cid[c] for c in diffs) and all(v[3] == v[2] for v in selected.values()),
          f"fark değerleri {sorted(set(diffs.values()))}")

    # ---- B. Şema, boolean, sayaç, zaman ----
    types = [(f.name, f.dataType) for f in out_df.schema.fields]
    check("B: Spark şeması (kolon sırası dahil)", types == [(f.name, f.dataType) for f in ss.PROCESSED_SCHEMA],
          ", ".join(f"{n} {t.simpleString()}" for n, t in types))
    nulls = out_df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ss.PROCESSED_COLUMNS]).collect()[0]
    check("B: zorunlu kolonlarda NULL yok", all((nulls[c] or 0) == 0 for c in ss.REQUIRED_COLUMNS),
          str({c: nulls[c] for c in ss.PROCESSED_COLUMNS if nulls[c]}) or "0")
    check("B: num_docks_available NULL = kaynakta eksik/null", (nulls["num_docks_available"] or 0) == exp_docks_null,
          f"{nulls['num_docks_available']} / {exp_docks_null}")
    footers = [read_footer(f) for f in files]
    check("B: Parquet fiziksel şeması (INT32, BOOLEAN, INT64, TIMESTAMP(MICROS, UTC))",
          bool(footers) and all(fs[0] == EXPECTED_PARQUET_SCHEMA for fs in footers))
    check("B: sıkıştırma ZSTD", bool(footers) and all(fs[1] == {"ZSTD"} for fs in footers),
          str(sorted({c for fs in footers for c in fs[1]})))
    check("B: footer satır sayıları toplamı = satır sayısı", sum(fs[2] for fs in footers) == got_total)
    bool_summary = {f"{k[0]}.{k[1]}": dict(v) for k, v in sorted(raw_json_types.items()) if k[1] == "is_installed"}
    check("B: kaynak boolean tipleri (is_installed örneği; üç alan aynı)", True, str(bool_summary))
    dist = out_df.groupBy("system_id").agg(*[F.sum(F.col(n).cast("int")).alias(n) for n in ss.BOOLEAN_FIELDS],
                                           F.count("*").alias("n")).orderBy("system_id").collect()
    check("B: true sayıları (is_installed, is_renting, is_returning / satır)", True,
          "; ".join(f"{r['system_id']}: {r['is_installed']}, {r['is_renting']}, {r['is_returning']} / {r['n']}" for r in dist))
    neg = out_df.where((F.col("num_bikes_available") < 0) | (F.col("num_docks_available") < 0)).count()
    check("B: sayaçlarda negatif değer yok", neg == 0)
    # Snapshot düzeyi (collection_id) karşılaştırma ham katmanla; Spark'ta join, Driver'a yalnızca sayı gelir.
    raw_meta = raw_df.select("collection_id", F.col("collected_at").alias("raw_collected_at"),
                             F.col("source_last_updated").alias("raw_source_last_updated")).distinct()
    out_meta = out_df.select("collection_id", "collected_at", "source_last_updated").distinct() \
        .join(raw_meta, "collection_id", "left")
    bad_collected = out_meta.where(~F.col("collected_at").eqNullSafe(F.col("raw_collected_at"))).count()
    check("B: collected_at mikrosaniyesi ham katmanla aynı", bad_collected == 0)
    bad_slu = out_meta.where(~F.col("source_last_updated").eqNullSafe(F.col("raw_source_last_updated"))).count()
    check("B: source_last_updated (JSON) = header", bad_slu == 0)
    bad_age = out_df.where(F.col("last_reported_age_sec") != F.unix_seconds("source_last_updated") - F.col("last_reported_raw")).count()
    bad_ts = out_df.where(F.unix_seconds("last_reported") != F.col("last_reported_raw")).count()
    check("B: last_reported = timestamp_seconds(raw), yaş = source_last_updated − raw", bad_age == 0 and bad_ts == 0)
    q = out_df.groupBy("system_id", "last_reported_quality").count().orderBy("system_id", "last_reported_quality").collect()
    q_got = defaultdict(Counter)
    for r in q:
        q_got[r["system_id"]][r["last_reported_quality"]] = r["count"]
    check("B: kalite dağılımı = referans", dict(q_got) == dict(quality),
          "; ".join(f"{s}: {dict(c)}" for s, c in sorted(q_got.items())))
    docomo_age = out_df.where((F.col("system_id") == "docomo_tokyo") & (F.col("last_reported_age_sec") != 0)).count()
    check("B: docomo'da last_reported = last_updated (yaş 0; sözleşme 7 kural 4)", docomo_age == 0)

    # ---- C. Dedup ----
    key_cids = out_df.groupBy("system_id", "source_last_updated").agg(F.countDistinct("collection_id").alias("n"))
    key_count = key_cids.count()
    check("C: anahtar başına tek collection_id", key_cids.where("n != 1").count() == 0, f"{key_count} anahtar")
    dup_station = out_df.groupBy("system_id", "station_id", "source_last_updated").count().where("count > 1").count()
    check("C: (system_id, station_id, source_last_updated) benzersiz", dup_station == 0)
    check("C: anahtar sayısı = ham katmandaki farklı anahtar sayısı", key_count == len(groups),
          f"{key_count} / {len(groups)}; mükerrer mesaj {duplicates}")

    # ---- D. Dosyalar ----
    check("D: dosya düzeni", bool(files), f"{len(files)} dosya" + (
        f": {files[0].relative_path} … {files[-1].relative_path}" if files else ""))
    check("D: collected_date = UTC tarih(collected_at); system_id bölüm kolonu değil",
          out_df.where(F.col("collected_date") != F.to_date("collected_at")).count() == 0
          and all(f.partition_dir.startswith("collected_date=") for f in files))


def main() -> int:
    paths = ss.Paths(si.DEFAULT_PROJECT_ROOT)
    spark = si.create_spark("gbfs-verify-station-status")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", str(VERIFY_SHUFFLE_PARTITIONS))
    files = si.list_output_files(paths.output_dir)
    try:
        run_checks(spark, spark.read.parquet(paths.input_dir), spark.read.parquet(paths.output_dir), files,
                   lambda f: vsi.parquet_footer(spark, f"{paths.output_dir}/{f.relative_path}"),
                   [si.DEFAULT_PROJECT_ROOT, SCRIPT_DIR])
    except Exception as exc:  # Py4JJavaError (ör. OutOfMemoryError) dahil: doğrulama eksik kaldı
        print(f"SONUÇ: TAMAMLANAMADI — {sum(ok for _, ok, _ in results)}/{len(results)} kontrol çalıştı; "
              f"{type(exc).__name__}: {str(exc).splitlines()[0][:300] if str(exc) else ''}", flush=True)
        spark.stop()
        return 1
    spark.stop()
    passed = sum(ok for _, ok, _ in results)
    print(f"SONUÇ: {passed}/{len(results)} kontrol geçti", flush=True)
    return 0 if results and passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
