"""Station Information işlenmiş katmanının doğrulaması (salt okunur; hiçbir şey yazmaz).

Çalıştırma (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        /opt/gbfs/docker/spark/verify_station_information.py

Beklenen çıktı, Raw Message Layer'daki orijinal JSON'lardan Python'un json modülüyle, Spark'tan ve
station_information.py'nin VARIANT kodundan bağımsız olarak yeniden hesaplanır. Sonra işlenmiş katmanla
satır satır karşılaştırılır. Parquet fiziksel tipleri dosya footer'larından okunur.
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

sys.path.insert(0, "/opt/gbfs")
from pyspark.sql import functions as F  # noqa: E402

from src.processors import station_information as si  # noqa: E402

results: list[bool] = []


def check(name: str, ok: bool, info: str = "") -> None:
    results.append(bool(ok))
    print(f"[{'OK  ' if ok else 'HATA'}] {name}" + (f" — {info}" if info else ""), flush=True)


# ---- Bağımsız referans doğrulayıcı (sözleşme 3, 6.2, 8.1, 13.3) ----

def _num(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def ref_station(s):
    """(neden, satır değerleri) — neden None ise geçerli."""
    if not isinstance(s, dict):
        return "invalid_type_station", None
    for k in ("station_id", "name"):
        if s.get(k) is None:
            return f"missing_{k}", None
        if not isinstance(s[k], str):
            return f"invalid_type_{k}", None
    for k, bound in (("lat", 90), ("lon", 180)):
        if s.get(k) is None:
            return f"missing_{k}", None
        if not _num(s[k]):
            return f"invalid_type_{k}", None
        if not -bound <= float(s[k]) <= bound:
            return f"{k}_out_of_range", None
    cap = s.get("capacity")
    if cap is not None:
        if not (isinstance(cap, int) and not isinstance(cap, bool) and cap <= si.INT_MAX):
            return "invalid_type_capacity", None
        if cap < 0:
            return "negative_capacity", None
    return None, (s["station_id"], s["name"], float(s["lat"]), float(s["lon"]), cap)


def ref_message(r):
    """(neden, last_updated, stations)"""
    value = None if r["value"] is None else bytes(r["value"])
    if value is None or hashlib.sha256(value).hexdigest() != r["content_sha256"]:
        return "sha256_invalid", None, None
    if r["system_id"] is None:
        return "missing_system_id", None, None
    if r["system_id"] not in si.SYSTEM_IDS:
        return "unknown_system_id", None, None
    if r["collection_id"] is None:
        return "missing_collection_id", None, None
    if r["collected_at"] is None:
        return "missing_collected_at", None, None
    try:
        doc = json.loads(value)
    except ValueError:
        return "invalid_json", None, None
    lu = doc.get("last_updated") if isinstance(doc, dict) else None
    if lu is None:
        return "missing_last_updated", None, None
    if not (isinstance(lu, int) and not isinstance(lu, bool)):
        return "invalid_type_last_updated", None, None
    stations = (doc.get("data") or {}).get("stations") if isinstance(doc.get("data"), dict) else None
    if stations is None:
        return "missing_stations", None, None
    if not isinstance(stations, list):
        return "invalid_type_stations", None, None
    return None, lu, stations


def parquet_footer(spark, path: str) -> tuple[str, set[str], int]:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    reader = jvm.org.apache.parquet.hadoop.ParquetFileReader.open(
        jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(jvm.org.apache.hadoop.fs.Path(path), conf))
    try:
        footer = reader.getFooter()
        schema = footer.getFileMetaData().getSchema().toString()
        codecs = {str(c.getCodec().toString()) for b in footer.getBlocks() for c in b.getColumns()}
        rows = sum(b.getRowCount() for b in footer.getBlocks())
    finally:
        reader.close()
    return schema, codecs, rows


def main() -> int:
    paths = si.Paths(si.DEFAULT_PROJECT_ROOT)
    spark = si.create_spark("gbfs-verify-station-information")
    spark.sparkContext.setLogLevel("WARN")

    # ---- A. Ham katman ve beklenen çıktı ----
    raw_rows = spark.read.parquet(paths.input_dir).collect()   # _spark_metadata günlüğündeki dosyalar
    print(f"Raw Message Layer / station_information: {len(raw_rows)} mesaj", flush=True)
    by_system = Counter(r["system_id"] for r in raw_rows)
    check("A: ham SI mesaj sayısı", len(raw_rows) > 0, f"{len(raw_rows)} {dict(sorted(by_system.items()))}")
    msg_reasons: Counter = Counter()
    groups: dict[tuple, list] = defaultdict(list)
    for r in raw_rows:
        reason, lu, stations = ref_message(r)
        msg_reasons[reason] += 1
        if reason is None:
            groups[(r["system_id"], lu)].append((r, stations))
    valid_messages = msg_reasons.pop(None, 0)
    check("A: geçerli mesaj sayısı", True, f"geçerli {valid_messages}, geçersiz {dict(msg_reasons) or 0}")
    conflicts = {k: {g[0]["value_sha256"] for g in v} for k, v in groups.items()
                 if len({g[0]["value_sha256"] for g in v}) > 1}
    check("C: ham katmanda aynı anahtar + farklı içerik yok", not conflicts, str(conflicts or "0 çakışma"))

    expected_rows: list[tuple] = []
    station_reasons: dict[str, Counter] = defaultdict(Counter)
    selected: dict[str, tuple] = {}
    rejected_by_cid: dict[str, int] = {}
    for (system_id, lu), items in sorted(groups.items()):
        r, stations = min(items, key=lambda it: (it[0]["collected_at"], it[0]["collection_id"],
                                                 it[0]["partition"], it[0]["offset"]))
        selected[r["collection_id"]] = (system_id, lu, len(stations), r["record_count"], len(items))
        slu = datetime.fromtimestamp(lu, tz=timezone.utc).replace(tzinfo=None)
        rejected_by_cid[r["collection_id"]] = 0
        for s in stations:
            reason, values = ref_station(s)
            station_reasons[system_id][reason] += 1
            rejected_by_cid[r["collection_id"]] += reason is not None
            if reason is None:
                expected_rows.append((system_id, *values, slu, r["collection_id"], r["collected_at"]))
    duplicates = valid_messages - len(groups)
    print(f"Snapshot anahtarı {len(groups)}, mükerrer mesaj {duplicates}", flush=True)
    for cid, (system_id, lu, n, record_count, copies) in sorted(selected.items(), key=lambda kv: (kv[1][0], kv[1][1])):
        print(f"  seçilen {system_id} last_updated={lu} ({datetime.fromtimestamp(lu, tz=timezone.utc):%Y-%m-%dT%H:%M:%SZ}) "
              f"collection_id={cid}: stations {n}, record_count {record_count}, kopya {copies}", flush=True)

    # ---- İşlenmiş katman ----
    files = si.list_output_files(paths.output_dir)
    out_df = spark.read.parquet(paths.output_dir)
    out = out_df.collect()
    got_rows = [(r["system_id"], r["station_id"], r["name"], r["lat"], r["lon"], r["capacity"],
                 r["source_last_updated"], r["collection_id"], r["collected_at"]) for r in out]
    exp_by_sys = Counter(r[0] for r in expected_rows)
    got_by_sys = Counter(r[0] for r in got_rows)
    rejected = {s: {k: v for k, v in c.items() if k is not None} for s, c in station_reasons.items()}
    check("A: işlenmiş satır sayısı = beklenen geçerli istasyon sayısı", len(got_rows) == len(expected_rows),
          f"işlenmiş {len(got_rows)} {dict(sorted(got_by_sys.items()))}, beklenen {len(expected_rows)} "
          f"{dict(sorted(exp_by_sys.items()))}")
    check("A: geçersiz istasyon (referans doğrulayıcı)", True,
          str({s: (r or 0) for s, r in sorted(rejected.items())}))
    check("A: satırlar referansla birebir aynı (değer, tip, collection_id, zaman)",
          Counter(got_rows) == Counter(expected_rows),
          f"fazla {sum((Counter(got_rows) - Counter(expected_rows)).values())}, "
          f"eksik {sum((Counter(expected_rows) - Counter(got_rows)).values())}")
    written_by_cid = Counter(r["collection_id"] for r in out)
    check("A: yalnızca seçilen snapshot'lar yazıldı", set(written_by_cid) == set(selected),
          f"{len(written_by_cid)} collection_id")
    diffs = {cid: v[3] - written_by_cid.get(cid, 0) for cid, v in selected.items()}
    check("A: record_count − yazılan satır = reddedilen, snapshot bazında (sözleşme 6.2 kural 2)",
          all(diffs[cid] == rejected_by_cid[cid] for cid in diffs) and all(v[3] == v[2] for v in selected.values()),
          f"fark değerleri {sorted(set(diffs.values()))}; record_count = len(stations) her snapshot'ta")

    # ---- B. Şema ----
    types = [(f.name, f.dataType) for f in out_df.schema.fields]
    check("B: Spark şeması (kolon sırası dahil)", types == [(f.name, f.dataType) for f in si.PROCESSED_SCHEMA],
          ", ".join(f"{n} {t.simpleString()}" for n, t in types))
    nulls = out_df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in si.PROCESSED_COLUMNS]).collect()[0]
    check("B: zorunlu kolonlarda NULL yok", all((nulls[c] or 0) == 0 for c in si.REQUIRED_COLUMNS),
          str({c: nulls[c] for c in si.PROCESSED_COLUMNS}))
    exp_cap_null = sum(1 for r in expected_rows if r[5] is None)
    check("B: capacity NULL sayısı = kaynakta eksik/null capacity", (nulls["capacity"] or 0) == exp_cap_null,
          f"{nulls['capacity']} / {exp_cap_null}; capacity=0 satır {sum(1 for r in got_rows if r[5] == 0)}")
    expected_schema = ("message spark_schema {\n  optional binary system_id (STRING);\n"
                       "  optional binary station_id (STRING);\n  optional binary name (STRING);\n"
                       "  optional double lat;\n  optional double lon;\n  optional int32 capacity;\n"
                       "  optional int64 source_last_updated (TIMESTAMP(MICROS,true));\n"
                       "  optional binary collection_id (STRING);\n"
                       "  optional int64 collected_at (TIMESTAMP(MICROS,true));\n}\n")
    footers = [parquet_footer(spark, f"{paths.output_dir}/{f.relative_path}") for f in files]
    check("B: Parquet fiziksel şeması (INT64 TIMESTAMP(MICROS, UTC), INT32, DOUBLE, BYTE_ARRAY UTF8)",
          bool(footers) and all(fs[0] == expected_schema for fs in footers), footers[0][0].replace("\n", " ") if footers else "")
    check("B: sıkıştırma ZSTD", bool(footers) and all(fs[1] == {"ZSTD"} for fs in footers),
          str(sorted({c for fs in footers for c in fs[1]})))
    check("B: footer satır sayıları toplamı = satır sayısı", sum(fs[2] for fs in footers) == len(out))
    raw_ts = {r["collection_id"]: r["collected_at"] for r in raw_rows}
    micro = sum(1 for r in out if r["collected_at"].microsecond != 0)
    check("B: collected_at mikrosaniyesi ham katmanla aynı",
          all(r["collected_at"] == raw_ts[r["collection_id"]] for r in out), f"mikrosaniyesi sıfır olmayan satır {micro}")
    raw_slu = {r["collection_id"]: r["source_last_updated"] for r in raw_rows}
    check("B: source_last_updated (JSON last_updated) = source_last_updated header'ı",
          all(r["source_last_updated"] == raw_slu[r["collection_id"]] for r in out))

    # ---- C. Dedup ----
    key_cids = out_df.groupBy("system_id", "source_last_updated").agg(F.countDistinct("collection_id").alias("n"))
    check("C: (system_id, source_last_updated) anahtarı tek snapshot'a (tek collection_id) karşılık geliyor",
          key_cids.where("n != 1").count() == 0, f"{key_cids.count()} anahtar")
    dup_station = out_df.groupBy("system_id", "station_id", "source_last_updated").count().where("count > 1").count()
    check("C: (system_id, station_id, source_last_updated) benzersiz", dup_station == 0, f"tekrar eden {dup_station}")
    check("C: anahtar sayısı = ham katmandaki farklı anahtar sayısı", key_cids.count() == len(groups),
          f"{key_cids.count()} / {len(groups)}; mükerrer mesaj {duplicates}")

    # ---- D. Dosyalar ve bölümleme ----
    check("D: dosya düzeni collected_date=YYYY-MM-DD/batch-NNNNNN.zstd.parquet",
          bool(files), ", ".join(f.relative_path for f in files))
    bad_dates = out_df.where(F.col("collected_date") != F.to_date("collected_at")).count()
    check("D: collected_date = UTC tarih(collected_at); system_id bölüm kolonu değil", bad_dates == 0
          and all(f.partition_dir.startswith("collected_date=") for f in files))
    spark.stop()
    print(f"SONUÇ: {sum(results)}/{len(results)} kontrol geçti", flush=True)
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
