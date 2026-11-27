"""Station Status işlenmiş katmanının doğrulaması (salt okunur; hiçbir şey yazmaz).

Çalıştırma (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        /opt/gbfs/docker/spark/verify_station_status.py

Beklenen çıktı, Raw Message Layer'daki orijinal JSON'lardan Python'un json modülüyle, Spark'tan ve
station_status.py'nin VARIANT kodundan bağımsız olarak yeniden hesaplanır ve işlenmiş katmanla satır satır
karşılaştırılır. Mesaj düzeyi referans doğrulayıcı ve Parquet footer okuyucu verify_station_information.py'dendir.
"""

from __future__ import annotations

import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

sys.path.insert(0, "/opt/gbfs")
from pyspark.sql import functions as F  # noqa: E402

import verify_station_information as vsi  # noqa: E402  (aynı dizin)
from src.processors import station_information as si  # noqa: E402
from src.processors import station_status as ss  # noqa: E402

results: list[bool] = []
BIGINT_MAX = 2**63 - 1
EPOCH = datetime(1970, 1, 1)


def check(name: str, ok: bool, info: str = "") -> None:
    results.append(bool(ok))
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
                  flags["is_installed"], flags["is_renting"], flags["is_returning"],
                  lr, EPOCH + timedelta(seconds=lr), age, quality)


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


def main() -> int:
    paths = ss.Paths(si.DEFAULT_PROJECT_ROOT)
    spark = si.create_spark("gbfs-verify-station-status")
    spark.sparkContext.setLogLevel("WARN")

    # ---- A. Ham katman ve beklenen çıktı ----
    raw_rows = spark.read.parquet(paths.input_dir).collect()   # _spark_metadata günlüğündeki dosyalar
    by_system = Counter(r["system_id"] for r in raw_rows)
    check("A: ham SS mesaj sayısı", len(raw_rows) > 0, f"{len(raw_rows)} {dict(sorted(by_system.items()))}")
    msg_reasons: Counter = Counter()
    groups: dict[tuple, list] = defaultdict(list)
    for r in raw_rows:
        reason, lu, stations = vsi.ref_message(r)
        msg_reasons[reason] += 1
        if reason is None:
            groups[(r["system_id"], lu)].append((r, stations))
    valid_messages = msg_reasons.pop(None, 0)
    check("A: geçerli / geçersiz mesaj", True, f"geçerli {valid_messages}, geçersiz {dict(msg_reasons) or 0}")
    conflicts = {k: sorted({g[0]["value_sha256"] for g in v}) for k, v in groups.items()
                 if len({g[0]["value_sha256"] for g in v}) > 1}
    check("C: ham katmanda aynı anahtar + farklı içerik yok", not conflicts, str(conflicts or "0 çakışma"))

    expected_rows: list[tuple] = []
    reasons: dict[str, Counter] = defaultdict(Counter)
    quality: dict[str, Counter] = defaultdict(Counter)
    selected: dict[str, tuple] = {}
    rejected_by_cid: dict[str, int] = {}
    for (system_id, lu), items in sorted(groups.items()):
        r, stations = min(items, key=lambda it: (it[0]["collected_at"], it[0]["collection_id"],
                                                 it[0]["partition"], it[0]["offset"]))
        cid = r["collection_id"]
        selected[cid] = (system_id, lu, len(stations), r["record_count"], len(items))
        rejected_by_cid[cid] = 0
        slu = EPOCH + timedelta(seconds=lu)
        for s in stations:
            reason, values = ref_station(s, lu)
            if reason is not None:
                reasons[system_id][reason] += 1
                rejected_by_cid[cid] += 1
                continue
            station_id, *rest = values
            quality[system_id][values[-1]] += 1
            expected_rows.append((system_id, station_id, cid, *rest, slu, r["collected_at"]))
    duplicates = valid_messages - len(groups)
    print(f"Snapshot anahtarı {len(groups)}, mükerrer mesaj {duplicates}", flush=True)
    for cid, (system_id, lu, n, rc, copies) in sorted(selected.items(), key=lambda kv: (kv[1][0], kv[1][1])):
        print(f"  seçilen {system_id} last_updated={lu} ({datetime.fromtimestamp(lu, tz=timezone.utc):%Y-%m-%dT%H:%M:%SZ}) "
              f"collection_id={cid}: stations {n}, record_count {rc}, kopya {copies}", flush=True)

    # ---- İşlenmiş katman ----
    files = si.list_output_files(paths.output_dir)
    out_df = spark.read.parquet(paths.output_dir)
    out = out_df.collect()
    got_rows = [tuple(r[c] for c in ss.PROCESSED_COLUMNS if c != "collected_date") for r in out]
    got_by_sys, exp_by_sys = Counter(r[0] for r in got_rows), Counter(r[0] for r in expected_rows)
    check("A: işlenmiş satır = beklenen geçerli istasyon", len(got_rows) == len(expected_rows),
          f"işlenmiş {len(got_rows)} {dict(sorted(got_by_sys.items()))}, beklenen {len(expected_rows)} "
          f"{dict(sorted(exp_by_sys.items()))}")
    check("A: reddedilen istasyon (referans)", True,
          str({s: dict(reasons.get(s, {})) or 0 for s in sorted(by_system)}))
    check("A: satırlar referansla birebir aynı (değerler, boolean, last_reported, yaş, kalite, zaman)",
          Counter(got_rows) == Counter(expected_rows),
          f"fazla {sum((Counter(got_rows) - Counter(expected_rows)).values())}, "
          f"eksik {sum((Counter(expected_rows) - Counter(got_rows)).values())}")
    written_by_cid = Counter(r["collection_id"] for r in out)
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
    exp_docks_null = sum(1 for r in expected_rows if r[4] is None)
    check("B: num_docks_available NULL = kaynakta eksik/null", (nulls["num_docks_available"] or 0) == exp_docks_null,
          f"{nulls['num_docks_available']} / {exp_docks_null}")
    footers = [vsi.parquet_footer(spark, f"{paths.output_dir}/{f.relative_path}") for f in files]
    check("B: Parquet fiziksel şeması (INT32, BOOLEAN, INT64, TIMESTAMP(MICROS, UTC))",
          bool(footers) and all(fs[0] == EXPECTED_PARQUET_SCHEMA for fs in footers))
    check("B: sıkıştırma ZSTD", bool(footers) and all(fs[1] == {"ZSTD"} for fs in footers),
          str(sorted({c for fs in footers for c in fs[1]})))
    check("B: footer satır sayıları toplamı = satır sayısı", sum(fs[2] for fs in footers) == len(out))
    raw_json_types: dict[tuple, Counter] = defaultdict(Counter)
    for (system_id, _), items in groups.items():
        for s in items[0][1]:
            for name in ss.BOOLEAN_FIELDS:
                raw_json_types[(system_id, name)][type(s.get(name)).__name__] += 1
    bool_summary = {f"{k[0]}.{k[1]}": dict(v) for k, v in sorted(raw_json_types.items()) if k[1] == "is_installed"}
    check("B: kaynak boolean tipleri (is_installed örneği; üç alan aynı)", True, str(bool_summary))
    dist = out_df.groupBy("system_id").agg(*[F.sum(F.col(n).cast("int")).alias(n) for n in ss.BOOLEAN_FIELDS],
                                           F.count("*").alias("n")).orderBy("system_id").collect()
    check("B: true sayıları (is_installed, is_renting, is_returning / satır)", True,
          "; ".join(f"{r['system_id']}: {r['is_installed']}, {r['is_renting']}, {r['is_returning']} / {r['n']}" for r in dist))
    neg = out_df.where((F.col("num_bikes_available") < 0) | (F.col("num_docks_available") < 0)).count()
    check("B: sayaçlarda negatif değer yok", neg == 0)
    raw_ts = {r["collection_id"]: r["collected_at"] for r in raw_rows}
    check("B: collected_at mikrosaniyesi ham katmanla aynı", all(r["collected_at"] == raw_ts[r["collection_id"]] for r in out))
    raw_slu = {r["collection_id"]: r["source_last_updated"] for r in raw_rows}
    check("B: source_last_updated (JSON) = header", all(r["source_last_updated"] == raw_slu[r["collection_id"]] for r in out))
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
    check("C: anahtar başına tek collection_id", key_cids.where("n != 1").count() == 0, f"{key_cids.count()} anahtar")
    dup_station = out_df.groupBy("system_id", "station_id", "source_last_updated").count().where("count > 1").count()
    check("C: (system_id, station_id, source_last_updated) benzersiz", dup_station == 0)
    check("C: anahtar sayısı = ham katmandaki farklı anahtar sayısı", key_cids.count() == len(groups),
          f"{key_cids.count()} / {len(groups)}; mükerrer mesaj {duplicates}")

    # ---- D. Dosyalar ----
    check("D: dosya düzeni", bool(files), ", ".join(f.relative_path for f in files))
    check("D: collected_date = UTC tarih(collected_at); system_id bölüm kolonu değil",
          out_df.where(F.col("collected_date") != F.to_date("collected_at")).count() == 0
          and all(f.partition_dir.startswith("collected_date=") for f in files))
    spark.stop()
    print(f"SONUÇ: {sum(results)}/{len(results)} kontrol geçti", flush=True)
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
