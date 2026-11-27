"""Station Status akışının uçtan uca testi (yalnızca container'ın /tmp dizinine yazar).

Çalıştırma (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        /opt/gbfs/docker/spark/e2e_station_status.py

Proje verisine, checkpoint'lere ve Kafka'ya dokunmaz. Sentetik bir Raw Message Layer /tmp/gbfs-ss-e2e altında
oluşturulur ve src/processors/station_status.py'nin gerçek foreachBatch akışı bu dizinler üzerinde çalıştırılır.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, "/opt/gbfs")
from pyspark.sql import functions as F  # noqa: E402

from src.processors import station_information as si  # noqa: E402
from src.processors import station_status as ss  # noqa: E402

ROOT = "/tmp/gbfs-ss-e2e"
T0 = datetime(2026, 11, 26, 19, 42, 45, tzinfo=timezone.utc)
LU = int(T0.timestamp())
results: list[bool] = []


def check(name: str, ok: bool, info: str = "") -> None:
    results.append(bool(ok))
    print(f"[{'OK  ' if ok else 'HATA'}] {name}" + (f" — {info}" if info else ""), flush=True)


def st(sid, **over):
    s = {"station_id": sid, "num_bikes_available": 3, "num_docks_available": 7, "is_installed": 1,
         "is_renting": True, "is_returning": False, "last_reported": LU - 60}
    for k, v in over.items():
        if v is ...:
            s.pop(k, None)
        else:
            s[k] = v
    return s


def body(stations, last_updated: datetime) -> bytes:
    return json.dumps({"last_updated": int(last_updated.timestamp()), "ttl": 60, "version": "2.3",
                       "data": {"stations": stations}}, separators=(",", ":")).encode("utf-8")


_offset = iter(range(10_000))


def raw(value: bytes, system_id: str, cid: str, collected_at: datetime, sha256_valid: bool = True):
    sha = hashlib.sha256(value).hexdigest()
    v = dict(topic="gbfs.station_status.raw", partition=0, offset=next(_offset), kafka_timestamp=collected_at,
             key=system_id, value=value, headers=[], collection_id=cid, system_id=system_id,
             feed_name="station_status", feed_url="https://example.test", gbfs_version="2.3", language="en",
             raw_file="f.json", content_sha256=sha, collected_at=collected_at, source_last_updated=None,
             http_status=200, ttl=60, record_count=len(json.loads(value)["data"]["stations"]), value_sha256=sha,
             sha256_valid=sha256_valid, collected_date=collected_at.date())
    return tuple(v[f.name] for f in si.RAW_SCHEMA.fields)


def add_raw_file(spark, root: str, rows) -> None:
    (spark.createDataFrame(rows, si.RAW_SCHEMA).coalesce(1).write.mode("append")
     .partitionBy("collected_date").parquet(ss.Paths(root).input_dir))


def run(spark, root: str):
    paths = ss.Paths(root)
    writer = ss.StationStatusBatchWriter(paths, log=lambda line: print(f"      [ss] {line}", flush=True))
    try:
        si.preflight(paths)
        query = ss.start_query(spark, paths, writer, si.DEFAULT_MAX_FILES_PER_TRIGGER)
        query.awaitTermination()
        error = query.exception()
    except Exception as exc:
        error = exc
    return writer, error


def tree_hashes(path: str) -> dict[str, str]:
    out = {}
    for base, _, names in os.walk(path):
        for name in names:
            full = os.path.join(base, name)
            with open(full, "rb") as f:
                out[os.path.relpath(full, path)] = hashlib.sha256(f.read()).hexdigest()
    return out


def output(spark, root: str):
    return spark.read.parquet(ss.Paths(root).output_dir)


def main() -> int:
    shutil.rmtree(ROOT, ignore_errors=True)
    spark = si.create_spark("gbfs-ss-e2e")
    spark.sparkContext.setLogLevel("ERROR")
    paths = ss.Paths(ROOT)

    print("== 1. İlk çalıştırma: aynı içerikli kopyalar, geçersiz mesaj, geçersiz istasyonlar", flush=True)
    k1 = body([st("a"), st("b", is_installed=0, last_reported=LU - 90000)], T0)
    k2 = body([st("1", num_docks_available=...), st("2", is_renting="1"), st("3", num_bikes_available=-1),
               st("4", last_reported=(LU - 60) * 1000), st("5", last_reported=86400), st("6", is_returning=2)], T0)
    add_raw_file(spark, ROOT, [
        raw(k1, "citi_bike", "c-late", T0 + timedelta(seconds=90)),
        raw(k1, "citi_bike", "c-first", T0 + timedelta(seconds=30)),
        raw(k1, "citi_bike", "c-mid", T0 + timedelta(seconds=60)),
        raw(k2, "bicing", "b-1", T0 + timedelta(seconds=10)),
        raw(k1, "docomo_tokyo", "d-bad", T0, sha256_valid=False),
    ])
    writer, error = run(spark, ROOT)
    check("1: query başarılı, tek batch", error is None and [s.batch_id for s in writer.summaries] == [0],
          str(error or ""))
    s = writer.summaries[0] if writer.summaries else None
    check("1: 2 snapshot, 2 batch içi mükerrer, 1 geçersiz mesaj",
          s is not None and len(s.plan.selected) == 2 and len(s.plan.duplicates_in_batch) == 2
          and [m.reject_reason for m in s.plan.rejected_messages] == ["sha256_invalid"])
    expected_rejects = {"invalid_type_is_renting": 1, "negative_num_bikes_available": 1,
                        "last_reported_out_of_range": 1, "invalid_value_is_returning": 1}
    check("1: geçersiz istasyonlar nedenleriyle sayıldı", s is not None and dict(s.rows_rejected) == expected_rejects,
          str(dict(s.rows_rejected)) if s else "")
    out = {(r["system_id"], r["station_id"]): r for r in output(spark, ROOT).collect()}
    check("1: yazılan satır 2 + 2", len(out) == 4, str(sorted(out)))
    check("1: en erken collected_at seçildi (c-first)",
          {r["collection_id"] for k, r in out.items() if k[0] == "citi_bike"} == {"c-first"})
    a, b = out.get(("citi_bike", "a")), out.get(("citi_bike", "b"))
    check("1: 1/0 → true/false, JSON boolean korunur",
          a is not None and b is not None and (a["is_installed"], b["is_installed"], a["is_renting"],
                                               a["is_returning"]) == (True, False, True, False))
    check("1: kalite OK / STALE / ANOMALOUS ve yaş = source_last_updated − raw",
          a is not None and (a["last_reported_quality"], a["last_reported_age_sec"]) == ("OK", 60)
          and (b["last_reported_quality"], b["last_reported_age_sec"]) == ("STALE", 90000)
          and out[("bicing", "5")]["last_reported_quality"] == "ANOMALOUS"
          and out[("bicing", "5")]["last_reported_raw"] == 86400)
    check("1: eksik num_docks_available NULL", out[("bicing", "1")]["num_docks_available"] is None)
    check("1: kalite özeti", s is not None and sum((q for q in s.quality.values()), start=__import__("collections").Counter())
          == {"OK": 2, "STALE": 1, "ANOMALOUS": 1}, str(s.quality if s else ""))
    check("1: dosya düzeni", [f.relative_path for f in si.list_output_files(paths.output_dir)]
          == ["collected_date=2026-11-26/batch-000000.zstd.parquet"])
    check("1: staging temizlendi", not os.path.exists(f"{ROOT}/data/processed/_staging"))

    print("== 2. Yeni veri yokken tekrar çalıştırma", flush=True)
    before_out, before_ckpt = tree_hashes(paths.output_dir), tree_hashes(paths.checkpoint_dir)
    writer, error = run(spark, ROOT)
    check("2: batch yok, çıktı ve checkpoint hash'leri aynı",
          error is None and writer.summaries == [] and tree_hashes(paths.output_dir) == before_out
          and tree_hashes(paths.checkpoint_dir) == before_ckpt, str(error or ""))

    print("== 3. Replay: daha erken collected_at'li eski kopya + başka tarihte yeni anahtar", flush=True)
    t_prev = T0 - timedelta(days=1)
    add_raw_file(spark, ROOT, [raw(k1, "citi_bike", "c-replayed", T0 - timedelta(seconds=5))])
    add_raw_file(spark, ROOT, [raw(body([st("a")], t_prev), "citi_bike", "c-prev", t_prev + timedelta(seconds=20))])
    writer, error = run(spark, ROOT)
    check("3: query başarılı, batch 1 ve 2", error is None and [x.batch_id for x in writer.summaries] == [1, 2],
          str(error or ""))
    check("3: eski kopya önceden yazılmış mükerrer sayıldı",
          [m.collection_id for x in writer.summaries for m in x.plan.duplicates_of_written] == ["c-replayed"])
    files = [f.relative_path for f in si.list_output_files(paths.output_dir)]
    check("3: yeni anahtar kendi tarih bölümünde", files == ["collected_date=2026-11-25/batch-000002.zstd.parquet",
                                                         "collected_date=2026-11-26/batch-000000.zstd.parquet"], str(files))
    check("3: batch 0 dosyası değişmedi", tree_hashes(paths.output_dir)[
        "collected_date=2026-11-26/batch-000000.zstd.parquet"] == before_out["collected_date=2026-11-26/batch-000000.zstd.parquet"])
    df = output(spark, ROOT)
    check("3: (system_id, station_id, source_last_updated) benzersiz",
          df.groupBy("system_id", "station_id", "source_last_updated").count().where("count > 1").count() == 0)
    check("3: collected_date = UTC tarih(collected_at)", df.where(F.col("collected_date") != F.to_date("collected_at")).count() == 0)

    print("== 4. Aynı anahtar, farklı içerik: query durmalı", flush=True)
    before_out = tree_hashes(paths.output_dir)
    commits = sorted(os.listdir(f"{paths.checkpoint_dir}/commits"))
    add_raw_file(spark, ROOT, [raw(body([st("a", num_bikes_available=9), st("b")], T0), "citi_bike", "c-conflict",
                                   T0 + timedelta(hours=1))])
    writer, error = run(spark, ROOT)
    check("4: SnapshotConflictError", error is not None and "Veri tutarsızlığı" in str(error))
    check("4: çıktı ve commit'ler değişmedi", tree_hashes(paths.output_dir) == before_out
          and sorted(os.listdir(f"{paths.checkpoint_dir}/commits")) == commits)
    writer, error = run(spark, ROOT)
    check("4: tekrar çalıştırmada aynı hata", error is not None and "c-conflict" in str(error))

    print("== 5. Yarıda kalmış batch dosyası, ileri batch dosyası, checkpoint'siz çıktı", flush=True)
    root2 = ROOT + "-2"
    shutil.rmtree(root2, ignore_errors=True)
    p2 = ss.Paths(root2)
    add_raw_file(spark, root2, [raw(k1, "citi_bike", "x-1", T0)])
    _, error = run(spark, root2)
    leftover = f"{p2.output_dir}/collected_date=2026-11-25/batch-000001.zstd.parquet"
    os.makedirs(os.path.dirname(leftover), exist_ok=True)
    with open(leftover, "wb") as f:
        f.write(b"yarim kalmis yazim")
    add_raw_file(spark, root2, [raw(body([st("z")], t_prev), "citi_bike", "x-2", t_prev)])
    writer, error = run(spark, root2)
    check("5: kalan dosya aynı adla yeniden yazıldı", error is None and writer.summaries
          and writer.summaries[0].replaced_leftovers == ["collected_date=2026-11-25/batch-000001.zstd.parquet"]
          and [r["station_id"] for r in spark.read.parquet(leftover).collect()] == ["z"], str(error or ""))
    shutil.copy(leftover, f"{p2.output_dir}/collected_date=2026-11-26/batch-000009.zstd.parquet")
    add_raw_file(spark, root2, [raw(body([st("y")], T0 + timedelta(days=1)), "citi_bike", "x-3", T0 + timedelta(days=1))])
    snap = tree_hashes(p2.output_dir)
    _, error = run(spark, root2)
    check("5: ileri batch dosyası varken durdu, çıktıya dokunulmadı",
          error is not None and "ileri batch" in str(error) and tree_hashes(p2.output_dir) == snap)
    os.remove(f"{p2.output_dir}/collected_date=2026-11-26/batch-000009.zstd.parquet")
    shutil.rmtree(p2.checkpoint_dir)
    _, error = run(spark, root2)
    check("5: checkpoint silinmiş, çıktı duruyorsa preflight durdurur",
          isinstance(error, si.OutputStateError) and "birlikte" in str(error))

    spark.stop()
    shutil.rmtree(ROOT, ignore_errors=True)
    shutil.rmtree(root2, ignore_errors=True)
    print(f"SONUÇ: {sum(results)}/{len(results)} kontrol geçti", flush=True)
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
