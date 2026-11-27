"""Station Information akışının uçtan uca testi (yalnızca container'ın /tmp dizinine yazar).

Çalıştırma (proje kökünde, PowerShell):
    docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
        /opt/gbfs/docker/spark/e2e_station_information.py

Proje verisine, checkpoint'lere ve Kafka'ya dokunmaz. Sentetik bir Raw Message Layer /tmp/gbfs-si-e2e altında
oluşturulur ve src/processors/station_information.py'nin gerçek foreachBatch akışı bu dizinler üzerinde
çalıştırılır: dedup, geçersiz kayıtlar, tekrar çalıştırma, replay ile gelen eski kopya, çakışmada durma,
yarıda kalmış batch dosyasının yeniden yazılması ve checkpoint/çıktı tutarsızlığı.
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

ROOT = "/tmp/gbfs-si-e2e"
T0 = datetime(2026, 11, 26, 19, 42, 44, tzinfo=timezone.utc)
results: list[bool] = []


def check(name: str, ok: bool, info: str = "") -> None:
    results.append(bool(ok))
    print(f"[{'OK  ' if ok else 'HATA'}] {name}" + (f" — {info}" if info else ""), flush=True)


def body(stations, last_updated: datetime) -> bytes:
    return json.dumps({"last_updated": int(last_updated.timestamp()), "ttl": 60, "version": "2.3",
                       "data": {"stations": stations}}, separators=(",", ":")).encode("utf-8")


def st(sid, capacity=10, **over):
    s = {"station_id": sid, "name": f"İstasyon {sid}", "lat": 40.5, "lon": -73.9}
    if capacity is not ...:                                              # ...: capacity alanı yok
        s["capacity"] = capacity
    s.update(over)
    return s


_offset = iter(range(10_000))


def raw(value: bytes, system_id: str, cid: str, collected_at: datetime, sha256_valid: bool = True):
    sha = hashlib.sha256(value).hexdigest()
    v = dict(topic="gbfs.station_information.raw", partition=0, offset=next(_offset), kafka_timestamp=collected_at,
             key=system_id, value=value, headers=[], collection_id=cid, system_id=system_id,
             feed_name="station_information", feed_url="https://example.test", gbfs_version="2.3", language="en",
             raw_file="f.json", content_sha256=sha, collected_at=collected_at, source_last_updated=None,
             http_status=200, ttl=60, record_count=len(json.loads(value)["data"]["stations"]), value_sha256=sha,
             sha256_valid=sha256_valid, collected_date=collected_at.date())
    return tuple(v[f.name] for f in si.RAW_SCHEMA.fields)


def add_raw_file(spark, root: str, rows) -> None:
    (spark.createDataFrame(rows, si.RAW_SCHEMA).coalesce(1).write.mode("append")
     .partitionBy("collected_date").parquet(si.Paths(root).input_dir))


def run(spark, root: str):
    paths = si.Paths(root)
    writer = si.StationInformationBatchWriter(paths, log=lambda line: print(f"      [si] {line}", flush=True))
    try:
        si.preflight(paths)
        query = si.start_query(spark, paths, writer, si.DEFAULT_MAX_FILES_PER_TRIGGER)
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
    return spark.read.parquet(si.Paths(root).output_dir).withColumn("file", F.col("_metadata.file_name"))


def main() -> int:
    shutil.rmtree(ROOT, ignore_errors=True)
    spark = si.create_spark("gbfs-si-e2e")
    spark.sparkContext.setLogLevel("ERROR")
    paths = si.Paths(ROOT)

    print("== 1. İlk çalıştırma: 3 aynı kopya, 1 geçersiz mesaj, geçersiz istasyonlar", flush=True)
    k1 = body([st("a"), st("b")], T0)
    k2 = body([st("1"), st("2", capacity=0), st("3", capacity="12"), st("4", lat=None), st("5", capacity=...)], T0)
    add_raw_file(spark, ROOT, [
        raw(k1, "citi_bike", "c-late", T0 + timedelta(seconds=90)),
        raw(k1, "citi_bike", "c-first", T0 + timedelta(seconds=30)),
        raw(k1, "citi_bike", "c-mid", T0 + timedelta(seconds=60)),
        raw(k2, "bicing", "b-1", T0 + timedelta(seconds=10)),
        raw(k1, "docomo_tokyo", "d-bad", T0, sha256_valid=False),
    ])
    writer, error = run(spark, ROOT)
    check("1: query başarılı", error is None, str(error or ""))
    s = writer.summaries[0] if writer.summaries else None
    check("1: tek batch (batch 0)", [x.batch_id for x in writer.summaries] == [0])
    check("1: 2 yeni snapshot, 2 batch içi mükerrer, 1 geçersiz mesaj (sha256_invalid)",
          s is not None and len(s.plan.selected) == 2 and len(s.plan.duplicates_in_batch) == 2
          and [m.reject_reason for m in s.plan.rejected_messages] == ["sha256_invalid"])
    check("1: geçersiz istasyonlar nedenleriyle sayıldı",
          s is not None and dict(s.rows_rejected) == {"invalid_type_capacity": 1, "missing_lat": 1},
          str(dict(s.rows_rejected)) if s else "")
    out = output(spark, ROOT).collect()
    check("1: yazılan satır 2 + 3", len(out) == 5, str(len(out)))
    check("1: aynı içerikten en erken collected_at seçildi (c-first)",
          {r["collection_id"] for r in out if r["system_id"] == "citi_bike"} == {"c-first"})
    caps = {r["station_id"]: r["capacity"] for r in out if r["system_id"] == "bicing"}
    check("1: capacity 0 korundu, eksik capacity NULL", caps == {"1": 10, "2": 0, "5": None}, str(caps))
    files1 = si.list_output_files(paths.output_dir)
    check("1: dosya düzeni", [f.relative_path for f in files1] == ["collected_date=2026-11-26/batch-000000.zstd.parquet"])
    check("1: staging temizlendi", not os.path.exists(f"{ROOT}/data/processed/_staging"))

    print("== 2. Yeni veri yokken tekrar çalıştırma", flush=True)
    before_out, before_ckpt = tree_hashes(paths.output_dir), tree_hashes(paths.checkpoint_dir)
    writer, error = run(spark, ROOT)
    check("2: query başarılı ve batch yok", error is None and writer.summaries == [], str(error or ""))
    check("2: çıktı dosyaları ve hash'leri aynı", tree_hashes(paths.output_dir) == before_out)
    check("2: checkpoint dosyaları aynı", tree_hashes(paths.checkpoint_dir) == before_ckpt)

    print("== 3. Replay: daha erken collected_at'li eski kopya + yeni anahtar başka tarihte", flush=True)
    t_prev = T0 - timedelta(days=1)
    add_raw_file(spark, ROOT, [
        raw(k1, "citi_bike", "c-replayed", T0 - timedelta(seconds=5)),
        raw(body([st("a"), st("b"), st("c")], t_prev), "citi_bike", "c-prev", t_prev + timedelta(seconds=20)),
    ])
    writer, error = run(spark, ROOT)
    # İki tarih → ham katmanda iki dosya → maxFilesPerTrigger=1 ile iki batch
    check("3: query başarılı, batch 1 ve 2", error is None and [x.batch_id for x in writer.summaries] == [1, 2],
          str(error or ""))
    check("3: eski kopya önceden yazılmış mükerrer sayıldı (watermark yok, sessiz eleme yok)",
          [m.collection_id for x in writer.summaries for m in x.plan.duplicates_of_written] == ["c-replayed"]
          and sum(len(x.plan.selected) for x in writer.summaries) == 1)
    files3 = si.list_output_files(paths.output_dir)
    check("3: yeni anahtar kendi tarih bölümüne yazıldı", [f.relative_path for f in files3] == [
        "collected_date=2026-11-25/batch-000001.zstd.parquet", "collected_date=2026-11-26/batch-000000.zstd.parquet"])
    check("3: batch 0 dosyası değişmedi",
          tree_hashes(paths.output_dir)["collected_date=2026-11-26/batch-000000.zstd.parquet"]
          == before_out["collected_date=2026-11-26/batch-000000.zstd.parquet"])
    out = output(spark, ROOT)
    dup_keys = out.groupBy("system_id", "station_id", "source_last_updated").count().where("count > 1").count()
    check("3: (system_id, station_id, source_last_updated) benzersiz", dup_keys == 0)
    check("3: anahtar başına tek collection_id",
          out.groupBy("system_id", "source_last_updated").agg(F.countDistinct("collection_id").alias("n"))
          .where("n > 1").count() == 0)
    bad_dates = out.where(F.col("collected_date") != F.to_date("collected_at")).count()
    check("3: collected_date = UTC tarih(collected_at)", bad_dates == 0)

    print("== 4. Aynı anahtar, farklı içerik: query durmalı, hiçbir şey yazılmamalı", flush=True)
    before_out = tree_hashes(paths.output_dir)
    commits_before = sorted(os.listdir(f"{paths.checkpoint_dir}/commits"))
    add_raw_file(spark, ROOT, [raw(body([st("a"), st("b", capacity=11)], T0), "citi_bike", "c-conflict",
                                   T0 + timedelta(hours=1))])
    writer, error = run(spark, ROOT)
    check("4: query hata verdi (SnapshotConflictError)",
          error is not None and "Veri tutarsızlığı" in str(error), type(error).__name__ if error else "")
    check("4: çıktı değişmedi", tree_hashes(paths.output_dir) == before_out)
    check("4: checkpoint commit ilerlemedi", sorted(os.listdir(f"{paths.checkpoint_dir}/commits")) == commits_before)
    check("4: staging kalmadı", not os.path.exists(f"{ROOT}/data/processed/_staging"))
    writer, error = run(spark, ROOT)
    check("4: tekrar çalıştırmada aynı hata (deterministik)",
          error is not None and "c-conflict" in str(error) and tree_hashes(paths.output_dir) == before_out)

    print("== 5. Yarıda kalmış batch dosyası ve checkpoint/çıktı tutarsızlığı", flush=True)
    root2 = ROOT + "-2"
    shutil.rmtree(root2, ignore_errors=True)
    p2 = si.Paths(root2)
    add_raw_file(spark, root2, [raw(k1, "citi_bike", "x-1", T0)])
    writer, error = run(spark, root2)
    check("5: batch 0 başarılı", error is None and [x.batch_id for x in writer.summaries] == [0], str(error or ""))
    leftover = f"{p2.output_dir}/collected_date=2026-11-25/batch-000001.zstd.parquet"
    os.makedirs(os.path.dirname(leftover), exist_ok=True)
    with open(leftover, "wb") as f:
        f.write(b"yarim kalmis yazim")                                   # çökmüş bir denemenin izi
    add_raw_file(spark, root2, [raw(body([st("z")], t_prev), "citi_bike", "x-2", t_prev)])
    writer, error = run(spark, root2)
    check("5: batch 1 başarılı, kalan dosya aynı adla yeniden yazıldı",
          error is None and writer.summaries and writer.summaries[0].replaced_leftovers ==
          ["collected_date=2026-11-25/batch-000001.zstd.parquet"], str(error or ""))
    rows = spark.read.parquet(leftover).collect()
    check("5: yeniden yazılan dosya geçerli Parquet", [r["station_id"] for r in rows] == ["z"])
    ahead = f"{p2.output_dir}/collected_date=2026-11-26/batch-000009.zstd.parquet"
    shutil.copy(leftover, ahead)
    add_raw_file(spark, root2, [raw(body([st("y")], T0 + timedelta(days=1)), "citi_bike", "x-3",
                                    T0 + timedelta(days=1))])
    snapshot = tree_hashes(p2.output_dir)
    writer, error = run(spark, root2)
    check("5: ileri batch dosyası varken query durdu", error is not None and "ileri batch" in str(error),
          type(error).__name__ if error else "")
    check("5: çıktıya dokunulmadı", tree_hashes(p2.output_dir) == snapshot)
    os.remove(ahead)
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
