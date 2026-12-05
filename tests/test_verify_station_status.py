"""docker/spark/verify_station_status.py: ölçeklenebilir Station Status doğrulaması (Gün 10.3).

Yerel SparkSession ile çalışır; dosya yazmaz, Kafka'ya bağlanmaz. Ham mesajlar bellekte üretilir, işlenmiş katman
üretim kodunun kendisiyle (station_status.build_station_frame) hesaplanır. Parquet footer'ları sahte bir okuyucuyla
verilir (footer okuma, verify_station_information.py ile aynı ve değişmedi).
Referans doğrulayıcı Spark'ın Python worker'larında çalışır; worker için PYSPARK_PYTHON bu Python'a ayarlanır.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.processors import station_information as si  # noqa: E402
from src.processors import station_status as ss  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_DIR = PROJECT_ROOT / "docker" / "spark"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))           # verify_station_information (aynı dizin)
_spec = importlib.util.spec_from_file_location("verify_station_status", SCRIPT_DIR / "verify_station_status.py")
vss = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = vss
_spec.loader.exec_module(vss)

IMPORT_PATHS = [str(PROJECT_ROOT), str(SCRIPT_DIR)]
TOPIC = "gbfs.station_status.raw"
BASE_LU = 1795737480                    # 2026-11-26T23:58:00Z: snapshot'lar iki collected_date bölümüne yayılır
STATIONS = 300
SNAPSHOTS = 3
ALL_CHECKS = 27


@pytest.fixture(scope="module")
def spark():
    previous = os.environ.get("PYSPARK_PYTHON")
    os.environ["PYSPARK_PYTHON"] = sys.executable          # worker bu venv'in Python'u olmalı
    try:
        builder = SparkSession.builder.master("local[2]").appName("test-verify-station-status") \
            .config("spark.ui.enabled", "false")
        for key, value in si.SPARK_CONF.items():
            builder = builder.config(key, value)
        session = builder.getOrCreate()
        session.conf.set("spark.sql.shuffle.partitions", "4")
    except Exception as exc:  # Java yoksa testler atlanır
        pytest.skip(f"SparkSession başlatılamadı: {exc}")
    yield session
    session.stop()
    if previous is None:
        os.environ.pop("PYSPARK_PYTHON", None)
    else:
        os.environ["PYSPARK_PYTHON"] = previous


# ------------------------------------------------------------------ sentetik ham katman

def stations(system_id: str, lu: int, n: int = STATIONS) -> list:
    """Geçerli, reddedilecek ve üç kalite sınıfından istasyonlar. docomo'da last_reported = last_updated."""
    out = []
    for i in range(n):
        s = {"station_id": f"{system_id}-{i}", "num_bikes_available": (i * 3 + lu) % 11,
             "num_docks_available": i % 9, "is_installed": True,
             "is_renting": 1 if system_id == "docomo_tokyo" else True, "is_returning": i % 4 != 0,
             "last_reported": lu if system_id == "docomo_tokyo" else lu - (i % 50)}
        if i % 13 == 0:
            del s["num_docks_available"]                       # opsiyonel sayaç yok → NULL
        if system_id != "docomo_tokyo":
            if i % 29 == 1:
                s["last_reported"] = lu - 90_000               # STALE
            elif i % 31 == 2:
                s["last_reported"] = 86400                     # ANOMALOUS (yer tutucu)
            elif i % 37 == 3:
                s["last_reported"] = lu + 1000                 # ANOMALOUS (gelecek)
        if i == 5:
            s["num_bikes_available"] = -1                      # negative_num_bikes_available
        elif i == 7:
            del s["last_reported"]                             # missing_last_reported
        elif i == 11:
            s["is_renting"] = "true"                           # invalid_type_is_renting
        elif i == 19:
            s["is_returning"] = 2                              # invalid_value_is_returning
        out.append(42 if i == 17 else s)                       # invalid_type_station
    return out


def body(system_id: str, lu: int, station_list: list | None = None) -> bytes:
    data = {"last_updated": lu, "ttl": 60, "version": "2.3",
            "data": {"stations": station_list if station_list is not None else stations(system_id, lu)}}
    return json.dumps(data, separators=(",", ":")).encode("utf-8")


def raw_row(value: bytes, *, offset: int, system_id: str, lu: int, collection_id: str, collected_at: datetime,
            sha_ok: bool = True) -> tuple:
    sha = hashlib.sha256(value).hexdigest()
    values = dict(
        topic=TOPIC, partition=0, offset=offset, kafka_timestamp=collected_at, key=system_id, value=value, headers=[],
        collection_id=collection_id, system_id=system_id, feed_name="station_status",
        feed_url="https://example.test/ss.json", gbfs_version="2.3", language="en", raw_file="x/ss/f.json",
        content_sha256=sha if sha_ok else "0" * 64, collected_at=collected_at,
        source_last_updated=datetime.fromtimestamp(lu, tz=timezone.utc), http_status=200, ttl=60,
        record_count=len(json.loads(value)["data"]["stations"]), value_sha256=sha, sha256_valid=sha_ok,
        collected_date=collected_at.date())
    return tuple(values[f.name] for f in si.RAW_SCHEMA.fields)


def at(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def raw_world() -> list[tuple]:
    rows, offset = [], 0
    for system_id in si.SYSTEM_IDS:
        for k in range(SNAPSHOTS):
            lu = BASE_LU + 120 * k
            rows.append(raw_row(body(system_id, lu), offset=offset, system_id=system_id, lu=lu,
                                collection_id=f"{system_id}-{k}", collected_at=at(lu + 5)))
            offset += 1
    lu = BASE_LU + 120                                           # replay: aynı içerik, sonra toplanmış kopya
    rows.append(raw_row(body("citi_bike", lu), offset=offset, system_id="citi_bike", lu=lu,
                        collection_id="citi_bike-1-replay", collected_at=at(lu + 35)))
    lu = BASE_LU + 900                                           # SHA-256'sı geçersiz mesaj
    rows.append(raw_row(body("bicing", lu), offset=offset + 1, system_id="bicing", lu=lu,
                        collection_id="bicing-bad", collected_at=at(lu + 5), sha_ok=False))
    return rows


def processed_by_production(spark, raw_df: DataFrame) -> DataFrame:
    """İşlenmiş katman, üretim kodunun dedup planı ve istasyon dönüşümüyle (bellekte)."""
    messages = [si.MessageInfo(**r.asDict()) for r in si.parse_messages(raw_df).collect()]
    plan = si.plan_batch(messages, {})
    selected = spark.createDataFrame([(m.topic, m.partition, m.offset) for m in plan.selected],
                                     "topic string, partition int, offset long")
    out = ss.processed_rows(ss.build_station_frame(raw_df.join(F.broadcast(selected), ["topic", "partition", "offset"])))
    return spark.createDataFrame(out.collect(), ss.PROCESSED_SCHEMA)


@pytest.fixture(scope="module")
def world(spark):
    raw_df = spark.createDataFrame(raw_world(), si.RAW_SCHEMA)
    return raw_df, processed_by_production(spark, raw_df)


def fake_files_and_footers(out_df: DataFrame):
    counts = {r["collected_date"].isoformat(): r["count"] for r in out_df.groupBy("collected_date").count().collect()}
    files = [si.OutputFile(f"collected_date={d}", si.batch_file_name(i), i) for i, d in enumerate(sorted(counts))]
    footers = {f.relative_path: (vss.EXPECTED_PARQUET_SCHEMA, {"ZSTD"}, counts[f.partition_dir.split("=")[1]])
               for f in files}
    return files, lambda f: footers[f.relative_path]


def run(spark, raw_df: DataFrame, out_df: DataFrame, footers_from: DataFrame | None = None):
    files, read_footer = fake_files_and_footers(footers_from if footers_from is not None else out_df)
    return vss.run_checks(spark, raw_df, out_df, files, read_footer, IMPORT_PATHS)


def failed(results) -> set[str]:
    return {name for name, ok, _ in results if not ok}


def info(results, prefix: str) -> str:
    return next(i for name, _, i in results if name.startswith(prefix))


# ------------------------------------------------------------------ worker fonksiyonları (Spark'sız)

def test_station_rows_reference_values_and_reasons():
    lu = BASE_LU
    row = {"system_id": "citi_bike", "collection_id": "c", "collected_at": 123, "value": body("citi_bike", lu, [
        {"station_id": "a", "num_bikes_available": 2, "is_installed": 1, "is_renting": True, "is_returning": False,
         "last_reported": lu - 90_000},
        {"station_id": "b", "num_bikes_available": 2, "num_docks_available": 3, "is_installed": True,
         "is_renting": True, "is_returning": True, "last_reported": lu + 301},
        {"station_id": "c", "num_bikes_available": 1.0, "is_installed": True, "is_renting": True,
         "is_returning": True, "last_reported": lu},
    ])}
    row["content_sha256"] = hashlib.sha256(row["value"]).hexdigest()
    got = list(vss.station_rows([row]))
    assert [len(r) for r in got] == [len(vss.EXPECTED_SCHEMA.fields)] * 3
    assert got[0][:15] == ("citi_bike", "a", "c", 2, None, True, True, False, lu - 90_000, (lu - 90_000) * 10**6,
                           90_000, "STALE", lu * 10**6, 123, None)
    assert got[0][15:] == ("int", "bool", "bool")
    assert got[1][11] == "ANOMALOUS" and got[1][10] == -301
    assert got[2][14] == "invalid_type_num_bikes_available" and got[2][1] is None


def test_message_rows_reasons_and_out_of_range_last_updated():
    good = body("bicing", BASE_LU)
    far = body("bicing", 10**12)                                   # Spark TIMESTAMP aralığının dışında
    rows = [{"topic": TOPIC, "partition": 0, "offset": i, "system_id": "bicing", "collection_id": f"c{i}",
             "collected_at": 1, "value_sha256": "x", "record_count": 1, "value": v,
             "content_sha256": hashlib.sha256(v).hexdigest() if ok else "0"}
            for i, (v, ok) in enumerate([(good, True), (far, True), (good, False), (b"{not json", True)])]
    got = {r[2]: (r[8], r[9], r[10]) for r in vss.message_rows(rows)}
    assert got == {0: (None, BASE_LU, STATIONS), 1: ("last_updated_out_of_range", None, None),
                   2: ("sha256_invalid", None, None), 3: ("invalid_json", None, None)}


# ------------------------------------------------------------------ uçtan uca (yerel Spark)

def test_multiset_diff_matches_except_all_in_both_directions(spark):
    schema = "a string, b int"
    left = spark.createDataFrame([("x", 1), ("x", 1), ("y", None), (None, 2), ("z", 3)], schema)
    right = spark.createDataFrame([("x", 1), ("y", None), ("y", None), (None, 2), ("w", 4)], schema)
    diff = vss.multiset_diff(left, right)
    only_left = Counter((r["a"], r["b"]) for r in diff.where("_n > 0").collect() for _ in range(r["_n"]))
    only_right = Counter((r["a"], r["b"]) for r in diff.where("_n < 0").collect() for _ in range(-r["_n"]))
    assert only_left == Counter(tuple(r) for r in left.exceptAll(right).collect()) == Counter({("x", 1): 1, ("z", 3): 1})
    assert only_right == Counter(tuple(r) for r in right.exceptAll(left).collect()) == Counter({("y", None): 1, ("w", 4): 1})


def test_consistent_world_passes_all_checks_without_pulling_rows_to_driver(spark, world, monkeypatch, capsys):
    raw_df, out_df = world
    sizes: list[int] = []
    dataframe_class = type(out_df)                 # PySpark 4: pyspark.sql.classic.dataframe.DataFrame
    original = dataframe_class.collect

    def counting_collect(self):
        rows = original(self)
        sizes.append(len(rows))
        return rows

    def forbidden(*_args, **_kwargs):
        raise AssertionError("bütün veri Driver'a çekilmemeli")

    monkeypatch.setattr(dataframe_class, "collect", counting_collect)
    monkeypatch.setattr(dataframe_class, "toPandas", forbidden)
    monkeypatch.setattr(pyspark.RDD, "collect", forbidden)
    results = run(spark, raw_df, out_df)
    monkeypatch.undo()

    assert [name for name, ok, _ in results if not ok] == []
    assert len(results) == ALL_CHECKS
    valid = STATIONS - 5
    per_system = f"{{'bicing': {3 * valid}, 'citi_bike': {3 * valid}, 'docomo_tokyo': {3 * valid}}}"
    assert info(results, "A: işlenmiş satır") == f"işlenmiş {9 * valid} {per_system}, beklenen {9 * valid} {per_system}"
    assert info(results, "A: geçerli / geçersiz") == "geçerli 10, geçersiz {'sha256_invalid': 1}"
    assert info(results, "A: satırlar referansla") == "fazla 0, eksik 0"
    assert info(results, "A: record_count") == "fark değerleri [5]"
    assert info(results, "C: anahtar sayısı") == "9 / 9; mükerrer mesaj 1"
    assert "STALE" in info(results, "B: kalite dağılımı") and "ANOMALOUS" in info(results, "B: kalite dağılımı")
    types = info(results, "B: kaynak boolean tipleri").split("'docomo_tokyo.is_installed': ")[1].split("}")[0]
    assert "'bool': 897" in types and "'-': 3" in types          # sözlük olmayan istasyon öğesi '-' sayılır
    assert "collection_id=citi_bike-1: stations 300, record_count 300, kopya 2" in capsys.readouterr().out
    # Driver'a gelen en büyük sonuç: snapshot × (ret nedeni, kalite, tip) özeti veya mesaj metadatası.
    # İstasyon satırı sayısının (2655) çok altında; satır düzeyinde veri hiç toplanmadı.
    assert sizes and max(sizes) <= 120 < 9 * valid, sizes


def test_distributed_reference_equals_driver_side_reference(spark, world):
    """Yeni yol (worker'larda, dağıtık) ile önceki sürümün Driver içi hesabı aynı beklenen satırları üretir."""
    raw_df, _ = world
    rows = raw_df.select("*", F.unix_micros("collected_at").alias("collected_us")).collect()   # test verisi küçük
    groups = defaultdict(list)
    for r in rows:
        reason, lu, station_list = vss.vsi.ref_message(r)
        if reason is None:
            groups[(r["system_id"], lu)].append((r, station_list))
    legacy, selected_ids = [], []
    for (system_id, lu), items in sorted(groups.items()):
        r, station_list = min(items, key=lambda it: (it[0]["collected_at"], it[0]["collection_id"],
                                                     it[0]["partition"], it[0]["offset"]))
        selected_ids.append((r["topic"], r["partition"], r["offset"]))
        for s in station_list:
            reason, values = vss.ref_station(s, lu)
            if reason is None:
                legacy.append((system_id, values[0], r["collection_id"], *values[1:6], values[6], values[6] * 10**6,
                               values[7], values[8], lu * 10**6, r["collected_us"]))
    expected = vss.expected_station_frame(spark, raw_df, selected_ids, IMPORT_PATHS)
    got = [tuple(row) for row in expected.where("reject_reason IS NULL").select(*vss.COMPARE_COLUMNS).collect()]
    assert Counter(got) == Counter(legacy) and len(got) == 9 * (STATIONS - 5)


def test_detects_row_level_differences_and_prints_samples(spark, world, capsys):
    """Üç bozulma ayrı snapshot'larda: değişen değer, yanlış kalite etiketi, eksik satır."""
    raw_df, out_df = world
    changed = (F.col("collection_id") == "bicing-2") & (F.col("station_id") == "bicing-20")
    relabel = (F.col("collection_id") == "citi_bike-0") & (F.col("station_id") == "citi_bike-30")   # STALE
    dropped = (F.col("collection_id") == "docomo_tokyo-0") & (F.col("station_id") == "docomo_tokyo-40")
    corrupted = (out_df.where(~dropped)
                 .withColumn("num_bikes_available", F.when(changed, F.col("num_bikes_available") + 1)
                             .otherwise(F.col("num_bikes_available")))
                 .withColumn("last_reported_quality", F.when(relabel, F.lit("OK"))
                             .otherwise(F.col("last_reported_quality"))))
    results = run(spark, raw_df, corrupted, footers_from=out_df)
    assert failed(results) == {
        "A: işlenmiş satır = beklenen geçerli istasyon",
        "A: satırlar referansla birebir aynı (değerler, boolean, last_reported, yaş, kalite, zaman)",
        "A: record_count − yazılan = reddedilen (snapshot bazında)",
        "B: footer satır sayıları toplamı = satır sayısı",
        "B: kalite dağılımı = referans",
    }
    assert info(results, "A: satırlar referansla") == "fazla 2, eksik 3"
    out = capsys.readouterr().out
    assert out.count("örnek fazla") == 2 and out.count("örnek eksik") == 3
    for station_id in ("bicing-20", "citi_bike-30", "docomo_tokyo-40"):
        assert f"'station_id': '{station_id}'" in out


def test_detects_written_duplicate_snapshot_and_raw_conflict(spark, world):
    raw_df, out_df = world
    # İşlenmiş katman: replay kopyasının satırları da yazılmış (aynı anahtar iki collection_id ile).
    copy = out_df.where(F.col("collection_id") == "citi_bike-1").withColumn("collection_id", F.lit("citi_bike-1-replay"))
    # Ham katman: aynı (system_id, last_updated), farklı içerik.
    other = stations("bicing", BASE_LU)
    other[0]["num_bikes_available"] = 10
    conflict = spark.createDataFrame([raw_row(body("bicing", BASE_LU, other), offset=99, system_id="bicing",
                                              lu=BASE_LU, collection_id="bicing-0-other", collected_at=at(BASE_LU + 50))],
                                     si.RAW_SCHEMA)
    results = run(spark, raw_df.unionByName(conflict), out_df.unionByName(copy))
    assert {"C: ham katmanda aynı anahtar + farklı içerik yok", "A: yalnızca seçilen snapshot'lar yazıldı",
            "C: anahtar başına tek collection_id", "C: (system_id, station_id, source_last_updated) benzersiz",
            "A: satırlar referansla birebir aynı (değerler, boolean, last_reported, yaş, kalite, zaman)"} <= failed(results)
