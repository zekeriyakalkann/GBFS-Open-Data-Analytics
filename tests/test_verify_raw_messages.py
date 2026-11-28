"""verify_raw_messages.py'nin mükerrer kuralları (sözleşme 12.8). Kafka ve Spark gerekmez; betik dosya yolundan
içe aktarılır. Gerçek proje verisi yalnızca okunur."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = PROJECT_ROOT / "docker" / "spark" / "verify_raw_messages.py"
_spec = importlib.util.spec_from_file_location("verify_raw_messages", SCRIPT)
vrm = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = vrm          # dataclass, modülün sys.modules'ta olmasını bekler
_spec.loader.exec_module(vrm)

TOPIC = "gbfs.station_status.raw"
CID = "c7e74383-f37b-4f57-99f2-98fa162d989f"
SHA_A = "c262faac3db52e26c6c202c48342e05046c15ca379a43de4530f9709f3eb7fc1"
SHA_B = "0" * 64


# --------------------------------------------------------------------------- (topic, partition, offset)


def test_unique_offsets_pass():
    assert vrm.duplicate_offsets([(TOPIC, 0, 83), (TOPIC, 0, 84), (TOPIC, 0, 85)]) == {}


def test_repeated_offset_fails():
    dups = vrm.duplicate_offsets([(TOPIC, 0, 84), (TOPIC, 0, 85), (TOPIC, 0, 84)])
    assert dups == {(TOPIC, 0, 84): 2}


def test_same_offset_in_other_partition_or_topic_is_not_a_duplicate():
    keys = [(TOPIC, 0, 84), (TOPIC, 1, 84), ("gbfs.station_information.raw", 0, 84)]
    assert vrm.duplicate_offsets(keys) == {}


def test_duplicate_offsets_accepts_spark_row_like_sequences():
    assert vrm.duplicate_offsets([[TOPIC, 0, 1], [TOPIC, 0, 1]]) == {(TOPIC, 0, 1): 2}


# --------------------------------------------------------------------------- collection_id


def test_unique_collection_ids_pass():
    report = vrm.collection_id_report([("a", SHA_A), ("b", SHA_B)])
    assert report.ok
    assert (report.rows, report.unique_ids, report.repeated, report.conflicts, report.missing) == (2, 2, {}, {}, 0)


def test_same_collection_id_same_sha_at_different_offsets_passes():
    """8.4 olayı: c7e74383 offset 84 ve 85'te, aynı içerikle. Sözleşme 12.8'e uygun."""
    report = vrm.collection_id_report([("x", SHA_B), (CID, SHA_A), (CID, SHA_A)])
    assert report.ok
    assert report.repeated == {CID: 2}
    assert report.conflicts == {}
    assert (report.rows, report.unique_ids) == (3, 2)
    assert f"{CID} ×2" in report.describe()


def test_same_collection_id_different_sha_fails():
    report = vrm.collection_id_report([(CID, SHA_A), (CID, SHA_B)])
    assert not report.ok
    assert report.conflicts == {CID: sorted([SHA_A, SHA_B])}
    assert report.repeated == {}
    assert "farklı içerik 1" in report.describe()


def test_conflict_detected_even_when_one_copy_repeats():
    report = vrm.collection_id_report([(CID, SHA_A), (CID, SHA_A), (CID, SHA_B)])
    assert not report.ok and CID in report.conflicts and CID not in report.repeated


def test_missing_collection_id_fails():
    report = vrm.collection_id_report([("a", SHA_A), (None, SHA_B)])
    assert not report.ok
    assert report.missing == 1
    assert "collection_id'siz 1" in report.describe()


def test_empty_layer_passes():
    report = vrm.collection_id_report([])
    assert report.ok and report.rows == 0


# --------------------------------------------------------------------------- gerçek proje verisi (salt okuma)


def test_project_raw_layer_is_contract_compliant():
    """Gerçek Raw Message Layer: offset'ler tekil, c7e74383 tekrarı aynı içerikte; dosyalar değişmez."""
    pq = pytest.importorskip("pyarrow.parquet")
    root = PROJECT_ROOT / "data" / "processed" / "raw_messages"
    files = sorted(p for p in root.rglob("*.parquet") if "_spark_metadata" not in p.parts) if root.is_dir() else []
    if not files:
        pytest.skip("Raw Message Layer boş")
    before = [(p, p.stat().st_size, p.stat().st_mtime_ns) for p in files]
    keys, ids = [], []
    for path in files:
        table = pq.read_table(path, columns=["topic", "partition", "offset", "collection_id", "value_sha256"])
        data = table.to_pydict()
        keys += list(zip(data["topic"], data["partition"], data["offset"]))
        ids += list(zip(data["collection_id"], data["value_sha256"]))
    assert vrm.duplicate_offsets(keys) == {}
    report = vrm.collection_id_report(ids)
    assert report.ok, report.describe()
    if any(cid == CID for cid, _ in ids):
        assert report.repeated.get(CID) == 2
    assert [(p, p.stat().st_size, p.stat().st_mtime_ns) for p in files] == before
