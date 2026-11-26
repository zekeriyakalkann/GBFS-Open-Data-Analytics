from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

import pytest

from conftest import gbfs_body
from src.collectors import raw_storage
from src.collectors.raw_storage import CollectionMetadata, RawStorage

COLLECTED_AT = datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)


def metadata(**overrides) -> CollectionMetadata:
    values = dict(
        collection_id="11111111-2222-3333-4444-555555555555",
        system_id="citi_bike",
        feed_name="station_status",
        feed_url="https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json",
        gbfs_version="2.3",
        language="en",
        collected_at=COLLECTED_AT,
        http_status=200,
        source_last_updated=datetime(2026, 11, 27, 8, 59, 30, tzinfo=timezone.utc),
        ttl=60,
        record_count=1,
        error_message=None,
    )
    values.update(overrides)
    return CollectionMetadata(**values)


def test_success_saves_original_bytes_and_metadata(tmp_path):
    body = gbfs_body()
    saved = RawStorage(tmp_path).save(metadata(), body, {"attempts": 1})

    expected_dir = tmp_path / "citi_bike" / "station_status"
    stem = "20261127T090000123456Z_11111111-2222-3333-4444-555555555555"
    assert saved.body_path == expected_dir / f"{stem}.json"
    assert saved.metadata_path == expected_dir / f"{stem}.meta.json"
    assert saved.body_path.read_bytes() == body  # normalize edilmeden, birebir

    doc = json.loads(saved.metadata_path.read_text(encoding="utf-8"))
    assert doc["collection_metadata"] == {
        "collection_id": "11111111-2222-3333-4444-555555555555",
        "system_id": "citi_bike",
        "feed_name": "station_status",
        "feed_url": "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json",
        "gbfs_version": "2.3",
        "language": "en",
        "collected_at": "2026-11-27T09:00:00.123456Z",
        "http_status": 200,
        "source_last_updated": "2026-11-27T08:59:30.000000Z",
        "ttl": 60,
        "record_count": 1,
        "error_message": None,
    }
    assert doc["raw_file"] == {
        "path": f"citi_bike/station_status/{stem}.json",
        "bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
    }
    assert doc["fetch"] == {"attempts": 1}
    assert not list(tmp_path.rglob("*.tmp"))


def test_failure_writes_metadata_only(tmp_path):
    md = metadata(http_status=503, gbfs_version=None, ttl=None, record_count=None,
                  source_last_updated=None, error_message="http_error: HTTP 503")
    saved = RawStorage(tmp_path).save(md, None)

    assert saved.body_path is None
    files = sorted(p.name for p in (tmp_path / "citi_bike" / "station_status").iterdir())
    assert files == [saved.metadata_path.name]
    doc = json.loads(saved.metadata_path.read_text(encoding="utf-8"))
    assert doc["raw_file"] is None
    assert doc["collection_metadata"]["error_message"] == "http_error: HTTP 503"


def test_failed_fetch_body_is_never_saved_as_data(tmp_path):
    with pytest.raises(ValueError, match="Başarısız"):
        RawStorage(tmp_path).save(metadata(error_message="invalid_json: x"), b"<html>")
    assert not any(tmp_path.rglob("*"))


def test_existing_files_are_not_overwritten(tmp_path):
    storage = RawStorage(tmp_path)
    storage.save(metadata(), gbfs_body())
    with pytest.raises(FileExistsError):
        storage.save(metadata(), b'{"farkli": true}')


def test_atomic_write_leaves_no_partial_file(tmp_path, monkeypatch):
    def failing_replace(src, dst):
        raise OSError("disk dolu (test)")

    monkeypatch.setattr(raw_storage.os, "replace", failing_replace)
    with pytest.raises(OSError, match="disk dolu"):
        RawStorage(tmp_path).save(metadata(), gbfs_body())
    leftovers = [p for p in tmp_path.rglob("*") if p.is_file()]
    assert leftovers == []
