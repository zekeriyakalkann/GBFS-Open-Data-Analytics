from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from conftest import gbfs_body
from src.collectors.raw_storage import CollectionMetadata, RawStorage, format_utc
from src.kafka.delivery import initial_delivery
from src.scheduler import state
from src.scheduler.state import (
    JobStatus,
    find_last_collection,
    read_status,
    status_path,
    write_json_atomic,
    write_status,
)

T0 = datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)


def save(storage: RawStorage, system_id: str, feed: str, collected_at: datetime, ok: bool = True,
         kafka_status: str | None = "pending", cid: str | None = None) -> Path:
    cid = cid or f"cid-{collected_at:%H%M%S}"
    metadata = CollectionMetadata(
        collection_id=cid, system_id=system_id, feed_name=feed, feed_url="https://alpha.test/x.json",
        gbfs_version="2.3" if ok else None, language="en", collected_at=collected_at,
        http_status=200 if ok else 503, source_last_updated=collected_at if ok else None,
        ttl=60 if ok else None, record_count=1 if ok else None,
        error_message=None if ok else "http_error: HTTP 503")
    delivery = None
    if ok:
        delivery = initial_delivery("t")
        if kafka_status is not None:
            delivery["status"] = kafka_status
    saved = storage.save(metadata, gbfs_body() if ok else None, {"attempts": 1}, delivery if ok else None)
    return saved.metadata_path


# --------------------------------------------------------------------------- son çekim


def test_last_successful_collection_is_newest_with_raw_file(tmp_path):
    storage = RawStorage(tmp_path)
    save(storage, "alpha", "station_information", T0)
    newest_ok = save(storage, "alpha", "station_information", T0 + timedelta(hours=1))
    save(storage, "alpha", "station_information", T0 + timedelta(hours=2), ok=False)
    save(storage, "alpha", "station_information", T0 + timedelta(hours=3), ok=False)

    scan = find_last_collection(tmp_path, "alpha", "station_information")
    assert scan.found.collected_at == T0 + timedelta(hours=1)
    assert scan.found.metadata_path == newest_ok
    assert (scan.scanned, scan.skipped_failed, scan.unreadable) == (3, 2, 0)


@pytest.mark.parametrize("kafka_status", ["pending", "failed", "delivered"])
def test_kafka_delivery_status_does_not_affect_collection_success(tmp_path, kafka_status):
    storage = RawStorage(tmp_path)
    save(storage, "alpha", "station_information", T0, kafka_status="delivered")
    save(storage, "alpha", "station_information", T0 + timedelta(hours=1), kafka_status=kafka_status)
    scan = find_last_collection(tmp_path, "alpha", "station_information")
    assert scan.found.collected_at == T0 + timedelta(hours=1)


def test_kafka_delivery_null_on_success_is_still_success(tmp_path):
    """Gün 3 öncesi eski kayıtlarda kafka_delivery bölümü yok; toplama yine başarılıdır."""
    storage = RawStorage(tmp_path)
    path = save(storage, "alpha", "station_information", T0)
    document = json.loads(path.read_text(encoding="utf-8"))
    del document["kafka_delivery"]
    path.write_text(json.dumps(document), encoding="utf-8")
    assert find_last_collection(tmp_path, "alpha", "station_information").found.collected_at == T0


def test_only_failed_collections_gives_none(tmp_path):
    storage = RawStorage(tmp_path)
    save(storage, "alpha", "station_information", T0, ok=False)
    scan = find_last_collection(tmp_path, "alpha", "station_information")
    assert scan.found is None
    assert (scan.scanned, scan.skipped_failed) == (1, 1)


def test_missing_directory_gives_none(tmp_path):
    scan = find_last_collection(tmp_path, "alpha", "station_information")
    assert (scan.found, scan.scanned) == (None, 0)


def test_successful_only_false_returns_newest_attempt(tmp_path):
    storage = RawStorage(tmp_path)
    save(storage, "alpha", "station_status", T0)
    save(storage, "alpha", "station_status", T0 + timedelta(minutes=1), ok=False)
    scan = find_last_collection(tmp_path, "alpha", "station_status", successful_only=False)
    assert scan.found.collected_at == T0 + timedelta(minutes=1)


def test_sources_and_feeds_are_separate(tmp_path):
    storage = RawStorage(tmp_path)
    save(storage, "alpha", "station_information", T0)
    save(storage, "alpha", "station_status", T0 + timedelta(hours=5))
    save(storage, "gamma", "station_information", T0 + timedelta(hours=6))
    assert find_last_collection(tmp_path, "alpha", "station_information").found.collected_at == T0


def test_unreadable_and_temporary_files_are_skipped(tmp_path):
    storage = RawStorage(tmp_path)
    save(storage, "alpha", "station_information", T0)
    directory = tmp_path / "alpha" / "station_information"
    (directory / "29991231T000000000000Z_bozuk.meta.json").write_text("{bozuk", encoding="utf-8")
    (directory / "29991231T000000000001Z_x.meta.json.abc.tmp").write_text("{}", encoding="utf-8")
    (directory / "29991231T000000000002Z_y.json").write_bytes(gbfs_body())   # meta'sız gövde
    scan = find_last_collection(tmp_path, "alpha", "station_information")
    assert scan.found.collected_at == T0
    assert (scan.scanned, scan.unreadable) == (2, 1)


def test_scan_does_not_modify_files(tmp_path):
    storage = RawStorage(tmp_path)
    paths = [save(storage, "alpha", "station_information", T0 + timedelta(hours=h), ok=h != 2) for h in range(3)]
    before = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in paths}
    find_last_collection(tmp_path, "alpha", "station_information")
    assert {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in paths} == before


def test_project_raw_data_scan_is_read_only():
    """Gerçek data/raw: her kaynak için son başarılı SI bulunur (veri varsa); dosyalar değişmez."""
    from src.collectors.config_loader import load_settings
    raw_dir = load_settings().raw_dir
    for system_id in ("citi_bike", "docomo_tokyo", "bicing"):
        directory = raw_dir / system_id / "station_information"
        if not directory.is_dir():
            pytest.skip("data/raw boş")
        before = sorted((p.name, p.stat().st_size, p.stat().st_mtime_ns) for p in directory.iterdir())
        scan = find_last_collection(raw_dir, system_id, "station_information")
        assert scan.found is not None
        assert scan.found.collected_at.tzinfo is not None
        assert sorted((p.name, p.stat().st_size, p.stat().st_mtime_ns) for p in directory.iterdir()) == before


# --------------------------------------------------------------------------- atomik yazım


def test_write_json_atomic_replaces_whole_file(tmp_path):
    path = tmp_path / "status" / "x.json"
    write_json_atomic(path, {"a": 1})
    write_json_atomic(path, {"b": "ğüşıöç"})
    assert json.loads(path.read_text(encoding="utf-8")) == {"b": "ğüşıöç"}
    assert [p.name for p in path.parent.iterdir()] == ["x.json"]   # geçici dosya kalmaz


def test_write_json_atomic_keeps_old_file_when_serialization_fails(tmp_path):
    path = tmp_path / "x.json"
    write_json_atomic(path, {"a": 1})
    with pytest.raises(TypeError):
        write_json_atomic(path, {"a": object()})
    assert json.loads(path.read_text(encoding="utf-8")) == {"a": 1}
    assert [p.name for p in tmp_path.iterdir()] == ["x.json"]


def test_write_json_atomic_retries_permission_error(tmp_path, monkeypatch):
    path = tmp_path / "x.json"
    write_json_atomic(path, {"a": 1})
    real_replace = os.replace
    calls = {"n": 0}

    def flaky_replace(src, dst):
        calls["n"] += 1
        if calls["n"] < 3:
            raise PermissionError(13, "paylaşım ihlali (test)")
        real_replace(src, dst)

    monkeypatch.setattr(state.os, "replace", flaky_replace)
    sleeps: list[float] = []
    write_json_atomic(path, {"a": 2}, sleep=sleeps.append)
    assert calls["n"] == 3 and len(sleeps) == 2
    assert json.loads(path.read_text(encoding="utf-8")) == {"a": 2}


def test_write_json_atomic_gives_up_and_cleans_temp(tmp_path, monkeypatch):
    path = tmp_path / "x.json"
    write_json_atomic(path, {"a": 1})

    def always_denied(src, dst):
        raise PermissionError(13, "paylaşım ihlali (test)")

    monkeypatch.setattr(state.os, "replace", always_denied)
    with pytest.raises(PermissionError):
        write_json_atomic(path, {"a": 2}, attempts=3, sleep=lambda _: None)
    assert json.loads(path.read_text(encoding="utf-8")) == {"a": 1}
    assert [p.name for p in tmp_path.iterdir()] == ["x.json"]


# --------------------------------------------------------------------------- status dosyaları


def test_collector_and_spark_status_files_are_separate(tmp_path):
    now = T0 + timedelta(minutes=3)
    collector_jobs = {"ss/alpha": JobStatus(last_ok_at=T0, last_ok=True), "si/alpha": JobStatus()}
    spark_jobs = {"raw_messages": JobStatus(consecutive_failures=2, last_ok=False, last_error="exit 1")}
    c_path = write_status(tmp_path, "collector", now, collector_jobs, extra={"kafka_available": True})
    s_path = write_status(tmp_path, "spark", now, spark_jobs)

    assert c_path == tmp_path / "status" / "collector.json" == status_path(tmp_path, "collector")
    assert s_path == tmp_path / "status" / "spark.json"
    collector = read_status(tmp_path, "collector")
    spark = read_status(tmp_path, "spark")
    assert collector["component"] == "collector" and spark["component"] == "spark"
    assert set(collector["jobs"]) == {"si/alpha", "ss/alpha"} and set(spark["jobs"]) == {"raw_messages"}
    assert collector["updated_at"] == format_utc(now)
    assert collector["kafka_available"] is True
    assert collector["jobs"]["ss/alpha"]["last_ok_at"] == format_utc(T0)
    assert collector["jobs"]["si/alpha"]["last_ok_at"] is None
    assert spark["jobs"]["raw_messages"]["consecutive_failures"] == 2
    assert collector["schema_version"] == spark["schema_version"] == 1


def test_status_rejects_unknown_component_and_reserved_extra(tmp_path):
    with pytest.raises(ValueError, match="Bilinmeyen bileşen"):
        write_status(tmp_path, "processed", T0, {})
    with pytest.raises(ValueError, match="ayrılmış"):
        write_status(tmp_path, "collector", T0, {}, extra={"jobs": {}})


def test_read_status_missing_returns_none(tmp_path):
    assert read_status(tmp_path, "spark") is None


def test_status_is_written_under_logs_not_data(tmp_path):
    from src.collectors.config_loader import load_settings
    settings = load_settings()
    path = status_path(settings.logs_dir, "collector")
    assert path.is_relative_to(settings.logs_dir)
    assert not path.is_relative_to(settings.raw_dir.parent)
