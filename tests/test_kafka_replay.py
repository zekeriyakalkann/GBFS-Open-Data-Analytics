"""Kafka teslimat takibi ve replay testleri. Gerçek broker kullanılmaz (sahte Producer/AdminClient)."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone

import pytest
from confluent_kafka import KafkaError, KafkaException

from conftest import FakeSession, FixedClock, gbfs_body, make_response
from src.collectors.collector import Collector
from src.collectors.config_loader import KafkaConnection, load_settings, load_sources
from src.collectors.gbfs_client import GBFSClient
from src.collectors.raw_storage import RawStorage
from src.kafka.producer import KafkaUnavailableError, RawFeedPublisher
from src.kafka.replay import Replayer, find_candidates, main
from test_kafka_producer import FakeAdmin, FakeProducer

CONNECTION = KafkaConnection(bootstrap_servers="localhost:9092")
FETCHED_AT = datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)
LATER = FETCHED_AT + timedelta(minutes=10)

ALPHA_SI = "https://alpha.test/station_information.json"
ALPHA_SS = "https://alpha.test/station_status.json"
GAMMA_SI = "https://gamma.test/v2/en/station_information"
GAMMA_SS = "https://gamma.test/v2/en/station_status"
ALL_OK = {url: [make_response(200, gbfs_body(ttl=i))] for i, url in enumerate((ALPHA_SI, ALPHA_SS, GAMMA_SI, GAMMA_SS))}


class StatusSpyProducer(FakeProducer):
    """produce() anında diskteki kafka_delivery durumunu kaydeder (gönderim öncesi durum testi için)."""

    def __init__(self, raw_dir, **kwargs):
        super().__init__(**kwargs)
        self.raw_dir = raw_dir
        self.status_at_produce: list[str] = []

    def produce(self, topic, value=None, key=None, headers=None, timestamp=None, on_delivery=None):
        raw_file = dict(headers)["raw_file"].decode()
        meta = (self.raw_dir / raw_file.removesuffix(".json")).with_suffix(".meta.json")
        self.status_at_produce.append(json.loads(meta.read_text(encoding="utf-8"))["kafka_delivery"]["status"])
        super().produce(topic, value, key, headers, timestamp, on_delivery)


def settings(config_dir):
    return load_settings(config_dir / "settings.yaml", project_root=config_dir)


def publisher_for(config_dir, producer, admin=None, available=True, clock=None):
    if admin is None:
        admin = FakeAdmin() if available else FakeAdmin(fail_list=KafkaException(KafkaError(KafkaError._TRANSPORT)))
    publisher = RawFeedPublisher(settings(config_dir).kafka, CONNECTION, producer, admin,
                                 clock=clock or FixedClock(LATER))
    if available:
        publisher.ensure_topics()
    else:
        with pytest.raises(KafkaUnavailableError):
            publisher.ensure_topics()
    return publisher


def collect(config_dir, storage, publisher=None, routes=ALL_OK):
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1, session=FakeSession(routes),
                        clock=FixedClock(FETCHED_AT))
    return Collector(load_sources(config_dir / "sources.yaml"), client, storage, publisher=publisher).run_once()


def delivery(outcome):
    return json.loads(outcome.metadata_path.read_text(encoding="utf-8"))["kafka_delivery"]


def replay(config_dir, storage, producer, min_age_sec=60, now=LATER, available=True):
    summary = find_candidates(storage, now, min_age_sec)
    publisher = publisher_for(config_dir, producer, available=available, clock=FixedClock(now))
    return Replayer(storage, publisher).run(summary)


def body_hashes(storage):
    return {p: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in storage.raw_dir.rglob("*.json") if not p.name.endswith(".meta.json")}


# ----------------------------------------------------------------------------- collector: durum yönetimi


def test_pending_before_first_send_then_delivered(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    producer = StatusSpyProducer(storage.raw_dir)
    summary = collect(config_dir, storage, publisher_for(config_dir, producer))

    assert producer.status_at_produce == ["pending"] * 4  # ilk gönderim öncesi diskte pending
    for i, o in enumerate(summary.outcomes):
        d = delivery(o)
        assert d["status"] == "delivered" and d["attempts"] == 1 and d["error_message"] is None
        assert d["topic"] == ("test.station_information.raw" if o.feed_name == "station_information"
                              else "test.station_status.raw")
        assert d["delivered_at"] == "2026-11-27T09:10:00.123456Z"
        assert d["last_attempt_at"] == "2026-11-27T09:10:00.123456Z"
        assert d["partition"] == 0 and d["offset"] is not None


def test_failed_delivery_is_recorded(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    summary = collect(config_dir, storage, publisher_for(config_dir, FakeProducer(deliver=False)))
    for o in summary.outcomes:
        d = delivery(o)
        assert d["status"] == "failed" and d["attempts"] == 1
        assert d["error_message"].startswith("delivery_error") and d["delivered_at"] is None


def test_kafka_down_preserves_metadata_and_body(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    admin = FakeAdmin(fail_list=KafkaException(KafkaError(KafkaError._TRANSPORT)))
    publisher = RawFeedPublisher(settings(config_dir).kafka, CONNECTION, FakeProducer(), admin)
    with pytest.raises(KafkaUnavailableError):
        publisher.ensure_topics()
    summary = collect(config_dir, storage, publisher)

    for o in summary.outcomes:
        doc = json.loads(o.metadata_path.read_text(encoding="utf-8"))
        assert doc["collection_metadata"]["collection_id"] == o.collection_id
        assert doc["raw_file"]["sha256"] == hashlib.sha256(o.body_path.read_bytes()).hexdigest()
        assert doc["fetch"]["attempts"] == 1
        assert doc["kafka_delivery"]["status"] == "failed"
        assert doc["kafka_delivery"]["error_message"].startswith("kafka_unavailable")


def test_failed_api_fetch_has_no_kafka_delivery(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    producer = FakeProducer()
    routes = {**ALL_OK, ALPHA_SI: [make_response(503, "")]}
    summary = collect(config_dir, storage, publisher_for(config_dir, producer), routes)
    failed = summary.outcomes[0]
    assert not failed.ok and delivery(failed) is None
    assert len(producer.messages) == 3


def test_no_kafka_run_leaves_records_pending(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    summary = collect(config_dir, storage, publisher=None)
    assert {delivery(o)["status"] for o in summary.outcomes} == {"pending"}
    assert {delivery(o)["topic"] for o in summary.outcomes} == {None}


def test_immutable_sections_cannot_be_updated(tmp_path):
    with pytest.raises(ValueError, match="değiştirilemez"):
        RawStorage(tmp_path).update_section(tmp_path / "x.meta.json", "collection_metadata", {})


# ----------------------------------------------------------------------------- replay


def test_replay_finds_pending_and_failed_and_skips_others(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    collect(config_dir, storage, publisher=None)                                      # 4 pending
    collect(config_dir, storage, publisher_for(config_dir, FakeProducer(deliver=False)))  # 4 failed
    collect(config_dir, storage, publisher_for(config_dir, FakeProducer()))             # 4 delivered
    collect(config_dir, storage, publisher=None, routes={**ALL_OK, ALPHA_SI: [make_response(500, "")]})  # 3 pending + 1 başarısız çekim

    # bu özellikten önce yazılmış (kafka_delivery'siz) bir kayıt: pending kayıtlardan biri eski biçime çevrilir
    legacy = next(p for p in storage.iter_metadata_files()
                  if (json.loads(p.read_text(encoding="utf-8")).get("kafka_delivery") or {}).get("status") == "pending")
    doc = json.loads(legacy.read_text(encoding="utf-8"))
    doc.pop("kafka_delivery")
    legacy.write_text(json.dumps(doc), encoding="utf-8")

    summary = find_candidates(storage, LATER, min_age_sec=60)
    statuses = sorted(c.delivery["status"] for c in summary.candidates)
    assert summary.scanned == 16
    assert summary.skipped_delivered == 4 and summary.skipped_failed_fetch == 1 and summary.skipped_legacy == 1
    assert statuses.count("failed") == 4 and statuses.count("pending") == 6  # 7 pending − 1 eski kayıt


def test_recent_pending_is_skipped_until_min_age(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    collect(config_dir, storage, publisher=None)
    assert len(find_candidates(storage, FETCHED_AT + timedelta(seconds=30), 60).candidates) == 0
    assert find_candidates(storage, FETCHED_AT + timedelta(seconds=30), 60).skipped_recent == 4
    assert len(find_candidates(storage, FETCHED_AT + timedelta(seconds=61), 60).candidates) == 4


def test_replay_delivers_with_identical_message_and_keeps_collection_id(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    first = FakeProducer(deliver=False)  # ilk gönderim broker'a gitti ama onay alınamadı
    summary = collect(config_dir, storage, publisher_for(config_dir, first))
    before = body_hashes(storage)

    second = FakeProducer()
    result = replay(config_dir, storage, second)

    assert result.ok and sorted(result.delivered) == sorted(o.collection_id for o in summary.outcomes)
    assert second.messages == first.messages  # topic, key, value, timestamp ve header'lar birebir aynı
    for o, msg in zip(summary.outcomes, second.messages):
        headers = dict(msg["headers"])
        assert headers["collection_id"].decode() == o.collection_id
        d = delivery(o)
        assert d["status"] == "delivered" and d["attempts"] == 2 and d["error_message"] is None
        doc = json.loads(o.metadata_path.read_text(encoding="utf-8"))
        assert doc["collection_metadata"]["collection_id"] == o.collection_id
    assert body_hashes(storage) == before  # ham JSON dosyaları değişmedi


def test_failed_replay_can_be_retried(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    summary = collect(config_dir, storage, publisher=None)

    failed_run = replay(config_dir, storage, FakeProducer(), available=False)  # Kafka hâlâ kapalı
    assert not failed_run.ok and len(failed_run.failed) == 4
    assert {delivery(o)["status"] for o in summary.outcomes} == {"failed"}
    assert all(delivery(o)["error_message"].startswith("kafka_unavailable") for o in summary.outcomes)

    timeout_run = replay(config_dir, storage, FakeProducer(never_ack=True))  # onay gelmedi
    assert len(timeout_run.failed) == 4
    assert all(delivery(o)["error_message"].startswith("delivery_timeout") for o in summary.outcomes)

    ok_run = replay(config_dir, storage, FakeProducer())
    assert ok_run.ok and len(ok_run.delivered) == 4
    assert {(delivery(o)["status"], delivery(o)["attempts"]) for o in summary.outcomes} == {("delivered", 3)}


def test_sha256_mismatch_is_not_sent(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    summary = collect(config_dir, storage, publisher=None)
    tampered = summary.outcomes[0].body_path
    tampered.write_bytes(tampered.read_bytes().replace(b'"ttl":0', b'"ttl":9'))  # aynı boy, farklı içerik
    before = body_hashes(storage)

    producer = FakeProducer()
    result = replay(config_dir, storage, producer)

    assert result.integrity_errors == [summary.outcomes[0].collection_id]
    assert len(producer.messages) == 3 and not result.ok
    d = delivery(summary.outcomes[0])
    assert d["status"] == "failed" and d["error_message"].startswith("integrity_error: SHA-256")
    assert d["attempts"] == 0  # Kafka'ya gönderilmedi
    assert body_hashes(storage) == before  # replay dosyaya dokunmadı


def test_missing_raw_file_is_not_sent(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    summary = collect(config_dir, storage, publisher=None)
    summary.outcomes[1].body_path.unlink()
    producer = FakeProducer()
    result = replay(config_dir, storage, producer)
    assert len(result.integrity_errors) == 1 and len(producer.messages) == 3
    assert "bulunamadı" in delivery(summary.outcomes[1])["error_message"]


def test_delivered_records_are_not_resent(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    collect(config_dir, storage, publisher=None)
    assert len(replay(config_dir, storage, FakeProducer()).delivered) == 4

    producer = FakeProducer()
    again = replay(config_dir, storage, producer)
    assert again.candidates == [] and again.skipped_delivered == 4
    assert producer.messages == []


def test_replay_uses_recorded_topic(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    summary = collect(config_dir, storage, publisher_for(config_dir, FakeProducer(deliver=False)))
    meta = summary.outcomes[0].metadata_path
    doc = json.loads(meta.read_text(encoding="utf-8"))
    doc["kafka_delivery"]["topic"] = "eski.topic.adi"
    meta.write_text(json.dumps(doc), encoding="utf-8")

    producer = FakeProducer()
    replay(config_dir, storage, producer)
    assert producer.messages[0]["topic"] == "eski.topic.adi"


def test_replay_batches_flushes(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    collect(config_dir, storage, publisher=None)
    summary = find_candidates(storage, LATER, 60)
    producer = FakeProducer()
    flushes = []
    original_flush = producer.flush
    producer.flush = lambda timeout=None: flushes.append(len(producer._callbacks)) or original_flush(timeout)
    Replayer(storage, publisher_for(config_dir, producer), batch_size=3).run(summary)
    assert flushes == [3, 1] and len(summary.delivered) == 4


def test_dry_run_changes_nothing(config_dir, tmp_path, monkeypatch):
    storage = RawStorage(tmp_path / "raw")
    collect(config_dir, storage, publisher=None)
    before = {p: p.read_bytes() for p in storage.raw_dir.rglob("*") if p.is_file()}

    import src.kafka.replay as replay_module
    monkeypatch.setattr(replay_module, "load_settings", lambda: settings(config_dir))
    monkeypatch.setattr(replay_module, "configure_logging", lambda *a, **k: None, raising=False)
    import src.collectors.collector as collector_module
    monkeypatch.setattr(collector_module, "configure_logging", lambda *a, **k: None)

    assert main(["--dry-run", "--min-age-sec", "0"]) == 0
    assert {p: p.read_bytes() for p in storage.raw_dir.rglob("*") if p.is_file()} == before
