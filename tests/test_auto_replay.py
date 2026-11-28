"""Otomatik replay testleri. Gerçek Collector, RawStorage ve RawFeedPublisher; Kafka sahte."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest
from confluent_kafka import KafkaError, KafkaException

from conftest import FakeSession, FixedClock, gbfs_body, make_response
from src.collectors.collector import KAFKA_DELIVERED, Collector
from src.collectors.config_loader import KafkaConnection, load_settings, load_sources
from src.collectors.gbfs_client import GBFSClient
from src.collectors.raw_storage import RawStorage
from src.kafka.producer import RawFeedPublisher
from src.scheduler import auto_replay
from src.scheduler.auto_replay import InFlightRegistry, ReplayCoordinator, is_recent_pending
from src.scheduler.collector_service import (
    CollectorWorker,
    JobIdTracker,
    JobSpec,
    ServiceConfig,
    ServiceStatus,
    WorkerResources,
)
from src.scheduler.guards import DiskGuard, KafkaGate
from src.scheduler.timing import SystemClock
from test_kafka_producer import FakeAdmin, FakeProducer

CONNECTION = KafkaConnection(bootstrap_servers="localhost:9092")
FETCHED_AT = datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)
ALPHA_SS = "https://alpha.test/station_status.json"


class Clock:
    """Gerçek monotonic, ayarlanabilir UTC (yaş kuralı için)."""

    def __init__(self, utc: datetime) -> None:
        self.utc = utc

    def monotonic(self) -> float:
        return time.monotonic()

    def utc_now(self) -> datetime:
        return self.utc

    def sample(self):
        return SystemClock(self.monotonic, self.utc_now).sample()


class ToggleAdmin(FakeAdmin):
    def __init__(self, down: bool) -> None:
        super().__init__()
        self.down = down

    def list_topics(self, timeout=None):
        if self.down:
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))
        return super().list_topics(timeout)


def kafka_settings(config_dir):
    return load_settings(config_dir / "settings.yaml", project_root=config_dir).kafka


def publisher(config_dir, producer=None, admin=None, clock=None):
    return RawFeedPublisher(kafka_settings(config_dir), CONNECTION, producer or FakeProducer(), admin or FakeAdmin(),
                            clock=clock or FixedClock(FETCHED_AT))


def collect_records(config_dir, storage, n=3, kafka_down=True, id_factory=None):
    """n tane başarılı çekim; Kafka kapalıysa kafka_delivery failed olur."""
    sources = load_sources(config_dir / "sources.yaml")
    alpha = sources.sources[0]
    routes = {ALPHA_SS: [make_response(200, gbfs_body(last_updated=1795714723 + i)) for i in range(n)] + [
        make_response(200, gbfs_body())]}
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1, session=FakeSession(routes),
                        clock=FixedClock(FETCHED_AT))
    pub = publisher(config_dir, admin=ToggleAdmin(down=kafka_down))
    if not kafka_down:
        pub.ensure_topics()
    kwargs = {"id_factory": id_factory} if id_factory else {}
    collector = Collector(sources, client, storage, publisher=pub, **kwargs)
    return [collector.collect_one(alpha, "station_status") for _ in range(n)]


def coordinator(config_dir, storage, *, producer=None, admin=None, inflight=None, min_age=300.0, now=None,
                gate=None, max_auto_attempts=5):
    clock = Clock(now or FETCHED_AT + timedelta(minutes=10))
    gate = gate or KafkaGate(60, clock)
    return ReplayCoordinator(storage, publisher(config_dir, producer, admin, clock=FixedClock(clock.utc)), gate,
                             inflight or InFlightRegistry(), min_age_sec=min_age, interval_sec=900,
                             min_spacing_sec=60, stop_event=threading.Event(), clock=clock,
                             max_auto_attempts=max_auto_attempts)


def delivery(path):
    return json.loads(path.read_text(encoding="utf-8"))["kafka_delivery"]


def body_hashes(storage):
    return {p: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in storage.raw_dir.rglob("*.json") if not p.name.endswith(".meta.json")}


# --------------------------------------------------------------------------- temel davranış


def test_failed_records_are_replayed_and_bodies_unchanged(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    outcomes = collect_records(config_dir, storage, n=3, kafka_down=True)
    assert all(delivery(o.metadata_path)["status"] == "failed" for o in outcomes)
    before = body_hashes(storage)
    producer = FakeProducer()
    run = coordinator(config_dir, storage, producer=producer).run_once("test")
    assert (run.scanned, run.candidates, run.delivered, run.failed) == (3, 3, 3, 0)
    assert len(producer.messages) == 3
    for o in outcomes:
        d = delivery(o.metadata_path)
        assert d["status"] == "delivered" and d["attempts"] == 2      # collector denemesi + replay
    assert body_hashes(storage) == before
    sent = {dict(m["headers"])["collection_id"].decode() for m in producer.messages}
    assert sent == {o.collection_id for o in outcomes}


def test_replay_deferred_while_kafka_down_changes_nothing(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    outcomes = collect_records(config_dir, storage, n=2, kafka_down=True)
    metas_before = {o.metadata_path: o.metadata_path.read_bytes() for o in outcomes}
    coord = coordinator(config_dir, storage, admin=ToggleAdmin(down=True))
    run = coord.run_once("test")
    assert run.deferred and run.scanned == 0
    assert {p: p.read_bytes() for p in metas_before} == metas_before   # deneme sayısı artmaz
    assert coord.needed


def test_recent_orphan_pending_is_skipped_until_min_age(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    sources = load_sources(config_dir / "sources.yaml")
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1,
                        session=FakeSession({ALPHA_SS: [make_response(200, gbfs_body())]}), clock=FixedClock(FETCHED_AT))
    outcome = Collector(sources, client, storage).collect_one(sources.sources[0], "station_status")   # --no-kafka: pending
    assert delivery(outcome.metadata_path)["status"] == "pending"

    young = coordinator(config_dir, storage, now=FETCHED_AT + timedelta(seconds=299))
    run = young.run_once("test")
    assert (run.candidates, run.skipped["recent"]) == (0, 1)
    assert young.needed                                                  # sonraki kontrolde tekrar bakılır
    old = coordinator(config_dir, storage, now=FETCHED_AT + timedelta(seconds=300))
    assert old.run_once("test").delivered == 1


def test_recent_rule_matches_find_candidates(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    [outcome] = collect_records(config_dir, storage, n=1, kafka_down=True)
    doc = storage.read_metadata(outcome.metadata_path)
    doc["kafka_delivery"]["status"] = "pending"
    doc["kafka_delivery"]["last_attempt_at"] = None
    from src.kafka.replay import find_candidates
    storage.update_section(outcome.metadata_path, "kafka_delivery", doc["kafka_delivery"])
    for seconds in (0, 299, 300, 301):
        now = FETCHED_AT + timedelta(seconds=seconds)
        expected_recent = find_candidates(storage, now, 300).skipped_recent == 1
        assert is_recent_pending(doc, now, 300) is expected_recent


def test_delivered_records_are_not_scanned_as_candidates(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    collect_records(config_dir, storage, n=2, kafka_down=False)
    producer = FakeProducer()
    run = coordinator(config_dir, storage, producer=producer).run_once("test")
    assert (run.scanned, run.candidates, len(producer.messages)) == (2, 0, 0)
    assert not run.failed


# --------------------------------------------------------------------------- collector ile çakışma


class BlockingProducer(FakeProducer):
    def __init__(self) -> None:
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()

    def flush(self, timeout=None):
        self.entered.set()
        assert self.release.wait(10)
        return super().flush(timeout)


def test_replay_skips_record_while_collector_job_is_in_flight(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    sources = load_sources(config_dir / "sources.yaml")
    inflight = InFlightRegistry()
    tracker = JobIdTracker(inflight)
    blocking = BlockingProducer()
    pub = publisher(config_dir, blocking)
    pub.ensure_topics()
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1,
                        session=FakeSession({ALPHA_SS: [make_response(200, gbfs_body())]}), clock=FixedClock(FETCHED_AT))
    collector = Collector(sources, client, storage, id_factory=tracker.new_id, publisher=pub)
    clock = SystemClock()
    stop = threading.Event()
    config = ServiceConfig(60, 86400, 900, 60, 900, 300, 1)
    status = ServiceStatus(tmp_path / "logs", clock)
    worker = CollectorWorker(JobSpec(sources.sources[0], "station_status"), WorkerResources(collector, pub), tracker,
                             config=config, clock=clock, stop_event=stop, disk_guard=DiskGuard(tmp_path, 1, clock),
                             gate=KafkaGate(60, clock), status=status)
    job = threading.Thread(target=worker.run_slot, args=(clock.monotonic(),))
    job.start()
    try:
        assert blocking.entered.wait(10)                       # metadata pending yazıldı, flush bekliyor
        [meta] = list(storage.raw_dir.rglob("*.meta.json"))
        assert delivery(meta)["status"] == "pending" and len(inflight) == 1
        snapshot = meta.read_bytes()
        replay_producer = FakeProducer()
        coord = coordinator(config_dir, storage, producer=replay_producer, inflight=inflight, min_age=0,
                            now=FETCHED_AT + timedelta(hours=1))
        run = coord.run_once("test")
        assert run.skipped["in_flight"] == 1 and run.candidates == 0
        assert replay_producer.messages == [] and meta.read_bytes() == snapshot   # replay dokunmadı
    finally:
        blocking.release.set()
        job.join(10)
    assert len(inflight) == 0
    d = delivery(meta)
    assert d["status"] == "delivered" and d["attempts"] == 1    # yalnızca collector yazdı
    assert coord.run_once("test").candidates == 0


def test_status_changed_between_scan_and_send_is_not_replayed(config_dir, tmp_path, monkeypatch):
    storage = RawStorage(tmp_path / "raw")
    [outcome] = collect_records(config_dir, storage, n=1, kafka_down=True)
    original = auto_replay.find_candidates

    def scan_then_finish(storage_, now, min_age_sec):
        summary = original(storage_, now, min_age_sec)
        d = delivery(outcome.metadata_path)
        d.update(status="delivered", partition=0, offset=7)   # tarama sonrası başka bir iş bitirdi
        storage_.update_section(outcome.metadata_path, "kafka_delivery", d)
        return summary

    monkeypatch.setattr(auto_replay, "find_candidates", scan_then_finish)
    producer = FakeProducer()
    run = coordinator(config_dir, storage, producer=producer).run_once("test")
    assert run.skipped["changed"] == 1 and producer.messages == []
    assert delivery(outcome.metadata_path)["offset"] == 7


# --------------------------------------------------------------------------- kontrolsüz tekrar yok


def test_auto_attempts_are_capped_per_record(config_dir, tmp_path, caplog):
    storage = RawStorage(tmp_path / "raw")
    [outcome] = collect_records(config_dir, storage, n=1, kafka_down=True)
    producer = FakeProducer(deliver=False)
    coord = coordinator(config_dir, storage, producer=producer, max_auto_attempts=3)
    runs = []
    for _ in range(5):
        # Kafka sağlam (collector teslimatları başarılı), yalnızca bu kayıt teslim edilemiyor. Görev 4.1'den beri
        # başarısız replay kapıya bildirilir ve sonraki çalışmayı erteler; sınır bu durumda devreye girer.
        coord.gate.report_delivery("ss/alpha", KAFKA_DELIVERED, None)
        runs.append(coord.run_once("test"))
    assert [r.failed for r in runs] == [1, 1, 1, 0, 0]
    assert [r.skipped["capped"] for r in runs] == [0, 0, 0, 1, 1]
    assert len(producer.messages) == 3
    assert delivery(outcome.metadata_path)["attempts"] == 1 + 3
    assert len([r for r in caplog.records if "sınırına ulaşıldı" in r.getMessage()]) == 1


def test_integrity_error_is_not_retried_in_same_process(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    [outcome] = collect_records(config_dir, storage, n=1, kafka_down=True)
    outcome.body_path.write_bytes(b"bozuldu")
    producer = FakeProducer()
    coord = coordinator(config_dir, storage, producer=producer)
    first, second = coord.run_once("test"), coord.run_once("test")
    assert first.integrity_errors == 1 and second.skipped["integrity_known"] == 1
    assert producer.messages == []


def test_two_replays_do_not_run_at_the_same_time(config_dir, tmp_path):
    coord = coordinator(config_dir, RawStorage(tmp_path / "raw"))
    assert coord._run_lock.acquire(blocking=False)
    try:
        assert coord.run_once("test") is None
    finally:
        coord._run_lock.release()


# --------------------------------------------------------------------------- iş parçacığı


def test_run_forever_scans_only_at_startup_when_nothing_is_needed(config_dir, tmp_path, monkeypatch):
    storage = RawStorage(tmp_path / "raw")
    scans = []
    original = auto_replay.find_candidates
    monkeypatch.setattr(auto_replay, "find_candidates", lambda *a, **k: scans.append(1) or original(*a, **k))
    coord = coordinator(config_dir, storage)
    coord.interval_sec = 0.05
    coord.min_spacing_sec = 0
    thread = threading.Thread(target=coord.run_forever)
    thread.start()
    try:
        time.sleep(0.4)                                   # ~8 kontrol slotu; tarama gerekmiyor
        assert len(scans) == 1
        coord.request("delivery_failed")
        deadline = time.monotonic() + 3
        while len(scans) < 2 and time.monotonic() < deadline:
            time.sleep(0.02)
        assert len(scans) == 2
    finally:
        coord.stop_event.set()
        coord.stop()
        thread.join(5)
    assert not thread.is_alive()


def test_wake_runs_replay_immediately(config_dir, tmp_path, monkeypatch):
    storage = RawStorage(tmp_path / "raw")
    scans = []
    original = auto_replay.find_candidates
    monkeypatch.setattr(auto_replay, "find_candidates", lambda *a, **k: scans.append(1) or original(*a, **k))
    coord = coordinator(config_dir, storage)
    coord.min_spacing_sec = 0                             # interval 900 sn: yalnızca uyandırma çalıştırabilir
    thread = threading.Thread(target=coord.run_forever)
    thread.start()
    try:
        deadline = time.monotonic() + 3
        while not scans and time.monotonic() < deadline:
            time.sleep(0.02)
        coord.wake("kafka_recovered")
        while len(scans) < 2 and time.monotonic() < deadline:
            time.sleep(0.02)
        assert len(scans) == 2
    finally:
        coord.stop_event.set()
        coord.stop()
        thread.join(5)


def test_kafka_recovery_triggers_replay_of_records_saved_while_down(config_dir, tmp_path):
    """Kafka kapalıyken toplanan kayıtlar diskte; kapı yeniden açılınca replay hepsini gönderir."""
    storage = RawStorage(tmp_path / "raw")
    outcomes = collect_records(config_dir, storage, n=3, kafka_down=True)
    admin = ToggleAdmin(down=True)
    clock = Clock(FETCHED_AT + timedelta(minutes=10))
    producer = FakeProducer()
    coord_box = {}
    gate = KafkaGate(60, clock, on_recovered=lambda reason: coord_box["c"].wake(reason))
    coord = coordinator(config_dir, storage, producer=producer, admin=admin, gate=gate)
    coord_box["c"] = coord
    assert coord.run_once("startup").deferred
    admin.down = False
    gate.last_probe_mono = None                           # 60 sn geçmiş gibi
    run = coord.run_once("kafka_recovered")
    assert run.delivered == 3
    assert all(delivery(o.metadata_path)["status"] == "delivered" for o in outcomes)
    assert {dict(m["headers"])["collection_id"].decode() for m in producer.messages} == {o.collection_id for o in outcomes}
