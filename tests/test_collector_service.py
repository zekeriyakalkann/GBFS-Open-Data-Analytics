"""Sürekli toplama servisi testleri. Gerçek GBFS API'lerine ve Kafka'ya bağlanmaz."""

from __future__ import annotations

import hashlib
import json
import logging
import signal
import threading
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from conftest import SETTINGS_YAML, FakeSession, FixedClock, gbfs_body, make_response
from src.collectors.collector import (
    KAFKA_DELIVERED,
    KAFKA_DISABLED,
    KAFKA_FAILED,
    KAFKA_NOT_SENT,
    Collector,
    FetchOutcome,
)
from src.collectors.config_loader import (
    KafkaConnection,
    Source,
    SourcesConfig,
    load_settings,
    load_sources,
)
from src.collectors.gbfs_client import GBFSClient
from src.collectors.raw_storage import RawStorage
from src.kafka.producer import RawFeedPublisher
from src.scheduler import collector_service as cs
from src.scheduler.auto_replay import InFlightRegistry
from src.scheduler.collector_service import (
    CollectorService,
    CollectorWorker,
    JobIdTracker,
    JobSpec,
    ServiceConfig,
    ServiceStatus,
    WorkerResources,
    install_signal_handlers,
    kv_line,
    log_daily_summary,
)
from src.scheduler.guards import GIB, DiskGuard, KafkaGate
from src.scheduler.locking import SingleInstanceLock
from src.scheduler.state import read_status
from test_auto_replay import ToggleAdmin
from test_kafka_producer import FakeProducer
from test_scheduler_settings import SCHEDULER_YAML

FETCHED_AT = datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)
CONFIG = ServiceConfig(ss_interval_sec=60, si_interval_sec=86400, si_failure_retry_sec=900, kafka_reconnect_sec=60,
                       replay_interval_sec=900, replay_min_age_sec=300, min_free_disk_bytes=20 * GIB)
CONNECTION = KafkaConnection(bootstrap_servers="localhost:9092")


def source(system_id: str) -> Source:
    return Source(system_id=system_id, name=system_id.title(), timezone="UTC", language="en",
                  feeds={"station_information": f"https://{system_id}.test/station_information.json",
                         "station_status": f"https://{system_id}.test/station_status.json"})


ALPHA = source("alpha")
THREE_SOURCES = SourcesConfig("2.3", (source("alpha"), source("beta"), source("gamma")))


class FakeClock:
    def __init__(self, mono: float = 1000.0) -> None:
        self.mono = mono
        self.start = mono
        self.utc0 = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)

    def monotonic(self) -> float:
        return self.mono

    def utc_now(self) -> datetime:
        return self.utc0 + timedelta(seconds=self.mono - self.start)

    def advance(self, seconds: float) -> None:
        self.mono += seconds


def plenty(path):
    return SimpleNamespace(free=10**15)


def outcome(src: Source, feed: str, ok: bool, kafka_status: str = KAFKA_DISABLED) -> FetchOutcome:
    return FetchOutcome(src.system_id, feed, f"cid-{time.perf_counter_ns()}", ok, 200 if ok else 503,
                        5 if ok else None, None if ok else "http_error: HTTP 503", None, None, kafka_status)


class ScriptedCollector:
    """Sahte saati ilerleten sahte collector. script: [(süre, True|False|Exception)], son öğe tekrarlanır."""

    def __init__(self, clock: FakeClock, stop: threading.Event, script, stop_after: int) -> None:
        self.clock, self.stop, self.script, self.stop_after = clock, stop, list(script), stop_after
        self.calls: list[float] = []

    def collect_one(self, src, feed):
        self.calls.append(self.clock.monotonic())
        duration, result = self.script[min(len(self.calls) - 1, len(self.script) - 1)]
        self.clock.advance(duration)
        if len(self.calls) >= self.stop_after:
            self.stop.set()
        if isinstance(result, Exception):
            raise result
        return outcome(src, feed, result)


def make_worker(tmp_path, feed, collector, clock, stop, *, disk_usage=plenty, first_delay=0.0, config=CONFIG,
                publisher=None, gate=None, status=None):
    status = status or ServiceStatus(tmp_path / "logs", clock)

    def sleeper(seconds):
        clock.advance(seconds)
        return stop.is_set()

    return CollectorWorker(JobSpec(ALPHA, feed), WorkerResources(collector, publisher), JobIdTracker(InFlightRegistry()),
                           config=config, clock=clock, stop_event=stop,
                           disk_guard=DiskGuard(tmp_path, config.min_free_disk_bytes, clock, disk_usage),
                           gate=gate or KafkaGate(config.kafka_reconnect_sec, clock), status=status,
                           first_delay_sec=first_delay, sleeper=sleeper)


def run_worker(tmp_path, feed, script, stop_after, **kwargs):
    clock, stop = FakeClock(), threading.Event()
    collector = ScriptedCollector(clock, stop, script, stop_after)
    worker = make_worker(tmp_path, feed, collector, clock, stop, **kwargs)
    worker.run()
    return worker, collector


# --------------------------------------------------------------------------- zamanlama (sahte saat)


def test_station_status_fixed_rate_slots(tmp_path):
    _, collector = run_worker(tmp_path, "station_status", [(1.5, True)], stop_after=5)
    assert collector.calls == [1000.0, 1060.0, 1120.0, 1180.0, 1240.0]     # bitişe göre kayma yok


def test_overrun_skips_missed_slots_without_catch_up(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        worker, collector = run_worker(tmp_path, "station_status", [(75, True), (1, True)], stop_after=3)
    assert collector.calls == [1000.0, 1120.0, 1180.0]       # 1060 atlandı, arkasından hemen çalışmadı
    job = worker.status.jobs["ss/alpha"]
    assert job.skipped_slots_total == 1
    assert any("1 slot atlandı" in r.getMessage() for r in caplog.records)


def test_long_outage_like_pause_skips_to_next_future_slot(tmp_path):
    """Süreç 2 saat durmuş gibi (uyku): kaçırılan 120 slot telafi edilmez."""
    _, collector = run_worker(tmp_path, "station_status", [(7200.5, True), (1, True)], stop_after=2)
    assert collector.calls == [1000.0, 1000.0 + 121 * 60]


def test_station_information_runs_every_24h_after_success(tmp_path):
    _, collector = run_worker(tmp_path, "station_information", [(2.0, True)], stop_after=3)
    assert collector.calls == [1000.0, 1000.0 + 86400, 1000.0 + 2 * 86400]


def test_station_information_failure_retries_after_900s(tmp_path):
    worker, collector = run_worker(tmp_path, "station_information",
                                   [(63.0, False), (1.0, False), (2.0, True), (1.0, True)], stop_after=4)
    assert collector.calls == [1000.0, 1963.0, 2864.0, 2864.0 + 86400]
    job = worker.status.jobs["si/alpha"]
    assert (job.failures_total, job.consecutive_failures, job.runs_total) == (2, 0, 4)


def test_station_information_initial_delay(tmp_path):
    _, collector = run_worker(tmp_path, "station_information", [(1.0, True)], stop_after=1, first_delay=3600)
    assert collector.calls == [4600.0]


def test_job_exception_does_not_stop_worker(tmp_path, caplog):
    worker, collector = run_worker(tmp_path, "station_status",
                                   [(1, RuntimeError("beklenmedik")), (1, True)], stop_after=3)
    assert collector.calls == [1000.0, 1060.0, 1120.0]
    assert not worker.crashed
    job = worker.status.jobs["ss/alpha"]
    assert job.failures_total == 1 and job.last_ok is True
    assert any("beklenmeyen hata" in r.getMessage() for r in caplog.records)


def test_consecutive_failures_warn_then_recover(tmp_path, caplog):
    with caplog.at_level(logging.INFO):
        run_worker(tmp_path, "station_status", [(1, False)] * 3 + [(1, True)], stop_after=4)
    messages = [r.getMessage() for r in caplog.records]
    assert any("3 ardışık başarısız toplama" in m for m in messages)
    assert any("3 ardışık hatadan sonra yeniden başarılı" in m for m in messages)


def test_disk_guard_blocks_new_collections_and_resumes(tmp_path, caplog):
    values = iter([1 * GIB, 1 * GIB])

    def usage(path):
        return SimpleNamespace(free=next(values, 30 * GIB))

    with caplog.at_level(logging.INFO):
        worker, collector = run_worker(tmp_path, "station_status", [(1, True)], stop_after=2, disk_usage=usage)
    assert collector.calls == [1120.0, 1180.0]              # 1000 ve 1060 slotlarında toplama yok
    job = worker.status.jobs["ss/alpha"]
    assert (job.disk_skipped_total, job.runs_total) == (2, 2)
    errors = [r for r in caplog.records if r.levelno == logging.ERROR and "DİSK KORUMASI" in r.getMessage()]
    assert len(errors) == 1
    assert any("Disk koruması kalktı" in r.getMessage() for r in caplog.records)
    assert any("result=disk_guard" in r.getMessage() for r in caplog.records)


def test_disk_guard_on_si_uses_failure_retry(tmp_path):
    values = iter([1 * GIB])

    def usage(path):
        return SimpleNamespace(free=next(values, 30 * GIB))

    _, collector = run_worker(tmp_path, "station_information", [(1, True)], stop_after=1, disk_usage=usage)
    assert collector.calls == [1900.0]


def test_same_worker_cannot_run_two_collections_at_once(tmp_path):
    clock, stop = FakeClock(), threading.Event()
    worker = make_worker(tmp_path, "station_status", ScriptedCollector(clock, stop, [(1, True)], 99), clock, stop)
    assert worker._busy.acquire(blocking=False)
    with pytest.raises(RuntimeError, match="eşzamanlı"):
        worker.run_slot(1000.0)
    worker._busy.release()


def test_structured_job_line(tmp_path, caplog):
    with caplog.at_level(logging.INFO, logger="gbfs.scheduler.job"):
        run_worker(tmp_path, "station_status", [(1.25, True)], stop_after=1)
    [line] = [r.getMessage() for r in caplog.records if r.name == "gbfs.scheduler.job"]
    for part in ("job=ss/alpha", "source=alpha", "feed=station_status", "result=ok",
                 "scheduled_at=2026-11-28T12:00:00.000000Z", "started_at=", "finished_at=", "duration_ms=1250",
                 "http=200", "records=5", "kafka=disabled", "offset=-", "skipped_slots=0", "collection_id=cid-"):
        assert part in line


def test_stop_during_wait_ends_worker_and_closes_resources(tmp_path):
    clock, stop = FakeClock(), threading.Event()
    closed = []
    worker = CollectorWorker(JobSpec(ALPHA, "station_information"),
                             WorkerResources(ScriptedCollector(clock, stop, [(1, True)], 99), None,
                                             lambda: closed.append(1)),
                             JobIdTracker(InFlightRegistry()), config=CONFIG, clock=clock, stop_event=stop,
                             disk_guard=DiskGuard(tmp_path, 1, clock, plenty), gate=KafkaGate(60, clock),
                             status=ServiceStatus(tmp_path / "logs", clock), first_delay_sec=86400,
                             sleeper=lambda s: stop.set() or True)
    worker.run()
    assert closed == [1] and worker.collector.calls == []
    worker.close()
    assert closed == [1]                                   # ikinci kapanış bir şey yapmaz


# --------------------------------------------------------------------------- Kafka (gerçek Collector, sahte Kafka)


def test_kafka_down_keeps_raw_data_and_reconnects_at_most_every_60s(config_dir, tmp_path):
    clock, stop = FakeClock(), threading.Event()
    storage = RawStorage(tmp_path / "raw")
    sources = load_sources(config_dir / "sources.yaml")
    routes = {"https://alpha.test/station_status.json": [make_response(200, gbfs_body())]}
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1, session=FakeSession(routes),
                        clock=FixedClock(FETCHED_AT))
    admin = ToggleAdmin(down=True)
    producer = FakeProducer()
    settings = load_settings(config_dir / "settings.yaml", project_root=config_dir)
    publisher = RawFeedPublisher(settings.kafka, CONNECTION, producer, admin)
    recovered = []
    gate = KafkaGate(60, clock, on_recovered=recovered.append)
    tracker = JobIdTracker(InFlightRegistry())
    collector = Collector(sources, client, storage, id_factory=tracker.new_id, publisher=publisher)

    class Wrapper:
        calls = 0

        def collect_one(self, src, feed):
            Wrapper.calls += 1
            if Wrapper.calls == 5:
                stop.set()
            clock.advance(1)
            result = collector.collect_one(src, feed)
            if Wrapper.calls == 3:
                admin.down = False              # 3. işten sonra Kafka geri geldi
            return result

    config = ServiceConfig(20, 86400, 900, 60, 900, 300, 1)

    def sleeper(seconds):
        clock.advance(seconds)
        return stop.is_set()

    worker = CollectorWorker(JobSpec(sources.sources[0], "station_status"), WorkerResources(Wrapper(), publisher),
                             tracker, config=config, clock=clock, stop_event=stop,
                             disk_guard=DiskGuard(tmp_path, 1, clock, plenty), gate=gate,
                             status=ServiceStatus(tmp_path / "logs", clock), sleeper=sleeper)
    worker.run()
    metas = sorted(storage.raw_dir.rglob("*.meta.json"))
    statuses = [json.loads(p.read_text(encoding="utf-8"))["kafka_delivery"]["status"] for p in metas]
    # Slotlar 1000, 1020, 1040: Kafka kapalı (deneme yalnızca 1000'de); 1060: deneme 2 başarılı
    assert Counter(statuses) == Counter({"failed": 3, "delivered": 2})
    assert gate.probes == 2 and recovered == ["kafka_recovered"]
    for p in metas:                                       # ham veri korunur, SHA-256 tutar
        doc = json.loads(p.read_text(encoding="utf-8"))
        body = storage.raw_dir / doc["raw_file"]["path"]
        assert hashlib.sha256(body.read_bytes()).hexdigest() == doc["raw_file"]["sha256"]
    assert len(producer.messages) == 2


# --------------------------------------------------------------------------- servis (gerçek iş parçacıkları)


class StubPublisher:
    def __init__(self) -> None:
        self.available = True
        self.flushes = 0

    def ensure_topics(self) -> None:
        self.available = True

    def flush(self):
        self.flushes += 1
        return {}

    def close(self):
        self.closes = getattr(self, "closes", 0) + 1
        return self.flush()


class ThreadedCollector:
    def __init__(self, name: str, work_sec: float = 0.005, fail: bool = False) -> None:
        self.name, self.work_sec, self.fail = name, work_sec, fail
        self.calls: list[float] = []
        self.threads: set[str] = set()
        self.active = 0
        self.max_active = 0
        self._lock = threading.Lock()

    def collect_one(self, src, feed):
        with self._lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            self.calls.append(time.monotonic())
            self.threads.add(threading.current_thread().name)
            time.sleep(self.work_sec)
            if self.fail:
                raise RuntimeError(f"{self.name} her zaman hata verir")
            return outcome(src, feed, True, KAFKA_DELIVERED)
        finally:
            with self._lock:
                self.active -= 1


def build_service(tmp_path, *, ss_interval=0.1, si_interval=3600, overrides=None, replay_publisher="stub", **kwargs):
    created: dict[str, tuple] = {}
    overrides = overrides or {}

    def make(spec, id_factory):
        collector = overrides.get(spec.name) or ThreadedCollector(spec.name)
        publisher = StubPublisher()
        closed = []
        created[spec.name] = (collector, publisher, closed, id_factory)
        return WorkerResources(collector, publisher, lambda: (publisher.flush(), closed.append(1)))

    config = ServiceConfig(ss_interval, si_interval, 1800, 60, 900, 300, 1)
    replay_publisher = StubPublisher() if replay_publisher == "stub" else replay_publisher
    service = CollectorService(THREE_SOURCES, config, raw_dir=tmp_path / "raw", logs_dir=tmp_path / "logs",
                               make_resources=make, replay_publisher=replay_publisher, housekeeping_sec=0.02,
                               heartbeat_sec=0.1, **kwargs)
    return service, created


def test_six_independent_workers_and_one_failing_does_not_affect_others(tmp_path):
    failing = ThreadedCollector("ss/beta", fail=True)
    service, created = build_service(tmp_path, overrides={"ss/beta": failing})
    assert service.run(run_for_sec=0.8) == 0
    assert sorted(created) == ["si/alpha", "si/beta", "si/gamma", "ss/alpha", "ss/beta", "ss/gamma"]
    for name, (collector, publisher, closed, _) in created.items():
        assert len(collector.threads) == 1, name                      # her iş kendi iş parçacığında
        assert collector.max_active == 1, name                        # aynı iş için eşzamanlı toplama yok
        assert closed == [1] and publisher.flushes == 1, name         # kapanışta flush
        expected_min = 4 if name.startswith("ss/") else 1
        assert len(collector.calls) >= expected_min, (name, len(collector.calls))
    assert len(created["si/alpha"][0].calls) == 1                     # SI: önceki çekim yok -> hemen, bir kez
    assert len({id(c[0]) for c in created.values()}) == 6             # paylaşılan Collector yok
    assert len({id(c[1]) for c in created.values()}) == 6             # paylaşılan publisher yok
    assert len({c[0].threads.pop() for c in created.values()}) == 6
    assert service.status.jobs["ss/beta"].failures_total >= 4
    assert service.status.jobs["ss/alpha"].failures_total == 0
    status = read_status(tmp_path / "logs", "collector")
    assert status["service"]["state"] == "stopped" and status["service"]["stop_reason"] == "run_for_sec=0.8"
    assert set(status["jobs"]) == set(created)
    assert status["replay"]["reason"] == "startup"


def test_slow_job_does_not_overlap_and_skips_slots(tmp_path):
    slow = ThreadedCollector("ss/alpha", work_sec=0.25)
    service, created = build_service(tmp_path, overrides={"ss/alpha": slow})
    service.run(run_for_sec=1.0)
    assert slow.max_active == 1
    assert service.status.jobs["ss/alpha"].skipped_slots_total >= 2
    fast = created["ss/gamma"][0]
    assert len(fast.calls) > len(slow.calls)                          # yavaş iş diğerini yavaşlatmaz


def test_shared_publisher_is_rejected(tmp_path):
    shared = StubPublisher()

    def make(spec, id_factory):
        return WorkerResources(ThreadedCollector(spec.name), shared)

    service = CollectorService(THREE_SOURCES, CONFIG, raw_dir=tmp_path / "raw", logs_dir=tmp_path / "logs",
                               make_resources=make)
    with pytest.raises(RuntimeError, match="paylaşılıyor"):
        service._build_workers()


def test_ctrl_c_handler_stops_service_gracefully(tmp_path):
    slow = ThreadedCollector("ss/alpha", work_sec=0.3)
    service, created = build_service(tmp_path, overrides={"ss/alpha": slow})
    exits = []
    handler, restore = install_signal_handlers(service, force_exit=exits.append)
    result = {}
    thread = threading.Thread(target=lambda: result.setdefault("code", service.run()))
    try:
        thread.start()
        deadline = time.monotonic() + 5
        while slow.active == 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        handler(signal.SIGINT, None)                                   # iş sürerken Ctrl+C
        thread.join(10)
        assert not thread.is_alive() and result["code"] == 0
        assert service.stop_reason == "SIGINT"
        assert slow.max_active == 1 and slow.active == 0               # çalışan iş tamamlandı
        assert all(c[2] == [1] for c in created.values())              # bütün worker'lar kapandı
        assert service.status.jobs["ss/alpha"].runs_total == len(slow.calls)   # yarım iş yok
        handler(signal.SIGINT, None)                                   # ikinci Ctrl+C: zorla çıkış
        assert exits == [130]
    finally:
        restore()
        service.request_stop("test")
        thread.join(5)


def test_inflight_ids_are_released_after_each_job(tmp_path):
    seen = []

    class IdCollector(ThreadedCollector):
        def collect_one(self, src, feed):
            cid = self.id_factory()
            seen.append(cid in service.inflight)
            return super().collect_one(src, feed)

    collector = IdCollector("ss/alpha")
    service, created = build_service(tmp_path, overrides={"ss/alpha": collector})
    collector.id_factory = None

    original_make = service.make_resources

    def make(spec, id_factory):
        resources = original_make(spec, id_factory)
        if spec.name == "ss/alpha":
            collector.id_factory = id_factory
        return resources

    service.make_resources = make
    service.run(run_for_sec=0.4)
    assert seen and all(seen)
    assert len(service.inflight) == 0


def test_startup_uses_raw_data_for_si_delay_and_logs_gap(tmp_path, caplog):
    storage = RawStorage(tmp_path / "raw")
    from test_scheduler_state import save
    recent = datetime.now(timezone.utc) - timedelta(hours=1)
    save(storage, "alpha", "station_information", recent)
    save(storage, "alpha", "station_status", datetime.now(timezone.utc) - timedelta(hours=2, seconds=30))
    service, created = build_service(tmp_path, ss_interval=60, si_interval=86400, replay_publisher=None)
    with caplog.at_level(logging.INFO, logger="gbfs.scheduler"):
        service.run(run_for_sec=0.3)
    assert created["si/alpha"][0].calls == []                           # 23 saat sonra çalışacak
    assert len(created["si/beta"][0].calls) == 1                        # önceki çekim yok -> hemen
    messages = [r.getMessage() for r in caplog.records]
    assert any("[ss/alpha] Son çekim" in m and "~120 slot" in m for m in messages)
    assert any("[si/alpha]" in m and "(scheduled)" in m for m in messages)
    assert service.status.jobs["si/alpha"].next_scheduled_at is not None


# --------------------------------------------------------------------------- status ve özet


def test_daily_counters_and_summary(tmp_path, caplog):
    clock = FakeClock()
    status = ServiceStatus(tmp_path / "logs", clock)
    status.update_job("ss/alpha", lambda j: None, Counter(slots=1, runs=1, ok=1), date(2026, 11, 27))
    status.update_job("ss/alpha", lambda j: None, Counter(slots=1, runs=1, failed=1), date(2026, 11, 28))
    popped = status.pop_days(date(2026, 11, 28))
    assert [d for d, _ in popped] == [date(2026, 11, 27)]
    with caplog.at_level(logging.INFO, logger="gbfs.scheduler"):
        log_daily_summary(*popped[0])
    lines = [r.getMessage() for r in caplog.records]
    assert any("Günlük özet 2026-11-27 job=ss/alpha slots=1 runs=1 ok=1 failed=0" in m for m in lines)
    assert any("job=TOPLAM" in m for m in lines)
    assert [d for d, _ in status.pop_days(None)] == [date(2026, 11, 28)]


def test_status_write_failure_is_logged_not_raised(tmp_path, caplog):
    def broken(*args, **kwargs):
        raise PermissionError(13, "kilitli (test)")

    status = ServiceStatus(tmp_path / "logs", FakeClock(), writer=broken)
    status.update_job("ss/alpha", lambda j: None)
    assert status.write_errors == 1
    assert any("Status dosyası yazılamadı" in r.getMessage() for r in caplog.records)


def test_kv_line_quotes_values_with_spaces():
    line = kv_line({"a": 1, "b": None, "c": True, "d": "iki kelime", "e": "x=y",
                    "f": datetime(2026, 11, 28, tzinfo=timezone.utc)})
    assert line == 'a=1 b=- c=true d="iki kelime" e="x=y" f=2026-11-28T00:00:00.000000Z'


# --------------------------------------------------------------------------- collect_one ve CLI


def test_collect_one_matches_run_once_record(config_dir, tmp_path):
    sources = load_sources(config_dir / "sources.yaml")
    body = gbfs_body()
    routes = {u: [make_response(200, body)] for u in ("https://alpha.test/station_status.json",)}

    def collector(raw, ids):
        client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1, session=FakeSession(routes),
                            clock=FixedClock(FETCHED_AT))
        return Collector(sources, client, RawStorage(raw), id_factory=lambda: next(ids))

    one = collector(tmp_path / "a", iter(["cid-1"])).collect_one(sources.sources[0], "station_status")
    assert one.ok and one.kafka_status == KAFKA_DISABLED and one.collection_id == "cid-1"
    doc = json.loads(one.metadata_path.read_text(encoding="utf-8"))
    assert doc["kafka_delivery"]["status"] == "pending" and doc["raw_file"]["sha256"] == hashlib.sha256(body).hexdigest()
    with pytest.raises(ValueError, match="Toplanmayan besleme"):
        collector(tmp_path / "b", iter(["x"])).collect_one(sources.sources[0], "gbfs")


def test_collect_one_with_publisher_records_delivery(config_dir, tmp_path):
    sources = load_sources(config_dir / "sources.yaml")
    routes = {"https://alpha.test/station_status.json": [make_response(503, "")]}
    settings = load_settings(config_dir / "settings.yaml", project_root=config_dir)
    from test_kafka_producer import FakeAdmin
    publisher = RawFeedPublisher(settings.kafka, CONNECTION, FakeProducer(), FakeAdmin())
    publisher.ensure_topics()
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1, session=FakeSession(
        {**routes, "https://alpha.test/station_information.json": [make_response(200, gbfs_body())]}),
        clock=FixedClock(FETCHED_AT))
    c = Collector(sources, client, RawStorage(tmp_path), publisher=publisher)
    failed = c.collect_one(sources.sources[0], "station_status")
    ok = c.collect_one(sources.sources[0], "station_information")
    assert (failed.ok, failed.kafka_status) == (False, KAFKA_NOT_SENT)
    assert (ok.ok, ok.kafka_status, ok.kafka_offset) == (True, KAFKA_DELIVERED, 0)
    assert json.loads(ok.metadata_path.read_text(encoding="utf-8"))["kafka_delivery"]["status"] == "delivered"


@pytest.fixture
def service_config(config_dir, tmp_path, monkeypatch):
    (config_dir / "settings.yaml").write_text(SETTINGS_YAML + SCHEDULER_YAML, encoding="utf-8")
    root = tmp_path / "proje"
    monkeypatch.setattr(cs, "load_sources", lambda: load_sources(config_dir / "sources.yaml"))
    monkeypatch.setattr(cs, "load_settings", lambda: load_settings(config_dir / "settings.yaml", project_root=root))
    from src.collectors import config_loader
    monkeypatch.setattr(cs, "load_scheduler_settings",
                        lambda: config_loader.load_scheduler_settings(config_dir / "settings.yaml"))
    return root


def test_second_service_instance_is_refused(service_config, capsys):
    logs = service_config / "logs"
    with SingleInstanceLock(logs / cs.LOCK_FILE_NAME):
        assert cs.main(["--no-kafka", "--run-for-sec", "1"]) == cs.EXIT_ALREADY_RUNNING
    assert "Başka bir örnek çalışıyor" in capsys.readouterr().err
    assert sorted(p.name for p in logs.iterdir()) == [cs.LOCK_FILE_NAME]   # log yazılmadı, iş başlamadı


def test_invalid_scheduler_config_exits_2(config_dir, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cs, "load_sources", lambda: load_sources(config_dir / "sources.yaml"))
    monkeypatch.setattr(cs, "load_settings", lambda: load_settings(config_dir / "settings.yaml", project_root=tmp_path))
    from src.collectors import config_loader
    monkeypatch.setattr(cs, "load_scheduler_settings",
                        lambda: config_loader.load_scheduler_settings(config_dir / "settings.yaml"))
    assert cs.main(["--no-kafka"]) == cs.EXIT_CONFIG
    assert "scheduler" in capsys.readouterr().err


def test_main_runs_and_stops_with_no_kafka(service_config, monkeypatch):
    """main(): kilit, günlük log, servis. Ağ yok: production_resources sahte collector üretir."""
    def fake_resources(sources_config, settings, connection):
        assert connection is None
        return lambda spec, id_factory: WorkerResources(ThreadedCollector(spec.name), None)

    monkeypatch.setattr(cs, "production_resources", fake_resources)
    root_logger = logging.getLogger()
    before = list(root_logger.handlers)
    try:
        assert cs.main(["--no-kafka", "--run-for-sec", "0.3"]) == 0
    finally:
        for handler in list(root_logger.handlers):
            if handler not in before:
                root_logger.removeHandler(handler)
                handler.close()
        for name in cs.SERVICE_LOGGER_LEVELS:
            logging.getLogger(name).setLevel(logging.NOTSET)
    logs = service_config / "logs"
    names = sorted(p.name for p in logs.iterdir())
    assert any(n.startswith("collector_service-") and n.endswith(".log") for n in names)
    status = read_status(logs, "collector")
    assert status["service"]["state"] == "stopped" and status["service"]["kafka_enabled"] is False
    with SingleInstanceLock(logs / cs.LOCK_FILE_NAME):                  # kilit bırakıldı
        pass
