"""Gün 8 / Görev 4.1: recovery sonrası dört hedefli düzeltmenin testleri.

1. Status dosyasındaki kafka bölümü teslimat durumu değişince güncellenir.
2. Servis modunda librdkafka INFO satırları bastırılır (CLI etkilenmez).
3. Son teslimat başarısızsa otomatik replay ertelenir; Kafka'nın geri geldiği anlaşılınca tetiklenir.
4. Windows'ta servis devraldığı "Ctrl+C yok say" bayrağını kapatır.
"""

from __future__ import annotations

import json
import logging
import signal
import sys
import threading
import time
from datetime import timedelta

import pytest

from src.collectors.collector import KAFKA_DELIVERED, KAFKA_FAILED, configure_logging
from src.collectors.raw_storage import RawStorage
from src.scheduler import collector_service as cs
from src.scheduler.auto_replay import DEFERRED_KAFKA_UNAVAILABLE, DEFERRED_LAST_DELIVERY_FAILED
from src.scheduler.collector_service import (
    SERVICE_LOGGER_LEVELS,
    CollectorService,
    ServiceConfig,
    ServiceStatus,
    WorkerResources,
    configure_service_loggers,
    install_signal_handlers,
)
from src.scheduler.guards import KafkaGate
from src.scheduler.state import JobStatus, read_status
from src.scheduler.timing import SystemClock
from test_auto_replay import FETCHED_AT, Clock, ToggleAdmin, collect_records, coordinator, delivery
from test_collector_service import THREE_SOURCES, StubPublisher, ThreadedCollector
from test_kafka_producer import FakeProducer

CONFIG = ServiceConfig(60, 86400, 900, 60, 900, 300, 1)


def make_service(tmp_path) -> CollectorService:
    def make(spec, id_factory):
        return WorkerResources(ThreadedCollector(spec.name), StubPublisher())

    return CollectorService(THREE_SOURCES, CONFIG, raw_dir=tmp_path / "raw", logs_dir=tmp_path / "logs",
                            make_resources=make, replay_publisher=StubPublisher())


# --------------------------------------------------------------------------- 1. status dosyası


def test_status_updated_when_delivery_fails_and_recovers(tmp_path):
    service = make_service(tmp_path)
    service.gate.report_delivery("ss/alpha", KAFKA_DELIVERED, None)
    assert read_status(tmp_path / "logs", "collector")["kafka"]["delivery_ok"] is True
    service.gate.report_delivery("ss/alpha", KAFKA_FAILED, "delivery_error: test")
    kafka = read_status(tmp_path / "logs", "collector")["kafka"]
    assert kafka["delivery_ok"] is False                      # iş satırı beklenmeden, değişiklik anında
    service.gate.report_delivery("ss/alpha", KAFKA_DELIVERED, None)
    assert read_status(tmp_path / "logs", "collector")["kafka"]["delivery_ok"] is True


def test_connection_and_delivery_states_are_separate(tmp_path):
    service = make_service(tmp_path)
    service.gate.report_delivery("ss/alpha", KAFKA_DELIVERED, None)
    kafka = read_status(tmp_path / "logs", "collector")["kafka"]
    assert kafka["available"] is None and kafka["delivery_ok"] is True    # teslimat bağlantı alanını değiştirmez
    publisher = StubPublisher()
    publisher.available = False
    service.gate.ensure(publisher, "ss/alpha")                              # ensure_topics başarılı
    kafka = read_status(tmp_path / "logs", "collector")["kafka"]
    assert kafka["available"] is True and kafka["probes_total"] == 1


def test_every_write_reads_live_kafka_and_disk_state(tmp_path):
    service = make_service(tmp_path)
    service.gate.delivery_ok = False                          # kapı dışından değişse bile
    service.status.update_job("ss/alpha", lambda j: None)    # sıradan bir iş yazımı
    status = read_status(tmp_path / "logs", "collector")
    assert status["kafka"]["delivery_ok"] is False
    assert set(status["disk"]) == {"blocked", "free_bytes", "min_free_bytes", "blocked_checks_total"}


def test_concurrent_worker_updates_do_not_lose_data(tmp_path):
    clock = SystemClock()
    status = ServiceStatus(tmp_path / "logs", clock)
    gate = KafkaGate(60, clock, on_change=status.write)
    status.live_sections["kafka"] = gate.snapshot
    names = [f"ss/w{i}" for i in range(8)]
    seen_partial = []
    stop = threading.Event()

    def reader():
        path = tmp_path / "logs" / "status" / "collector.json"
        while not stop.is_set():
            try:
                json.loads(path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                pass
            except PermissionError:
                pass                                             # Windows: replace anında okuma reddedilebilir
            except json.JSONDecodeError as exc:                  # yarım dosya: atomiklik bozulmuş olurdu
                seen_partial.append(str(exc))
            time.sleep(0.001)

    def worker(name):
        for i in range(40):
            def apply(job, i=i):
                job.runs_total = i + 1
            status.update_job(name, apply)
            gate.report_delivery(name, KAFKA_DELIVERED if i % 2 else KAFKA_FAILED, "test")

    reading = threading.Thread(target=reader)
    reading.start()
    threads = [threading.Thread(target=worker, args=(n,)) for n in names]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    stop.set()
    reading.join(5)
    status.write()                                               # son durum
    final = read_status(tmp_path / "logs", "collector")
    assert seen_partial == []
    assert {n: final["jobs"][n]["runs_total"] for n in names} == {n: 40 for n in names}
    assert final["kafka"]["delivery_ok"] is True                 # son bildirimler DELIVERED (i = 39)
    assert [p.name for p in (tmp_path / "logs" / "status").iterdir()] == ["collector.json"]   # geçici dosya yok


def test_status_writes_stay_atomic(tmp_path, monkeypatch):
    """Yazım hâlâ state.write_status -> write_json_atomic (geçici dosya + os.replace) üzerinden yapılır."""
    from src.scheduler import state
    calls = []
    real = state.write_json_atomic
    monkeypatch.setattr(state, "write_json_atomic", lambda path, doc, **kw: calls.append(path) or real(path, doc, **kw))
    service = make_service(tmp_path)
    service.gate.report_delivery("ss/alpha", KAFKA_FAILED, "x")
    assert calls and all(p.name == "collector.json" for p in calls)


# --------------------------------------------------------------------------- 2. librdkafka logları


@pytest.fixture
def restore_logger_levels():
    names = list(SERVICE_LOGGER_LEVELS)
    before = {n: logging.getLogger(n).level for n in names}
    yield
    for n, level in before.items():
        logging.getLogger(n).setLevel(level)


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(record)


def emit_librdkafka_levels(handler):
    logger = logging.getLogger("gbfs.kafka.librdkafka")
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    try:
        logger.info("FAIL [producer] Connect to ipv4#127.0.0.1:9092 failed")
        logger.warning("GETPID Failed to acquire idempotence PID")
        logger.error("ERROR all brokers down")
    finally:
        root.removeHandler(handler)
        root.setLevel(old_level)
    return [r.levelname for r in handler.records if r.name == "gbfs.kafka.librdkafka"]


def test_service_mode_suppresses_librdkafka_info_but_keeps_warnings(restore_logger_levels):
    configure_service_loggers()
    assert emit_librdkafka_levels(ListHandler()) == ["WARNING", "ERROR"]
    assert logging.getLogger("gbfs.collector").level == logging.WARNING
    assert logging.getLogger("gbfs.scheduler").level == logging.NOTSET      # servisin kendi logları kısılmaz
    assert logging.getLogger("gbfs.kafka").level == logging.NOTSET          # gbfs.kafka (producer) INFO kalır


def test_cli_logging_keeps_librdkafka_info(tmp_path, restore_logger_levels):
    """Tek seferlik collector/replay CLI'sinin yolu (configure_logging) librdkafka seviyesine dokunmaz."""
    for name in SERVICE_LOGGER_LEVELS:
        logging.getLogger(name).setLevel(logging.NOTSET)
    root = logging.getLogger()
    before = list(root.handlers)
    try:
        configure_logging(tmp_path, "cli.log")
        assert logging.getLogger("gbfs.kafka.librdkafka").level == logging.NOTSET
        assert emit_librdkafka_levels(ListHandler()) == ["INFO", "WARNING", "ERROR"]
    finally:
        for handler in list(root.handlers):
            if handler not in before:
                root.removeHandler(handler)
                handler.close()


def test_importing_service_module_does_not_change_levels():
    import importlib
    import subprocess
    code = ("import logging, src.scheduler.collector_service as m; "
            "print(logging.getLogger('gbfs.kafka.librdkafka').level, logging.getLogger('gbfs.collector').level)")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True,
                         cwd=str(importlib.import_module("src").__path__[0] + "/..")).stdout.split()
    assert out == ["0", "0"]


# --------------------------------------------------------------------------- 3. replay ertelemesi


def test_replay_deferred_after_failed_delivery_without_touching_records(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    outcomes = collect_records(config_dir, storage, n=3, kafka_down=True)
    before = {o.metadata_path: o.metadata_path.read_bytes() for o in outcomes}
    producer = FakeProducer()
    coord = coordinator(config_dir, storage, producer=producer)
    coord.gate.report_delivery("ss/alpha", KAFKA_FAILED, "delivery_error: test")   # kesinti
    runs = [coord.run_once("periodic") for _ in range(3)]
    assert all(r.deferred and r.deferred_reason == DEFERRED_LAST_DELIVERY_FAILED for r in runs)
    assert all(r.scanned == 0 for r in runs)
    assert producer.messages == []
    assert {p: p.read_bytes() for p in before} == before          # attempts değişmedi
    assert coord.needed


def test_deferral_reasons_are_distinguished(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    down = coordinator(config_dir, storage, admin=ToggleAdmin(down=True))
    assert down.run_once("x").deferred_reason == DEFERRED_KAFKA_UNAVAILABLE
    failing = coordinator(config_dir, storage)
    failing.gate.report_delivery("ss/alpha", KAFKA_FAILED, "x")
    assert failing.run_once("x").deferred_reason == DEFERRED_LAST_DELIVERY_FAILED


def test_replay_runs_normally_when_last_delivery_ok(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    collect_records(config_dir, storage, n=2, kafka_down=True)
    coord = coordinator(config_dir, storage)
    coord.gate.report_delivery("ss/alpha", KAFKA_DELIVERED, None)
    run = coord.run_once("periodic")
    assert not run.deferred and run.delivered == 2
    assert coord.gate.delivery_ok is True


def test_failed_replay_marks_delivery_failed_so_next_runs_defer(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    [outcome] = collect_records(config_dir, storage, n=1, kafka_down=True)
    coord = coordinator(config_dir, storage, producer=FakeProducer(deliver=False))
    first = coord.run_once("periodic")
    assert first.failed == 1 and coord.gate.delivery_ok is False
    later = [coord.run_once("periodic") for _ in range(4)]
    assert all(r.deferred_reason == DEFERRED_LAST_DELIVERY_FAILED for r in later)
    assert delivery(outcome.metadata_path)["attempts"] == 2          # collector 1 + replay 1; daha fazla artmadı


def test_kafka_recovery_wakes_deferred_replay(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    outcomes = collect_records(config_dir, storage, n=3, kafka_down=True)
    holder = {}
    gate = KafkaGate(60, Clock(FETCHED_AT), on_recovered=lambda reason: holder["c"].wake(reason))
    producer = FakeProducer()
    coord = coordinator(config_dir, storage, producer=producer, gate=gate)
    holder["c"] = coord
    coord.min_spacing_sec = 60
    gate.report_delivery("ss/alpha", KAFKA_FAILED, "kesinti")
    thread = threading.Thread(target=coord.run_forever)
    thread.start()
    try:
        deadline = time.monotonic() + 5
        while not coord.runs and time.monotonic() < deadline:
            time.sleep(0.01)
        assert coord.runs[0].deferred                              # açılış: ertelendi
        gate.report_delivery("ss/alpha", KAFKA_DELIVERED, None)    # collector teslimatı: Kafka geri geldi
        while len(coord.runs) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(coord.runs) == 2                                 # 900 sn beklenmedi; ertelenen çalışma aralığı tüketmedi
        assert coord.runs[1].delivered == 3
    finally:
        coord.stop_event.set()
        coord.stop()
        thread.join(5)
    assert all(delivery(o.metadata_path)["status"] == "delivered" for o in outcomes)


def test_wake_within_spacing_runs_when_spacing_elapses(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    coord = coordinator(config_dir, storage)
    coord.min_spacing_sec = 0.3
    thread = threading.Thread(target=coord.run_forever)
    thread.start()
    try:
        deadline = time.monotonic() + 5
        while not coord.runs and time.monotonic() < deadline:
            time.sleep(0.01)
        started = time.monotonic()
        coord.wake("kafka_recovered")                               # açılıştan hemen sonra: aralık dolmadı
        while len(coord.runs) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        waited = time.monotonic() - started
        assert len(coord.runs) == 2 and 0.1 < waited < 2.0          # ~0,3 sn sonra; 900 sn değil
    finally:
        coord.stop_event.set()
        coord.stop()
        thread.join(5)


def test_two_replays_cannot_run_concurrently(config_dir, tmp_path):
    storage = RawStorage(tmp_path / "raw")
    collect_records(config_dir, storage, n=1, kafka_down=True)

    class SlowProducer(FakeProducer):
        def flush(self, timeout=None):
            time.sleep(0.3)
            return super().flush(timeout)

    coord = coordinator(config_dir, storage, producer=SlowProducer())
    results = []
    threads = [threading.Thread(target=lambda: results.append(coord.run_once("x"))) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert sorted(r is None for r in results) == [False, True]       # biri çalıştı, diğeri başlatılmadı
    assert [r for r in results if r is not None][0].delivered == 1


# --------------------------------------------------------------------------- 4. Windows Ctrl+C


@pytest.fixture
def signals_restored():
    names = [s for s in ("SIGINT", "SIGTERM", "SIGBREAK") if hasattr(signal, s)]
    before = {s: signal.getsignal(getattr(signal, s)) for s in names}
    yield
    for s, handler in before.items():
        signal.signal(getattr(signal, s), handler)


def test_windows_enables_console_ctrl_c_and_installs_handlers(tmp_path, signals_restored):
    calls = []
    service = make_service(tmp_path)
    handler, restore = install_signal_handlers(service, force_exit=lambda code: None, platform="win32",
                                               enable_ctrl_c=lambda: calls.append(1) or True)
    try:
        assert calls == [1]
        installed = [getattr(signal, s) for s in ("SIGINT", "SIGTERM", "SIGBREAK") if hasattr(signal, s)]
        assert all(signal.getsignal(sig) is handler for sig in installed)
    finally:
        restore()
    assert signal.getsignal(signal.SIGINT) is not handler


@pytest.mark.parametrize("sig_name", ["SIGINT", "SIGBREAK"])
def test_ctrl_c_and_ctrl_break_request_controlled_stop(tmp_path, signals_restored, sig_name):
    if not hasattr(signal, sig_name):
        pytest.skip(f"{sig_name} bu platformda yok")
    service = make_service(tmp_path)
    exits = []
    handler, restore = install_signal_handlers(service, force_exit=exits.append, platform="win32",
                                               enable_ctrl_c=lambda: True)
    try:
        handler(getattr(signal, sig_name), None)
        assert service.stop_event.is_set() and service.stop_reason == sig_name and exits == []
        handler(signal.SIGINT, None)                                  # ikinci sinyal: hemen çık
        assert exits == [130]
    finally:
        restore()


def test_controlled_stop_via_handler_while_service_runs(tmp_path, signals_restored):
    service = make_service(tmp_path)
    service.housekeeping_sec = 0.02
    handler, restore = install_signal_handlers(service, force_exit=lambda code: None, platform="win32",
                                               enable_ctrl_c=lambda: True)
    result = {}
    thread = threading.Thread(target=lambda: result.setdefault("code", service.run()))
    try:
        thread.start()
        time.sleep(0.3)
        handler(getattr(signal, "SIGBREAK", signal.SIGINT), None)
        thread.join(10)
        assert not thread.is_alive() and result["code"] == 0
        assert read_status(tmp_path / "logs", "collector")["service"]["state"] == "stopped"
    finally:
        restore()
        service.request_stop("test")
        thread.join(5)


def test_non_windows_does_not_touch_console(tmp_path, signals_restored):
    calls = []
    handler, restore = install_signal_handlers(make_service(tmp_path), force_exit=lambda code: None,
                                               platform="linux", enable_ctrl_c=lambda: calls.append(1) or True)
    try:
        assert calls == []
        assert signal.getsignal(signal.SIGINT) is handler and signal.getsignal(signal.SIGTERM) is handler
    finally:
        restore()


@pytest.mark.parametrize("failure", [lambda: False, lambda: (_ for _ in ()).throw(OSError("yok"))])
def test_enable_failure_is_logged_and_handlers_still_installed(tmp_path, signals_restored, caplog, failure):
    handler, restore = install_signal_handlers(make_service(tmp_path), force_exit=lambda code: None,
                                               platform="win32", enable_ctrl_c=failure)
    try:
        assert signal.getsignal(signal.SIGINT) is handler
        assert any("Ctrl+C işleme açılamadı" in r.getMessage() for r in caplog.records)
    finally:
        restore()


@pytest.mark.skipif(sys.platform != "win32", reason="yalnızca Windows")
def test_real_enable_console_ctrl_c_succeeds_on_windows():
    assert cs.enable_console_ctrl_c() is True
