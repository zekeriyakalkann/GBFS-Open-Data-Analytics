from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from src.collectors.collector import KAFKA_DELIVERED, KAFKA_DISABLED, KAFKA_FAILED, KAFKA_NOT_SENT
from src.kafka.producer import KafkaUnavailableError
from src.scheduler.guards import GIB, DiskGuard, KafkaGate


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


class Usage:
    def __init__(self, values):
        self.values = list(values)

    def __call__(self, path):
        value = self.values.pop(0) if len(self.values) > 1 else self.values[0]
        if isinstance(value, Exception):
            raise value
        return SimpleNamespace(free=value)


class StubPublisher:
    def __init__(self, fail_times: int = 0) -> None:
        self.available = False
        self.fail_times = fail_times
        self.calls = 0

    def ensure_topics(self) -> None:
        self.calls += 1
        if self.calls <= self.fail_times:
            raise KafkaUnavailableError("kafka_unavailable: test")
        self.available = True


# --------------------------------------------------------------------------- DiskGuard


def test_disk_guard_blocks_below_threshold_and_resumes(tmp_path, caplog):
    clock = FakeClock()
    guard = DiskGuard(tmp_path, 20 * GIB, clock, Usage([30 * GIB, 19 * GIB, 19 * GIB, 25 * GIB]))
    with caplog.at_level(logging.INFO, logger="gbfs.scheduler"):
        assert guard.check() is True
        assert guard.check() is False
        assert guard.check() is False
        assert guard.check() is True
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and "DİSK KORUMASI" in errors[0].getMessage()
    assert "silinmez" in errors[0].getMessage()
    assert any("Disk koruması kalktı" in r.getMessage() for r in caplog.records)
    assert guard.snapshot() == {"blocked": False, "free_bytes": 25 * GIB, "min_free_bytes": 20 * GIB,
                                "blocked_checks_total": 2}


def test_disk_guard_repeats_error_every_reminder_interval(tmp_path, caplog):
    clock = FakeClock()
    guard = DiskGuard(tmp_path, 20 * GIB, clock, Usage([1 * GIB]), reminder_interval_sec=900)
    with caplog.at_level(logging.ERROR, logger="gbfs.scheduler"):
        for _ in range(10):                    # 10 × 60 sn: hatırlatma yok
            guard.check()
            clock.advance(60)
        clock.advance(300)
        guard.check()                          # 900 sn doldu: ikinci ERROR
    assert len([r for r in caplog.records if "DİSK KORUMASI" in r.getMessage()]) == 2


def test_disk_guard_exact_threshold_is_allowed(tmp_path):
    assert DiskGuard(tmp_path, 20 * GIB, FakeClock(), Usage([20 * GIB])).check() is True


def test_disk_guard_measurement_error_does_not_block(tmp_path, caplog):
    guard = DiskGuard(tmp_path, 20 * GIB, FakeClock(), Usage([OSError("ölçülemedi")]))
    with caplog.at_level(logging.ERROR, logger="gbfs.scheduler"):
        assert guard.check() is True
        assert guard.check() is True
    assert len([r for r in caplog.records if "ölçülemedi" in r.getMessage()]) == 1   # bir kez loglanır


def test_disk_guard_measures_nearest_existing_parent(tmp_path):
    seen = []

    def usage(path):
        seen.append(path)
        return SimpleNamespace(free=100 * GIB)

    DiskGuard(tmp_path / "yok" / "raw", 1, FakeClock(), usage).check()
    assert seen == [tmp_path.resolve()]


# --------------------------------------------------------------------------- KafkaGate


def test_gate_does_not_probe_available_publisher():
    gate = KafkaGate(60, FakeClock())
    publisher = StubPublisher()
    publisher.available = True
    assert gate.ensure(publisher, "w") is True
    assert publisher.calls == 0 and gate.probes == 0


def test_gate_rate_limits_probes_while_kafka_down(caplog):
    clock = FakeClock()
    recovered = []
    gate = KafkaGate(60, clock, on_recovered=recovered.append)
    publisher = StubPublisher(fail_times=2)
    with caplog.at_level(logging.INFO, logger="gbfs.scheduler"):
        assert gate.ensure(publisher, "w") is False          # deneme 1
        for _ in range(5):                                   # 59 sn boyunca deneme yok
            clock.advance(11)
            assert gate.ensure(publisher, "w") is False
        clock.advance(4)
        assert gate.ensure(publisher, "w") is False
        assert publisher.calls == 1
        clock.advance(1)                                      # 60 sn doldu
        assert gate.ensure(publisher, "w") is False          # deneme 2
        clock.advance(60)
        assert gate.ensure(publisher, "w") is True           # deneme 3: geri geldi
    assert publisher.calls == 3 and gate.probes == 3
    assert recovered == ["kafka_recovered"]
    assert gate.snapshot()["available"] is True
    messages = [r.getMessage() for r in caplog.records]
    assert sum("Kafka erişilemiyor" in m for m in messages) == 1
    assert any("yeniden erişilebilir" in m for m in messages)


def test_gate_shares_down_state_between_publishers():
    """Kafka kapalıyken altı worker ayrı ayrı denemez: dakikada en fazla bir deneme."""
    clock = FakeClock()
    gate = KafkaGate(60, clock)
    publishers = [StubPublisher(fail_times=99) for _ in range(6)]
    for p in publishers:
        gate.ensure(p, "w")
    assert sum(p.calls for p in publishers) == 1


def test_gate_reconnects_other_publishers_immediately_after_recovery():
    clock = FakeClock()
    gate = KafkaGate(60, clock)
    first, second = StubPublisher(fail_times=1), StubPublisher()
    gate.ensure(first, "a")
    assert gate.ensure(second, "b") is False                 # Kafka kapalı biliniyor
    clock.advance(60)
    assert gate.ensure(first, "a") is True
    assert gate.ensure(second, "b") is True                  # bekleme yok
    assert second.calls == 1


def test_gate_does_not_block_while_another_probe_runs():
    gate = KafkaGate(60, FakeClock())
    entered, release = threading.Event(), threading.Event()

    class SlowPublisher(StubPublisher):
        def ensure_topics(self):
            entered.set()
            release.wait(5)
            super().ensure_topics()

    slow = SlowPublisher()
    thread = threading.Thread(target=gate.ensure, args=(slow, "yavaş"))
    thread.start()
    assert entered.wait(5)
    other = StubPublisher()
    assert gate.ensure(other, "diğer") is False               # beklemeden döner
    assert other.calls == 0
    release.set()
    thread.join(5)
    assert slow.available


def test_gate_none_publisher_is_unavailable():
    assert KafkaGate(60, FakeClock()).ensure(None, "w") is False


def test_report_delivery_transitions_and_callbacks(caplog):
    failed, recovered = [], []
    gate = KafkaGate(60, FakeClock(), on_recovered=recovered.append, on_delivery_failed=failed.append)
    with caplog.at_level(logging.INFO, logger="gbfs.scheduler"):
        gate.report_delivery("w", KAFKA_DELIVERED, None)
        gate.report_delivery("w", KAFKA_FAILED, "delivery_error: test")
        gate.report_delivery("w", KAFKA_FAILED, "delivery_error: test")
        gate.report_delivery("w", KAFKA_NOT_SENT, None)          # yok sayılır
        gate.report_delivery("w", KAFKA_DISABLED, None)          # yok sayılır
        gate.report_delivery("w", KAFKA_DELIVERED, None)
    assert failed == ["delivery_failed", "delivery_failed"]       # her başarısızlık replay ister
    assert recovered == ["delivery_recovered"]
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1                                       # tekrarlayan hata bir kez ERROR
    assert gate.snapshot()["delivery_ok"] is True
