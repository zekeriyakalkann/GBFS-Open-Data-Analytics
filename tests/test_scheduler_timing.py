from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from src.scheduler.timing import (
    SI_DUE,
    SI_FUTURE_TIMESTAMP,
    SI_NO_PREVIOUS_SUCCESS,
    SI_SCHEDULED,
    ClockSample,
    Gap,
    SlotDecision,
    SystemClock,
    clock_drift,
    detect_clock_jump,
    estimate_gap,
    initial_si_delay,
    next_slot,
    seconds_until,
    si_next_slot,
)

NOW = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
DAY = 86400


# --------------------------------------------------------------------------- sabit oranlı slotlar


@pytest.mark.parametrize(
    ("previous", "now", "expected"),
    [
        (100.0, 101.2, SlotDecision(160.0, 0)),   # normal: iş 1,2 sn sürdü
        (100.0, 100.0, SlotDecision(160.0, 0)),   # iş anında bitti
        (100.0, 160.0, SlotDecision(160.0, 0)),   # tam slot anında bitti: gecikme değil
    ],
)
def test_next_slot_normal(previous, now, expected):
    assert next_slot(previous, 60, now) == expected


def test_next_slot_is_fixed_rate_not_fixed_delay():
    """Aralık bitişe değil planlanan başlangıca göre: 10 iş, her biri 1 sn sürse de kayma olmaz."""
    slot = 0.0
    for _ in range(10):
        slot = next_slot(slot, 60, now=slot + 1.0).next_slot
    assert slot == 600.0


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        (160.001, SlotDecision(220.0, 1)),   # 60 sn'lik iş 60,001 sn sürdü: 160 slotu atlanır
        (175.0, SlotDecision(220.0, 1)),     # timeout + retry: 75 sn
        (220.0, SlotDecision(280.0, 2)),     # 120 sn: 160 ve 220 atlanır (220 tam geçti)
        (100.0 + 7260.0, SlotDecision(7420.0, 121)),   # 2 sa 1 dk durdurulmuş süreç (uyku)
    ],
)
def test_next_slot_skips_missed_slots(now, expected):
    decision = next_slot(100.0, 60, now)
    assert decision == expected
    assert decision.next_slot > now


def test_next_slot_never_returns_past_slot():
    for now in [100.0 + x * 7.3 for x in range(200)]:
        decision = next_slot(100.0, 60, now)
        assert decision.next_slot >= now
        assert decision.next_slot - now <= 60


def test_next_slot_rejects_non_positive_interval():
    with pytest.raises(ValueError, match="interval_sec"):
        next_slot(0.0, 0, 1.0)


def test_seconds_until():
    assert seconds_until(160.0, 100.0) == 60.0
    assert seconds_until(160.0, 200.0) == 0.0


# --------------------------------------------------------------------------- kesinti tahmini


@pytest.mark.parametrize(
    ("elapsed", "missed"),
    [(0, 0), (30, 0), (60, 0), (61, 1), (125, 2), (2 * 3600 + 180, 122)],
)
def test_estimate_gap(elapsed, missed):
    gap = estimate_gap(NOW - timedelta(seconds=elapsed), NOW, 60)
    assert gap.missed_slots == missed
    assert gap.elapsed_sec == pytest.approx(float(elapsed))


def test_estimate_gap_future_last_collection_is_zero():
    assert estimate_gap(NOW + timedelta(minutes=5), NOW, 60) == Gap(0.0, 0)


def test_estimate_gap_rejects_naive_datetime():
    with pytest.raises(ValueError, match="UTC"):
        estimate_gap(datetime(2026, 11, 28, 11, 0), NOW, 60)


# --------------------------------------------------------------------------- Station Information


def test_initial_si_without_previous_success_runs_now():
    run = initial_si_delay(None, NOW, DAY)
    assert (run.delay_sec, run.reason, run.last_success_at) == (0.0, SI_NO_PREVIOUS_SUCCESS, None)


@pytest.mark.parametrize("age", [DAY, DAY + 1, 3 * DAY])
def test_initial_si_older_than_interval_runs_now(age):
    last = NOW - timedelta(seconds=age)
    run = initial_si_delay(last, NOW, DAY)
    assert (run.delay_sec, run.reason, run.last_success_at) == (0.0, SI_DUE, last)


@pytest.mark.parametrize(("age", "delay"), [(0, DAY), (1, DAY - 1), (23 * 3600, 3600), (DAY - 0.5, 0.5)])
def test_initial_si_newer_than_interval_waits_remaining(age, delay):
    run = initial_si_delay(NOW - timedelta(seconds=age), NOW, DAY)
    assert run.reason == SI_SCHEDULED
    assert run.delay_sec == pytest.approx(delay)


def test_initial_si_future_timestamp_treated_as_now():
    last = NOW + timedelta(hours=2)   # saat geri alınmış
    run = initial_si_delay(last, NOW, DAY)
    assert (run.delay_sec, run.reason, run.last_success_at) == (DAY, SI_FUTURE_TIMESTAMP, last)


def test_initial_si_accepts_non_utc_aware_datetimes():
    istanbul = timezone(timedelta(hours=3))
    run = initial_si_delay(datetime(2026, 11, 28, 14, 0, tzinfo=istanbul), NOW, DAY)   # = 11:00Z
    assert run.reason == SI_SCHEDULED
    assert run.delay_sec == pytest.approx(DAY - 3600)


def test_initial_si_rejects_naive_datetime():
    with pytest.raises(ValueError, match="UTC"):
        initial_si_delay(datetime(2026, 11, 28, 11, 0), NOW, DAY)


def test_si_next_slot_after_success_is_fixed_rate():
    assert si_next_slot(slot_started=1000.0, finished=1002.5, ok=True, interval_sec=DAY,
                        failure_retry_sec=900) == 1000.0 + DAY


def test_si_next_slot_after_failure_uses_retry_from_finish():
    assert si_next_slot(slot_started=1000.0, finished=1063.0, ok=False, interval_sec=DAY,
                        failure_retry_sec=900) == 1963.0


def test_si_next_slot_rejects_non_positive_retry():
    with pytest.raises(ValueError, match="failure_retry_sec"):
        si_next_slot(0.0, 1.0, False, DAY, 0)


# --------------------------------------------------------------------------- saat sıçraması


def sample(mono: float, seconds: float) -> ClockSample:
    return ClockSample(mono, NOW + timedelta(seconds=seconds))


def test_clock_drift_zero_when_clocks_agree():
    assert clock_drift(sample(10.0, 0), sample(70.0, 60)) == pytest.approx(0.0)


@pytest.mark.parametrize(
    ("wall_elapsed", "expected"),
    [
        (60.0, None),           # uyumlu
        (65.0, None),           # sınırda: sıçrama sayılmaz
        (65.5, 5.5),            # ileri sıçrama (NTP veya monotonic'in saymadığı uyku)
        (60.0 - 3600, -3600),   # saat 1 saat geri alındı
        (7260.0, 7200.0),       # 2 saat uyku, monotonic durmuş
    ],
)
def test_detect_clock_jump(wall_elapsed, expected):
    jump = detect_clock_jump(sample(10.0, 0), sample(70.0, wall_elapsed), tolerance_sec=5.0)
    assert jump == (None if expected is None else pytest.approx(expected))


def test_system_clock_uses_injected_sources():
    clock = SystemClock(monotonic=lambda: 42.0, utc_now=lambda: NOW)
    assert clock.monotonic() == 42.0
    assert clock.utc_now() == NOW
    assert clock.sample() == ClockSample(42.0, NOW)


def test_system_clock_default_is_aware_utc():
    now = SystemClock().utc_now()
    assert now.tzinfo is not None and now.utcoffset() == timedelta(0)
