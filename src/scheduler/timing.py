"""Zamanlayıcının saf zaman hesapları (Gün 8 tasarımı, bölüm 3 ve 5).

Bu modül saat okumaz ve uyumaz; bütün zamanlar parametre olarak gelir. Gerçek saat yalnızca
SystemClock üzerinden okunur, testlerde sahte bir saat verilir.

Kurallar:
  - Planlama time.monotonic() ile yapılır; duvar saati (UTC) değişiklikleri planı etkilemez.
  - Sabit oranlı slotlar: slot_k = başlangıç + k × aralık. Aralık, önceki işin bitişine göre değil
    planlanan başlangıcına göre hesaplanır.
  - İş uzar da sıradaki slotun zamanı geçerse o slot atlanır; gecikmiş iş arkasından hemen
    tekrar çalıştırılmaz (kaçırılan slotlar telafi edilmez).
  - Station Information: ilk çalışma, son başarılı çekimden 24 saat sonra; hiç başarılı çekim yoksa
    veya 24 saat dolmuşsa hemen. Başarısız çekim si_failure_retry_sec sonra yeniden denenir.
  - Duvar saati ile monotonic saat arasındaki fark tolerans dışına çıkarsa saat sıçraması sayılır
    (NTP düzeltmesi, elle saat değişikliği veya bilgisayarın uykudan uyanması).
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

DEFAULT_CLOCK_JUMP_TOLERANCE_SEC = 5.0

# initial_si_delay nedenleri
SI_NO_PREVIOUS_SUCCESS = "no_previous_success"
SI_DUE = "due"
SI_SCHEDULED = "scheduled"
SI_FUTURE_TIMESTAMP = "future_timestamp"


def _require_aware(value: datetime, name: str) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} saat dilimi bilgisi içermeli (UTC)")


def _require_positive(value: float, name: str) -> None:
    if not value > 0:
        raise ValueError(f"{name} pozitif olmalı (değer: {value!r})")


# --------------------------------------------------------------------------- saat


@dataclass(frozen=True)
class ClockSample:
    """Aynı anda okunmuş monotonic ve UTC saat değerleri."""

    monotonic: float
    utc: datetime


class SystemClock:
    """Gerçek saat. Testlerde aynı arayüzü sağlayan sahte bir saat kullanılır."""

    def __init__(self, monotonic: Callable[[], float] = time.monotonic,
                 utc_now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> None:
        self._monotonic = monotonic
        self._utc_now = utc_now

    def monotonic(self) -> float:
        return self._monotonic()

    def utc_now(self) -> datetime:
        return self._utc_now()

    def sample(self) -> ClockSample:
        return ClockSample(self._monotonic(), self._utc_now())


# --------------------------------------------------------------------------- sabit oranlı slotlar


@dataclass(frozen=True)
class SlotDecision:
    """Bir işin bitişinden sonra sıradaki slot."""

    next_slot: float     # monotonic zaman
    skipped: int         # atlanan slot sayısı (0 = gecikme yok)


def next_slot(previous_slot: float, interval_sec: float, now: float) -> SlotDecision:
    """Sabit oranlı sıradaki slot. previous_slot, az önce çalışan işin planlanan başlangıcıdır.

    Aday slot previous_slot + interval_sec'tir. İş, aday slottan sonra bittiyse (now > aday) aday ve
    sonraki geçmiş slotlar atlanır; sonuç, now'dan sonraki ilk slottur. now tam slot anına eşitse
    gecikme yoktur, iş o slotta çalışır.
    """
    _require_positive(interval_sec, "interval_sec")
    candidate = previous_slot + interval_sec
    if now <= candidate:
        return SlotDecision(candidate, 0)
    skipped = math.floor((now - candidate) / interval_sec) + 1
    return SlotDecision(candidate + skipped * interval_sec, skipped)


def seconds_until(slot: float, now: float) -> float:
    """Slota kalan süre; slot geçmişse 0."""
    return max(0.0, slot - now)


# --------------------------------------------------------------------------- kesinti tahmini


@dataclass(frozen=True)
class Gap:
    """Son çekim ile şimdi arasındaki boşluk (yalnızca loglama için)."""

    elapsed_sec: float
    missed_slots: int


def estimate_gap(last_collected_at: datetime, now_utc: datetime, interval_sec: float) -> Gap:
    """Son çekimden sonra zamanı geçmiş ama çalışmamış slot sayısı: last + k × aralık < now (k ≥ 1).

    Saat geri alınmışsa (son çekim gelecekte görünüyorsa) boşluk 0 kabul edilir.
    """
    _require_aware(last_collected_at, "last_collected_at")
    _require_aware(now_utc, "now_utc")
    _require_positive(interval_sec, "interval_sec")
    elapsed = (now_utc - last_collected_at).total_seconds()
    if elapsed <= 0:
        return Gap(0.0, 0)
    return Gap(elapsed, math.ceil(elapsed / interval_sec) - 1)


# --------------------------------------------------------------------------- Station Information


@dataclass(frozen=True)
class InitialRun:
    """Açılışta Station Information işinin ne kadar sonra çalışacağı."""

    delay_sec: float
    reason: str                       # SI_* sabitlerinden biri
    last_success_at: datetime | None  # data/raw'dan okunan son başarılı çekim (değiştirilmeden)


def initial_si_delay(last_success_at: datetime | None, now_utc: datetime, interval_sec: float) -> InitialRun:
    """Son başarılı SI çekimine göre ilk çalışmaya kalan süre.

    - Hiç başarılı çekim yok: hemen.
    - Son başarılı çekim interval_sec veya daha eski: hemen.
    - Daha yeni: kalan süre kadar sonra.
    - Gelecekte görünüyor (saat geri alınmış): son çekim "şimdi" kabul edilir, tam aralık beklenir.
    """
    _require_aware(now_utc, "now_utc")
    _require_positive(interval_sec, "interval_sec")
    if last_success_at is None:
        return InitialRun(0.0, SI_NO_PREVIOUS_SUCCESS, None)
    _require_aware(last_success_at, "last_success_at")
    elapsed = (now_utc - last_success_at).total_seconds()
    if elapsed < 0:
        return InitialRun(float(interval_sec), SI_FUTURE_TIMESTAMP, last_success_at)
    if elapsed >= interval_sec:
        return InitialRun(0.0, SI_DUE, last_success_at)
    return InitialRun(interval_sec - elapsed, SI_SCHEDULED, last_success_at)


def si_next_slot(slot_started: float, finished: float, ok: bool, interval_sec: float,
                 failure_retry_sec: float) -> float:
    """Bir SI çalışmasından sonraki slot (monotonic).

    Başarılı: planlanan başlangıçtan interval_sec sonra (sabit oran; iş o ana kadar bitmediyse bitişte).
    Başarısız: bitişten failure_retry_sec sonra.
    """
    _require_positive(interval_sec, "interval_sec")
    _require_positive(failure_retry_sec, "failure_retry_sec")
    if ok:
        return max(slot_started + interval_sec, finished)
    return finished + failure_retry_sec


# --------------------------------------------------------------------------- saat sıçraması


def clock_drift(previous: ClockSample, current: ClockSample) -> float:
    """İki örnek arasında duvar saatinin monotonic saatten ne kadar fazla ilerlediği (sn).

    Pozitif: duvar saati ileri sıçradı (veya monotonic saat uykuda durdu). Negatif: geri alındı.
    """
    _require_aware(previous.utc, "previous.utc")
    _require_aware(current.utc, "current.utc")
    wall_elapsed = (current.utc - previous.utc).total_seconds()
    monotonic_elapsed = current.monotonic - previous.monotonic
    return wall_elapsed - monotonic_elapsed


def detect_clock_jump(previous: ClockSample, current: ClockSample,
                      tolerance_sec: float = DEFAULT_CLOCK_JUMP_TOLERANCE_SEC) -> float | None:
    """Fark tolerans dışındaysa farkı (sn), değilse None döndürür. Sınır değer sıçrama sayılmaz."""
    _require_positive(tolerance_sec, "tolerance_sec")
    drift = clock_drift(previous, current)
    return drift if abs(drift) > tolerance_sec else None
