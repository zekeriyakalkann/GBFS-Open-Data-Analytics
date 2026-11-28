"""Sürekli toplama servisi içinde otomatik replay (Gün 8 tasarımı, bölüm 6).

Mevcut replay mekanizması (src/kafka/replay.py: find_candidates, Replayer) değiştirilmeden kullanılır.
Replay CLI'si (python -m src.kafka.replay) aynen kalır ve logs/replay.log'a yazar; bu modül ona dokunmaz.

Ne zaman çalışır
  - Servis açılışında bir kez (tam tarama).
  - Sonra replay_interval_sec'lik sabit oranlı kontrollerde, YALNIZCA replay gerekiyorsa: bir teslimat
    başarısız olduysa, önceki replay'de teslim edilemeyen kayıt kaldıysa, henüz yeterince eski olmayan
    sahipsiz pending kayıt görüldüyse veya açılış taraması ertelendiyse. Her şey yolundayken metadata
    dosyaları taranmaz.
  - Kafka yeniden erişilebilir olunca hemen (iki çalışma arasında en az kafka_reconnect_sec; aralık
    dolmamışsa dolduğu anda).
  - Kafka kullanılamıyorsa çalışmaz (ertelenir); böylece kayıtlar boşuna "failed" deneme sayısı biriktirmez.
    İki ayrı erteleme nedeni vardır:
      kafka_unavailable     replay publisher'ı bağlanamıyor (ensure_topics başarısız).
      last_delivery_failed  publisher bağlı görünüyor ama son Kafka teslimatı başarısız (gate.delivery_ok False):
                            çalışma sırasında kopan bağlantıyı librdkafka kendisi yeniden kurar, publisher.available
                            True kalır; gerçek durum yalnızca teslimat sonucundan anlaşılır.
    Erteleme, Kafka'nın yeniden kullanılabilir olduğunun kanıtı gelene kadar sürer: bir collector teslimatının
    başarılı olması (delivery_ok True) veya bağlanamayan bir publisher'ın yeniden bağlanması. İkisi de replay'i
    uyandırır. Replay'in kendi gönderim sonucu da kapıya bildirilir.

Collector ile çakışma
  Collector worker'ları ürettikleri her collection_id'yi, iş bitene kadar InFlightRegistry'ye kaydeder.
  Collector yalnızca kendi işindeki kaydın metadata'sını yazar; replay kayıt defterindeki kayıtları atlar.
  Kayıt defteri kontrolünden sonra metadata diskten yeniden okunur: tarama ile kontrol arasında biten bir
  işin son durumu (delivered/failed) görülür. Böylece ikisi aynı metadata kaydına aynı anda yazmaz.
  Pending kayıtlar için replay_min_age_sec kuralı (find_candidates ile aynı referans: last_attempt_at,
  yoksa collected_at) ayrıca uygulanır.

Kontrolsüz tekrar yok
  - Bir kayıt bu süreç boyunca en fazla MAX_AUTO_ATTEMPTS kez otomatik gönderilir; sonra atlanır ve
    bir kez WARNING loglanır (elle: python -m src.kafka.replay).
  - Bütünlük hatası (SHA-256/bayt uyuşmazlığı, eksik dosya) olan kayıt bu süreçte tekrar denenmez.
  - Aynı anda iki replay çalışmaz (tek iş parçacığı + engellemeyen kilit).
"""

from __future__ import annotations

import logging
import threading
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

from src.collectors.collector import KAFKA_DELIVERED, KAFKA_FAILED
from src.collectors.raw_storage import RawStorage, format_utc, parse_utc
from src.kafka.delivery import PENDING, REPLAYABLE
from src.kafka.replay import DEFAULT_BATCH_SIZE, Candidate, Replayer, ReplaySummary, find_candidates
from src.scheduler.timing import SystemClock, next_slot

log = logging.getLogger("gbfs.scheduler.replay")

MAX_AUTO_ATTEMPTS = 5
DEFERRED_KAFKA_UNAVAILABLE = "kafka_unavailable"
DEFERRED_LAST_DELIVERY_FAILED = "last_delivery_failed"


class InFlightRegistry:
    """Collector worker'larının işlemekte olduğu collection_id'ler (iş parçacığı güvenli)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._ids: set[str] = set()

    def add(self, collection_id: str) -> None:
        with self._lock:
            self._ids.add(collection_id)

    def discard_many(self, collection_ids: Iterable[str]) -> None:
        with self._lock:
            self._ids.difference_update(collection_ids)

    def __contains__(self, collection_id: object) -> bool:
        with self._lock:
            return collection_id in self._ids

    def __len__(self) -> int:
        with self._lock:
            return len(self._ids)


@dataclass
class ReplayRun:
    reason: str
    started_at: datetime
    finished_at: datetime | None = None
    deferred: bool = False                      # Kafka kullanılamadığı için çalışmadı
    deferred_reason: str | None = None          # DEFERRED_* sabitlerinden biri
    scanned: int = 0
    candidates: int = 0
    delivered: int = 0
    failed: int = 0
    integrity_errors: int = 0
    skipped: Counter = field(default_factory=Counter)   # in_flight, recent, changed, capped, integrity_known, unreadable

    def to_dict(self) -> dict[str, Any]:
        return {"reason": self.reason, "started_at": format_utc(self.started_at),
                "finished_at": format_utc(self.finished_at) if self.finished_at else None,
                "deferred": self.deferred, "deferred_reason": self.deferred_reason,
                "scanned": self.scanned, "candidates": self.candidates,
                "delivered": self.delivered, "failed": self.failed, "integrity_errors": self.integrity_errors,
                "skipped": dict(sorted(self.skipped.items()))}


def is_recent_pending(document: dict[str, Any], now: datetime, min_age_sec: float) -> bool:
    """find_candidates ile aynı kural: pending kayıt, son denemeden (yoksa çekimden) min_age_sec geçmediyse yenidir."""
    delivery = document.get("kafka_delivery") or {}
    if delivery.get("status") != PENDING:
        return False
    reference = delivery.get("last_attempt_at") or document["collection_metadata"]["collected_at"]
    return (now - parse_utc(reference)).total_seconds() < min_age_sec


class ReplayCoordinator:
    def __init__(self, storage: RawStorage, publisher: Any, gate: Any, inflight: InFlightRegistry, *,
                 min_age_sec: float, interval_sec: float, min_spacing_sec: float,
                 stop_event: threading.Event, clock: SystemClock | None = None,
                 batch_size: int = DEFAULT_BATCH_SIZE, max_auto_attempts: int = MAX_AUTO_ATTEMPTS,
                 on_run: Callable[[ReplayRun], None] | None = None) -> None:
        self.storage = storage
        self.publisher = publisher
        self.gate = gate
        self.inflight = inflight
        self.min_age_sec = min_age_sec
        self.interval_sec = interval_sec
        self.min_spacing_sec = min_spacing_sec
        self.stop_event = stop_event
        self.clock = clock or SystemClock()
        self.batch_size = batch_size
        self.max_auto_attempts = max_auto_attempts
        self.on_run = on_run or (lambda run: None)
        self._run_lock = threading.Lock()
        self._flag_lock = threading.Lock()
        self._needed = True                        # açılış taraması
        self._reasons: Counter = Counter({"startup": 1})
        self._wake = threading.Event()
        self._wake_pending = False                 # uyandırıldı ama iki çalışma arası süre henüz dolmadı
        self._attempts: Counter = Counter()        # collection_id -> bu süreçteki otomatik gönderim sayısı
        self._capped_logged: set[str] = set()
        self._integrity_failed: set[str] = set()
        self._last_run_mono: float | None = None
        self.runs: list[ReplayRun] = []
        self.last_run: ReplayRun | None = None

    # ------------------------------------------------------------------ dışarıdan istekler

    def request(self, reason: str) -> None:
        """Bir sonraki kontrolde replay gereksin (iş parçacığı güvenli; tarama yapmaz)."""
        with self._flag_lock:
            self._needed = True
            self._reasons[reason] += 1

    def wake(self, reason: str) -> None:
        """Replay gereksin ve kontrol hemen yapılsın (Kafka yeniden erişilebilir olduğunda)."""
        self.request(reason)
        self._wake.set()

    @property
    def needed(self) -> bool:
        with self._flag_lock:
            return self._needed

    # ------------------------------------------------------------------ iş parçacığı

    def run_forever(self) -> None:
        """Açılış taraması, sonra sabit oranlı kontroller. stop_event ile durur."""
        try:
            self._safe_run("startup")
            slot = self.clock.monotonic() + self.interval_sec
            while not self.stop_event.is_set():
                deadline = slot
                if self._wake_pending:
                    deadline = min(deadline, self._spacing_deadline())
                remaining = deadline - self.clock.monotonic()
                if remaining > 0:
                    woke = self._wake.wait(remaining)
                    self._wake.clear()
                    if self.stop_event.is_set():
                        break
                    if woke:
                        self._wake_pending = True
                    continue
                if self._wake_pending and self._spacing_ok():
                    self._wake_pending = False
                    if self.needed:
                        self._safe_run(self._take_reason())
                if self.clock.monotonic() >= slot:
                    slot = next_slot(slot, self.interval_sec, self.clock.monotonic()).next_slot
                    if self.needed:
                        self._safe_run(self._take_reason())
        except Exception:
            log.exception("Otomatik replay iş parçacığı beklenmedik biçimde durdu; toplama devam ediyor")

    def _safe_run(self, reason: str) -> None:
        """Tek bir çalışmanın beklenmeyen hatası iş parçacığını durdurmaz; replay sonraki kontrolde yeniden denenir."""
        try:
            self.run_once(reason)
        except Exception:
            self.request("error")
            log.exception("Otomatik replay çalışması başarısız (%s); sonraki kontrolde yeniden denenecek", reason)

    def stop(self) -> None:
        self._wake.set()

    def _spacing_ok(self) -> bool:
        return self._last_run_mono is None or self.clock.monotonic() - self._last_run_mono >= self.min_spacing_sec

    def _spacing_deadline(self) -> float:
        if self._last_run_mono is None:
            return self.clock.monotonic()
        return self._last_run_mono + self.min_spacing_sec

    def _take_reason(self) -> str:
        with self._flag_lock:
            reasons = "+".join(sorted(self._reasons)) or "periodic"
        return reasons

    # ------------------------------------------------------------------ tek çalışma

    def run_once(self, reason: str) -> ReplayRun | None:
        if not self._run_lock.acquire(blocking=False):
            log.warning("Replay zaten çalışıyor; yeni çalışma başlatılmadı (%s)", reason)
            return None
        try:
            return self._run(reason)
        finally:
            self._run_lock.release()

    def _run(self, reason: str) -> ReplayRun:
        with self._flag_lock:
            self._needed = False                   # tarama sırasında gelen istekler bayrağı yeniden kurar
            self._reasons.clear()
        run = ReplayRun(reason, self.clock.utc_now())
        if self.gate.delivery_ok is False:
            return self._defer(run, DEFERRED_LAST_DELIVERY_FAILED,
                               "son Kafka teslimatı başarısız; Kafka'nın geri geldiği bir teslimatla anlaşılınca çalışacak")
        if not self.gate.ensure(self.publisher, "replay"):
            return self._defer(run, DEFERRED_KAFKA_UNAVAILABLE, "Kafka'ya bağlanılamıyor")
        self._last_run_mono = self.clock.monotonic()   # yalnızca gerçekten çalışan replay aralığı başlatır

        now = self.clock.utc_now()
        scan = find_candidates(self.storage, now, min_age_sec=0)   # yaş kuralı aşağıda, in-flight'tan sonra
        run.scanned = scan.scanned
        run.skipped["unreadable"] += scan.unreadable
        selected = self._select(scan.candidates, now, run)
        run.candidates = len(selected)
        work = ReplaySummary(scanned=scan.scanned, candidates=selected)
        if selected:
            for candidate in selected:
                self._attempts[candidate.collection_id] += 1
            Replayer(self.storage, self.publisher, batch_size=self.batch_size, clock=self.clock.utc_now).run(work)
        run.delivered = len(work.delivered)
        run.failed = len(work.failed)
        run.integrity_errors = len(work.integrity_errors)
        if run.delivered:                          # replay de bir teslimat yoludur: sonucu kapıya bildirilir
            self.gate.report_delivery("replay", KAFKA_DELIVERED, None)
        elif run.failed:
            self.gate.report_delivery("replay", KAFKA_FAILED, f"replay: {run.failed} kayıt teslim edilemedi")
        for cid in work.delivered:
            self._attempts.pop(cid, None)
        self._integrity_failed.update(work.integrity_errors)
        for cid in work.integrity_errors:
            log.error("[%s] Bütünlük hatası: bu süreçte otomatik replay tekrar denemeyecek "
                      "(ham dosyayı kontrol edin; elle: python -m src.kafka.replay)", cid)
        if run.failed or run.skipped["recent"]:
            self.request("followup")
        run.finished_at = self.clock.utc_now()
        self._finish(run)
        return run

    def _defer(self, run: ReplayRun, reason: str, detail: str) -> ReplayRun:
        """Çalışmadan döner: metadata okunmaz/yazılmaz, deneme sayıları değişmez; replay gerekli kalır."""
        run.deferred = True
        run.deferred_reason = reason
        self.request("deferred")
        run.finished_at = self.clock.utc_now()
        log.warning("Otomatik replay ertelendi (%s, %s): %s", run.reason, reason, detail)
        self._finish(run)
        return run

    def _select(self, candidates: list[Candidate], now: datetime, run: ReplayRun) -> list[Candidate]:
        selected = []
        for candidate in candidates:
            cid = candidate.collection_id
            if cid in self.inflight:
                run.skipped["in_flight"] += 1
                continue
            if cid in self._integrity_failed:
                run.skipped["integrity_known"] += 1
                continue
            if self._attempts[cid] >= self.max_auto_attempts:
                run.skipped["capped"] += 1
                if cid not in self._capped_logged:
                    log.warning("[%s] Otomatik replay sınırına ulaşıldı (%d deneme); atlanıyor. "
                                "Elle: python -m src.kafka.replay", cid, self.max_auto_attempts)
                    self._capped_logged.add(cid)
                continue
            try:                                   # in-flight kontrolünden SONRA diskteki son durum
                document = self.storage.read_metadata(candidate.metadata_path)
            except (OSError, ValueError) as exc:
                run.skipped["unreadable"] += 1
                log.error("Metadata yeniden okunamadı, atlandı: %s (%s)", candidate.metadata_path, exc)
                continue
            delivery = document.get("kafka_delivery")
            if not isinstance(delivery, dict) or delivery.get("status") not in REPLAYABLE:
                run.skipped["changed"] += 1
                continue
            if is_recent_pending(document, now, self.min_age_sec):
                run.skipped["recent"] += 1
                continue
            selected.append(Candidate(candidate.metadata_path, document))
        return selected

    def _finish(self, run: ReplayRun) -> None:
        self.runs.append(run)
        del self.runs[:-20]                        # yalnızca son çalışmalar bellekte
        self.last_run = run
        skipped = " ".join(f"{k}={v}" for k, v in sorted(run.skipped.items()) if v) or "-"
        line = (f"replay reason={run.reason} deferred={str(run.deferred).lower()} "
                f"deferred_reason={run.deferred_reason or '-'} scanned={run.scanned} "
                f"candidates={run.candidates} delivered={run.delivered} failed={run.failed} "
                f"integrity_errors={run.integrity_errors} skipped=[{skipped}]")
        if run.failed or run.integrity_errors:
            log.error(line)
        else:
            log.info(line)
        try:
            self.on_run(run)
        except Exception:
            log.exception("Replay durum güncellemesi başarısız")
