"""Sürekli GBFS toplama servisi (Gün 8 tasarımı; Adım 8.3).

Proje kök dizininden (PowerShell):
    .\\.venv\\Scripts\\Activate.ps1
    python -m src.scheduler.collector_service                    # Ctrl+C ile durur
    python -m src.scheduler.collector_service --run-for-sec 600  # 10 dakika sonra kendiliğinden durur
    python -m src.scheduler.collector_service --no-kafka         # yalnızca disk; kayıtlar pending kalır

Tek seferlik collector (python -m src.collectors.collector) ve replay CLI'si değişmeden kalır. Servis
çalışırken bu iki komutu aynı anda kullanmayın: süreçler arası koordinasyon yalnızca replay_min_age_sec ile
sağlanır (bkz. auto_replay.py).

Yapı
  - Her (kaynak, besleme) çifti için bir worker iş parçacığı: 3 × station_status + 3 × station_information.
    Her worker'ın kendi GBFSClient'ı (requests.Session), kendi RawFeedPublisher'ı ve kendi Collector'ı vardır.
    Worker işlerini sırayla yapar; aynı (kaynak, besleme) için iki toplama aynı anda çalışamaz.
  - station_status: time.monotonic ile sabit oranlı 60 sn slotlar; iş uzarsa geçmiş slotlar atlanır, telafi yok.
  - station_information: ilk çalışma data/raw'daki son başarılı çekimden 24 sa sonra (yoksa hemen); başarısız
    çekim si_failure_retry_sec sonra yeniden denenir.
  - Her işten önce disk koruması (min_free_disk_gb) ve Kafka kapısı (kafka_reconnect_sec) kontrol edilir.
  - Otomatik replay ayrı bir iş parçacığıdır (auto_replay.py).
  - Tek servis örneği: logs/collector_service.lock (işletim sistemi kilidi).
  - Loglar: logs/collector_service-YYYYMMDD.log (UTC, 14 gün). Durum: logs/status/collector.json.

Çıkış kodları: 0 = düzgün durdu, 2 = yapılandırma hatası, 3 = başka bir servis örneği çalışıyor.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import signal
import sys
import threading
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.collectors.collector import (
    KAFKA_DELIVERED,
    KAFKA_FAILED,
    Collector,
    FetchOutcome,
    new_collection_id,
)
from src.collectors.config_loader import (
    PROJECT_ROOT,
    ConfigError,
    KafkaConnection,
    SchedulerSettings,
    Settings,
    Source,
    SourcesConfig,
    load_kafka_connection,
    load_scheduler_settings,
    load_settings,
    load_sources,
)
from src.collectors.gbfs_client import GBFSClient
from src.collectors.raw_storage import RawStorage, format_utc
from src.kafka.producer import RawFeedPublisher
from src.scheduler.auto_replay import InFlightRegistry, ReplayCoordinator, ReplayRun
from src.scheduler.guards import DiskGuard, KafkaGate
from src.scheduler.locking import AlreadyLockedError, LockError, SingleInstanceLock
from src.scheduler.logging_setup import configure_daily_logging
from src.scheduler.state import COMPONENT_COLLECTOR, JobStatus, find_last_collection, write_status
from src.scheduler.timing import (
    SI_FUTURE_TIMESTAMP,
    SystemClock,
    detect_clock_jump,
    estimate_gap,
    initial_si_delay,
    next_slot,
    si_next_slot,
)

log = logging.getLogger("gbfs.scheduler")
job_log = logging.getLogger("gbfs.scheduler.job")

STATION_STATUS = "station_status"
STATION_INFORMATION = "station_information"
SERVICE_FEEDS = (STATION_STATUS, STATION_INFORMATION)
FEED_SHORT = {STATION_STATUS: "ss", STATION_INFORMATION: "si"}

LOG_PREFIX = "collector_service"
LOCK_FILE_NAME = "collector_service.lock"
HOUSEKEEPING_SEC = 1.0
HEARTBEAT_SEC = 60.0
FAILURE_WARNING_AT = 3
FAILURE_ERROR_AT = 10
EXIT_OK, EXIT_CONFIG, EXIT_ALREADY_RUNNING = 0, 2, 3

DAILY_KEYS = ("slots", "runs", "ok", "failed", "disk_skipped", "skipped_slots", "kafka_delivered", "kafka_failed")


# --------------------------------------------------------------------------- yardımcılar


def kv_line(fields: Mapping[str, Any]) -> str:
    """key=value satırı; boşluk veya tırnak içeren değerler JSON metni olarak yazılır."""
    parts = []
    for key, value in fields.items():
        if value is None:
            text = "-"
        elif isinstance(value, bool):
            text = "true" if value else "false"
        elif isinstance(value, datetime):
            text = format_utc(value)
        else:
            text = str(value)
        if not text or any(ch.isspace() or ch in '"=' for ch in text):
            text = json.dumps(text, ensure_ascii=False)
        parts.append(f"{key}={text}")
    return " ".join(parts)


def fmt_duration(seconds: float) -> str:
    seconds = int(round(seconds))
    days, rest = divmod(seconds, 86400)
    hours, rest = divmod(rest, 3600)
    minutes, secs = divmod(rest, 60)
    text = f"{hours} sa {minutes:02d} dk {secs:02d} sn"
    return f"{days} gün {text}" if days else text


@dataclass(frozen=True)
class JobSpec:
    source: Source
    feed_name: str

    @property
    def name(self) -> str:
        return f"{FEED_SHORT[self.feed_name]}/{self.source.system_id}"

    @property
    def client_suffix(self) -> str:          # Kafka client.id'de '/' kullanılmaz
        return f"{FEED_SHORT[self.feed_name]}-{self.source.system_id}"


@dataclass(frozen=True)
class ServiceConfig:
    ss_interval_sec: float
    si_interval_sec: float
    si_failure_retry_sec: float
    kafka_reconnect_sec: float
    replay_interval_sec: float
    replay_min_age_sec: float
    min_free_disk_bytes: int

    @classmethod
    def from_settings(cls, settings: Settings, scheduler: SchedulerSettings) -> "ServiceConfig":
        return cls(ss_interval_sec=settings.station_status_interval_sec,
                   si_interval_sec=settings.station_information_interval_sec,
                   si_failure_retry_sec=scheduler.si_failure_retry_sec,
                   kafka_reconnect_sec=scheduler.kafka_reconnect_sec,
                   replay_interval_sec=scheduler.replay_interval_sec,
                   replay_min_age_sec=scheduler.replay_min_age_sec,
                   min_free_disk_bytes=scheduler.min_free_disk_bytes)


@dataclass
class WorkerResources:
    """Bir worker'a ait nesneler. Hiçbiri başka bir worker ile paylaşılmaz."""

    collector: Any                     # collect_one(source, feed_name) -> FetchOutcome
    publisher: Any | None              # RawFeedPublisher veya None (--no-kafka)
    close: Callable[[], None] = lambda: None


class JobIdTracker:
    """Collector'ın id_factory'si: üretilen collection_id'yi iş bitene kadar in-flight olarak kaydeder."""

    def __init__(self, inflight: InFlightRegistry, id_factory: Callable[[], str] = new_collection_id) -> None:
        self.inflight = inflight
        self._id_factory = id_factory
        self.current: list[str] = []

    def new_id(self) -> str:
        cid = self._id_factory()
        self.current.append(cid)
        self.inflight.add(cid)
        return cid

    def finish(self) -> None:
        self.inflight.discard_many(self.current)
        self.current = []


# --------------------------------------------------------------------------- durum


class ServiceStatus:
    """İş parçacığı güvenli durum; her değişiklikten sonra logs/status/collector.json atomik yazılır.

    Bütün yazımlar tek kilit altında, o anki tam durumdan (bütün işler + bölümler) üretilir; bir worker'ın
    yazımı diğerlerinin bilgisini silmez. live_sections'taki bölümler (kafka, disk) her yazımda kaynağından
    yeniden okunur; böylece dosya eski bir anlık görüntü taşımaz.
    """

    def __init__(self, logs_dir: Path, clock: SystemClock,
                 writer: Callable[..., Any] = write_status) -> None:
        self.logs_dir = Path(logs_dir)
        self.clock = clock
        self._writer = writer
        self._lock = threading.Lock()
        self.jobs: dict[str, JobStatus] = {}
        self.sections: dict[str, Any] = {}
        self.live_sections: dict[str, Callable[[], Any]] = {}
        self.daily: dict[date, dict[str, Counter]] = {}
        self.write_errors = 0

    def register(self, name: str) -> None:
        with self._lock:
            self.jobs.setdefault(name, JobStatus())

    def update_job(self, name: str, apply: Callable[[JobStatus], None],
                   counters: Mapping[str, int] | None = None, day: date | None = None) -> None:
        with self._lock:
            apply(self.jobs.setdefault(name, JobStatus()))
            if counters:
                self.daily.setdefault(day or self.clock.utc_now().date(), {}).setdefault(name, Counter()).update(counters)
        self.write()

    def set_section(self, key: str, value: Any, write: bool = True) -> None:
        with self._lock:
            self.sections[key] = value
        if write:
            self.write()

    def write(self) -> None:
        with self._lock:
            jobs = {name: replace(job) for name, job in self.jobs.items()}
            sections = dict(self.sections)
            for key, provider in self.live_sections.items():
                try:
                    sections[key] = provider()
                except Exception:
                    log.exception("Status bölümü okunamadı: %s", key)
            extra = json.loads(json.dumps(sections, default=str))
            try:
                self._writer(self.logs_dir, COMPONENT_COLLECTOR, self.clock.utc_now(), jobs, extra)
            except Exception as exc:
                self.write_errors += 1
                if self.write_errors in (1, 10) or self.write_errors % 100 == 0:
                    log.warning("Status dosyası yazılamadı (%d. hata): %s: %s", self.write_errors,
                                type(exc).__name__, exc)

    def pop_days(self, before: date | None) -> list[tuple[date, dict[str, Counter]]]:
        """before'dan önceki (None: bütün) günlerin sayaçlarını çıkarır ve döndürür."""
        with self._lock:
            days = sorted(d for d in self.daily if before is None or d < before)
            return [(d, self.daily.pop(d)) for d in days]


def log_daily_summary(day: date, counters: Mapping[str, Counter], partial: bool = False) -> None:
    label = "Günlük özet (kısmi)" if partial else "Günlük özet"
    total: Counter = Counter()
    for name in sorted(counters):
        c = counters[name]
        total.update(c)
        log.info("%s %s %s", label, day.isoformat(), kv_line({"job": name, **{k: c.get(k, 0) for k in DAILY_KEYS}}))
    log.info("%s %s %s", label, day.isoformat(), kv_line({"job": "TOPLAM", **{k: total.get(k, 0) for k in DAILY_KEYS}}))


# --------------------------------------------------------------------------- worker


class CollectorWorker:
    """Bir (kaynak, besleme) çiftinin zamanlama döngüsü. run() iş parçacığı hedefidir."""

    def __init__(self, spec: JobSpec, resources: WorkerResources, tracker: JobIdTracker, *,
                 config: ServiceConfig, clock: SystemClock, stop_event: threading.Event,
                 disk_guard: DiskGuard, gate: KafkaGate, status: ServiceStatus,
                 first_delay_sec: float = 0.0, sleeper: Callable[[float], bool] | None = None) -> None:
        self.spec = spec
        self.collector = resources.collector
        self.publisher = resources.publisher
        self._close = resources.close
        self.tracker = tracker
        self.config = config
        self.clock = clock
        self.stop_event = stop_event
        self.disk_guard = disk_guard
        self.gate = gate
        self.status = status
        self.first_delay_sec = first_delay_sec
        self.sleeper = sleeper or stop_event.wait
        self._busy = threading.Lock()
        self.crashed = False
        self.closed = False
        self.consecutive_failures = 0
        status.register(spec.name)

    @property
    def is_status(self) -> bool:
        return self.spec.feed_name == STATION_STATUS

    # ------------------------------------------------------------------ döngü

    def run(self) -> None:
        try:
            slot = self.clock.monotonic() + self.first_delay_sec
            self._set_next(slot)
            while not self._sleep_until(slot):
                slot = self.run_slot(slot)
                self._set_next(slot)
        except Exception as exc:
            self.crashed = True
            log.exception("[%s] Worker beklenmedik biçimde durdu; diğer worker'lar çalışmaya devam ediyor", self.spec.name)
            self.status.update_job(self.spec.name, lambda j: setattr(j, "last_error", f"worker_crashed: {exc}"))
        finally:
            self.close()

    def _sleep_until(self, slot: float) -> bool:
        """Slot zamanına kadar bekler. True: durdurma istendi."""
        while True:
            if self.stop_event.is_set():
                return True
            remaining = slot - self.clock.monotonic()
            if remaining <= 0:
                return False
            if self.sleeper(remaining):
                return True

    def _set_next(self, slot: float) -> None:
        next_at = self.clock.utc_now() + timedelta(seconds=slot - self.clock.monotonic())
        self.status.update_job(self.spec.name, lambda j: setattr(j, "next_scheduled_at", next_at))

    def close(self) -> None:
        """Publisher'ı flush eder (bekleyen teslimat sonucu kalmasın) ve HTTP oturumunu kapatır."""
        if self.closed:
            return
        self.closed = True
        try:
            self._close()
        except Exception:
            log.exception("[%s] Kapanışta kaynaklar serbest bırakılamadı", self.spec.name)

    # ------------------------------------------------------------------ tek slot

    def _next_after(self, slot: float, finished: float, ok: bool) -> tuple[float, int]:
        if self.is_status:
            decision = next_slot(slot, self.config.ss_interval_sec, finished)
            return decision.next_slot, decision.skipped
        return si_next_slot(slot, finished, ok, self.config.si_interval_sec, self.config.si_failure_retry_sec), 0

    def run_slot(self, slot: float) -> float:
        """Slotu çalıştırır ve sıradaki slotu döndürür."""
        if not self._busy.acquire(blocking=False):
            raise RuntimeError(f"[{self.spec.name}] aynı worker için eşzamanlı toplama denendi")
        try:
            return self._run_slot(slot)
        finally:
            self._busy.release()

    def _run_slot(self, slot: float) -> float:
        start_mono = self.clock.monotonic()
        started_at = self.clock.utc_now()
        scheduled_at = started_at - timedelta(seconds=max(0.0, start_mono - slot))

        if not self.disk_guard.check():
            finished_mono, finished_at = self.clock.monotonic(), self.clock.utc_now()
            nxt, skipped = self._next_after(slot, finished_mono, ok=False)
            self._record(None, None, "disk_guard", scheduled_at, started_at, finished_at,
                         start_mono, finished_mono, skipped)
            return nxt

        if self.publisher is not None:
            self.gate.ensure(self.publisher, self.spec.name)

        outcome: FetchOutcome | None = None
        error = None
        try:
            outcome = self.collector.collect_one(self.spec.source, self.spec.feed_name)
        except Exception as exc:          # collect_one hataları kendi içinde tutar; bu yalnızca güvenlik ağı
            error = f"internal_error: {type(exc).__name__}: {exc}"
            log.exception("[%s] Toplama işinde beklenmeyen hata", self.spec.name)
        finally:
            self.tracker.finish()
        finished_mono, finished_at = self.clock.monotonic(), self.clock.utc_now()
        ok = outcome is not None and outcome.ok
        nxt, skipped = self._next_after(slot, finished_mono, ok)
        result = "ok" if ok else "failed"
        self._record(outcome, error, result, scheduled_at, started_at, finished_at, start_mono, finished_mono, skipped)
        if outcome is not None and self.publisher is not None:
            self.gate.report_delivery(self.spec.name, outcome.kafka_status, outcome.kafka_error)
        return nxt

    def _attempts(self, outcome: FetchOutcome | None) -> Any:
        if outcome is None or outcome.metadata_path is None:
            return None
        try:
            return RawStorage.read_metadata(outcome.metadata_path).get("fetch", {}).get("attempts")
        except (OSError, ValueError):
            return None

    def _record(self, outcome: FetchOutcome | None, error: str | None, result: str, scheduled_at: datetime,
                started_at: datetime, finished_at: datetime, start_mono: float, finished_mono: float,
                skipped: int) -> None:
        name = self.spec.name
        duration_ms = round((finished_mono - start_mono) * 1000)
        ok = result == "ok"
        error = error or (outcome.error_message if outcome is not None else None) or (
            "disk_guard: boş alan eşiğin altında" if result == "disk_guard" else None)
        kafka_status = outcome.kafka_status if outcome is not None else None
        fields = {
            "job": name, "source": self.spec.source.system_id, "feed": self.spec.feed_name, "result": result,
            "scheduled_at": scheduled_at, "started_at": started_at, "finished_at": finished_at,
            "duration_ms": duration_ms, "start_lag_ms": round((started_at - scheduled_at).total_seconds() * 1000),
            "http": outcome.http_status if outcome is not None else None,
            "attempts": self._attempts(outcome),
            "records": outcome.record_count if outcome is not None else None,
            "kafka": kafka_status,
            "offset": outcome.kafka_offset if outcome is not None else None,
            "skipped_slots": skipped,
            "collection_id": outcome.collection_id if outcome is not None else None,
        }
        if error or (outcome is not None and outcome.kafka_error):
            fields["error"] = error or outcome.kafka_error
        line = kv_line(fields)
        if ok and kafka_status != KAFKA_FAILED:
            job_log.info(line)
        elif ok:
            job_log.warning(line)
        else:
            job_log.error(line)
        if skipped:
            log.warning("[%s] İş %s sürdü; %d slot atlandı (kaçırılan slotlar telafi edilmez)",
                        name, fmt_duration(finished_mono - start_mono), skipped)

        if result == "disk_guard":
            pass
        elif ok:
            if self.consecutive_failures >= FAILURE_WARNING_AT:
                log.info("[%s] %d ardışık hatadan sonra yeniden başarılı", name, self.consecutive_failures)
            self.consecutive_failures = 0
        else:
            self.consecutive_failures += 1
            if self.consecutive_failures == FAILURE_WARNING_AT:
                log.warning("[%s] %d ardışık başarısız toplama: %s", name, self.consecutive_failures, error)
            elif self.consecutive_failures == FAILURE_ERROR_AT:
                log.error("[%s] %d ardışık başarısız toplama: %s", name, self.consecutive_failures, error)

        failures = self.consecutive_failures

        def apply(job: JobStatus) -> None:
            job.last_scheduled_at = scheduled_at
            job.last_started_at = started_at
            job.last_finished_at = finished_at
            job.last_duration_ms = duration_ms
            job.skipped_slots_total += skipped
            if result == "disk_guard":
                job.disk_skipped_total += 1
                job.last_error = error
                return
            job.runs_total += 1
            job.last_ok = ok
            job.last_kafka_status = kafka_status
            job.consecutive_failures = failures
            if ok:
                job.last_ok_at = finished_at
                job.last_error = outcome.kafka_error if outcome is not None else None
            else:
                job.failures_total += 1
                job.last_error = error

        counters = Counter(slots=1, skipped_slots=skipped)
        if result == "disk_guard":
            counters["disk_skipped"] += 1
        else:
            counters["runs"] += 1
            counters["ok" if ok else "failed"] += 1
            if kafka_status == KAFKA_DELIVERED:
                counters["kafka_delivered"] += 1
            elif kafka_status == KAFKA_FAILED:
                counters["kafka_failed"] += 1
        self.status.update_job(name, apply, counters, finished_at.date())


# --------------------------------------------------------------------------- servis


MakeResources = Callable[[JobSpec, Callable[[], str]], WorkerResources]


class CollectorService:
    def __init__(self, sources_config: SourcesConfig, config: ServiceConfig, *, raw_dir: Path | str,
                 logs_dir: Path | str, make_resources: MakeResources, replay_publisher: Any | None = None,
                 kafka_enabled: bool = True, clock: SystemClock | None = None,
                 disk_usage: Callable[[Path], Any] = shutil.disk_usage,
                 housekeeping_sec: float = HOUSEKEEPING_SEC, heartbeat_sec: float = HEARTBEAT_SEC,
                 status_writer: Callable[..., Any] = write_status) -> None:
        self.sources_config = sources_config
        self.config = config
        self.raw_dir = Path(raw_dir)
        self.logs_dir = Path(logs_dir)
        self.make_resources = make_resources
        self.kafka_enabled = kafka_enabled
        self.clock = clock or SystemClock()
        self.housekeeping_sec = housekeeping_sec
        self.heartbeat_sec = heartbeat_sec
        self.stop_event = threading.Event()
        self.stop_reason: str | None = None
        self.inflight = InFlightRegistry()
        self.status = ServiceStatus(self.logs_dir, self.clock, status_writer)
        self.disk_guard = DiskGuard(self.raw_dir, config.min_free_disk_bytes, self.clock, disk_usage)
        self.replay_publisher = replay_publisher
        self.replay: ReplayCoordinator | None = None
        self.gate = KafkaGate(config.kafka_reconnect_sec, self.clock,
                              on_recovered=self._on_kafka_recovered, on_delivery_failed=self._on_delivery_failed,
                              on_change=self.status.write)
        self.status.live_sections.update(kafka=self.gate.snapshot, disk=self.disk_guard.snapshot)
        if kafka_enabled and replay_publisher is not None:
            self.replay = ReplayCoordinator(
                RawStorage(self.raw_dir), replay_publisher, self.gate, self.inflight,
                min_age_sec=config.replay_min_age_sec, interval_sec=config.replay_interval_sec,
                min_spacing_sec=config.kafka_reconnect_sec, stop_event=self.stop_event, clock=self.clock,
                on_run=self._on_replay_run)
        self.specs = [JobSpec(source, feed) for source in sources_config.active_sources for feed in SERVICE_FEEDS]
        self.workers: list[CollectorWorker] = []
        self.threads: list[threading.Thread] = []
        self._dead_reported: set[str] = set()

    # ------------------------------------------------------------------ olaylar

    def _on_kafka_recovered(self, reason: str) -> None:
        if self.replay is not None:
            self.replay.wake(reason)

    def _on_delivery_failed(self, reason: str) -> None:
        if self.replay is not None:
            self.replay.request(reason)

    def _on_replay_run(self, run: ReplayRun) -> None:
        self.status.set_section("replay", run.to_dict())

    def request_stop(self, reason: str) -> None:
        if not self.stop_event.is_set():
            self.stop_reason = reason
            log.info("Durdurma istendi (%s): yeni iş başlamayacak, çalışan işlerin bitmesi bekleniyor", reason)
            self.stop_event.set()
            if self.replay is not None:
                self.replay.stop()

    # ------------------------------------------------------------------ açılış

    def _initial_delay(self, spec: JobSpec, now: datetime) -> float:
        sid = spec.source.system_id
        if spec.feed_name == STATION_STATUS:
            scan = find_last_collection(self.raw_dir, sid, spec.feed_name, successful_only=False)
            if scan.found is None:
                log.info("[%s] Önceki çekim yok; ilk çekim hemen", spec.name)
            else:
                gap = estimate_gap(scan.found.collected_at, now, self.config.ss_interval_sec)
                log.info("[%s] Son çekim %s; kesinti %s, ~%d slot kaçırıldı (telafi edilmez); ilk çekim hemen",
                         spec.name, format_utc(scan.found.collected_at), fmt_duration(gap.elapsed_sec), gap.missed_slots)
            return 0.0
        scan = find_last_collection(self.raw_dir, sid, spec.feed_name, successful_only=True)
        run = initial_si_delay(scan.found.collected_at if scan.found else None, now, self.config.si_interval_sec)
        last = format_utc(run.last_success_at) if run.last_success_at else "yok"
        log_fn = log.warning if run.reason == SI_FUTURE_TIMESTAMP else log.info
        log_fn("[%s] Son başarılı SI: %s (%d kayıt tarandı, %d başarısız atlandı); ilk çalışma %s sonra (%s)",
               spec.name, last, scan.scanned, scan.skipped_failed, fmt_duration(run.delay_sec), run.reason)
        return run.delay_sec

    def _build_workers(self) -> None:
        now = self.clock.utc_now()
        for spec in self.specs:
            tracker = JobIdTracker(self.inflight)
            resources = self.make_resources(spec, tracker.new_id)
            worker = CollectorWorker(spec, resources, tracker, config=self.config, clock=self.clock,
                                     stop_event=self.stop_event, disk_guard=self.disk_guard, gate=self.gate,
                                     status=self.status, first_delay_sec=self._initial_delay(spec, now))
            self.workers.append(worker)
        publishers = [w.publisher for w in self.workers if w.publisher is not None]
        if len({id(p) for p in publishers}) != len(publishers):
            raise RuntimeError("Bir RawFeedPublisher birden fazla worker tarafından paylaşılıyor")
        collectors = [w.collector for w in self.workers]
        if len({id(c) for c in collectors}) != len(collectors):
            raise RuntimeError("Bir Collector birden fazla worker tarafından paylaşılıyor")

    def _connect_kafka(self) -> None:
        """Worker'lar başlamadan önce publisher'ları sırayla bağlar (ilk kayıtlar gereksiz yere failed olmasın)."""
        for worker in self.workers:
            if worker.publisher is not None and self.gate.available is not False:
                self.gate.ensure(worker.publisher, worker.spec.name)

    def _service_section(self, state: str, started_at: datetime) -> dict[str, Any]:
        return {"state": state, "started_at": format_utc(started_at), "stop_reason": self.stop_reason,
                "kafka_enabled": self.kafka_enabled, "workers": [w.spec.name for w in self.workers],
                "in_flight": len(self.inflight)}

    # ------------------------------------------------------------------ çalışma

    def run(self, run_for_sec: float | None = None) -> int:
        started_at = self.clock.utc_now()
        start_mono = self.clock.monotonic()
        active = self.sources_config.active_sources
        log.info("Collector servisi başladı: pid %d, %d kaynak (%s), SS %g sn, SI %g sn, SI retry %g sn, Kafka %s, "
                 "disk eşiği %.2f GiB%s", os.getpid(), len(active), ", ".join(s.system_id for s in active),
                 self.config.ss_interval_sec, self.config.si_interval_sec, self.config.si_failure_retry_sec,
                 "açık" if self.kafka_enabled else "kapalı (--no-kafka)", self.config.min_free_disk_bytes / 1024**3,
                 f", {run_for_sec:g} sn sonra duracak" if run_for_sec else "")
        self.disk_guard.check()
        self._build_workers()
        if self.kafka_enabled:
            self._connect_kafka()
        self.status.set_section("service", self._service_section("running", started_at))

        if self.replay is not None:
            self.threads.append(threading.Thread(target=self.replay.run_forever, name="auto-replay", daemon=True))
        for worker in self.workers:
            self.threads.append(threading.Thread(target=worker.run, name=f"worker-{worker.spec.name}", daemon=True))
        for thread in self.threads:
            thread.start()

        try:
            self._housekeeping(start_mono, run_for_sec, started_at)
        except KeyboardInterrupt:
            self.request_stop("KeyboardInterrupt")
        finally:
            self._shutdown(started_at)
        return EXIT_OK

    def _housekeeping(self, start_mono: float, run_for_sec: float | None, started_at: datetime) -> None:
        sample = self.clock.sample()
        last_heartbeat = start_mono
        while not self.stop_event.wait(self.housekeeping_sec):
            current = self.clock.sample()
            jump = detect_clock_jump(sample, current)
            if jump is not None:
                log.warning("Saat sıçraması: duvar saati monotonic saate göre %+.1f sn farklı ilerledi "
                            "(NTP, elle değişiklik veya uyku). Zamanlama monotonic saatle sürüyor.", jump)
            sample = current
            for day, counters in self.status.pop_days(current.utc.date()):
                log_daily_summary(day, counters)
            for worker, thread in zip(self.workers, self.threads[-len(self.workers):]):
                if not thread.is_alive() and worker.spec.name not in self._dead_reported:
                    self._dead_reported.add(worker.spec.name)
                    log.critical("[%s] Worker iş parçacığı durdu; bu iş artık çalışmıyor, diğerleri devam ediyor",
                                 worker.spec.name)
            if current.monotonic - last_heartbeat >= self.heartbeat_sec:
                last_heartbeat = current.monotonic
                self.status.set_section("service", self._service_section("running", started_at))
            if run_for_sec is not None and current.monotonic - start_mono >= run_for_sec:
                self.request_stop(f"run_for_sec={run_for_sec:g}")

    def _shutdown(self, started_at: datetime) -> None:
        self.request_stop(self.stop_reason or "shutdown")
        self.status.set_section("service", self._service_section("stopping", started_at))
        for thread in self.threads:
            while thread.is_alive():
                thread.join(timeout=1.0)
        for worker in self.workers:
            worker.close()                    # run() zaten kapattı; başlamamış worker'lar için güvenlik
        close_publisher("replay", self.replay_publisher)
        for day, counters in self.status.pop_days(None):
            log_daily_summary(day, counters, partial=True)
        self.status.set_section("service", {**self._service_section("stopped", started_at),
                                            "stopped_at": format_utc(self.clock.utc_now())})
        log.info("Collector servisi durdu (%s); çalışma süresi %s", self.stop_reason,
                 fmt_duration((self.clock.utc_now() - started_at).total_seconds()))


# --------------------------------------------------------------------------- üretim bağlantıları


def close_publisher(name: str, publisher: Any | None) -> None:
    """Publisher'ı kapatır: önce flush, sonra producer.close(). Sonucu loglar; hata fırlatmaz."""
    if publisher is None:
        return
    try:
        leftover = publisher.close()
    except Exception:
        log.exception("[%s] Kafka publisher kapatılamadı", name)
        return
    if leftover:
        log.warning("[%s] Kafka producer kapatıldı; kapanışta %d bekleyen teslimat sonucu vardı: %s", name,
                    len(leftover), ", ".join(f"{cid}={'ok' if r.ok else r.error}" for cid, r in leftover.items()))
    else:
        log.info("[%s] Kafka producer flush edildi ve kapatıldı (bekleyen sonuç yok)", name)


def _flush_and_close(name: str, publisher: RawFeedPublisher | None, client: GBFSClient) -> None:
    try:
        close_publisher(name, publisher)
    finally:
        client.close()


def production_resources(sources_config: SourcesConfig, settings: Settings,
                         connection: KafkaConnection | None) -> MakeResources:
    storage = RawStorage(settings.raw_dir)

    def make(spec: JobSpec, id_factory: Callable[[], str]) -> WorkerResources:
        client = GBFSClient.from_settings(settings.http)
        publisher = None
        if connection is not None:
            publisher = RawFeedPublisher(settings.kafka,
                                         replace(connection, client_id=f"{connection.client_id}-{spec.client_suffix}"))
        collector = Collector(sources_config, client, storage, id_factory=id_factory, publisher=publisher)
        return WorkerResources(collector, publisher, lambda: _flush_and_close(spec.name, publisher, client))

    return make


SERVICE_LOGGER_LEVELS = {
    # Collector'ın çekim başına INFO satırları yerine tek yapılandırılmış satır (gbfs.scheduler.job) yazılır.
    "gbfs.collector": logging.WARNING,
    # librdkafka bağlantı kopukluğunda dakikada onlarca INFO "FAIL" satırı üretir (8.4: ~70/dk). Servis Kafka
    # durum değişikliklerini kendi loglarıyla (gbfs.scheduler) bildirir; librdkafka'nın WARNING/ERROR satırları kalır.
    "gbfs.kafka.librdkafka": logging.WARNING,
}


def configure_service_loggers() -> None:
    """Yalnızca collector servisi modunda çağrılır; tek seferlik collector ve replay CLI'si etkilenmez."""
    for name, level in SERVICE_LOGGER_LEVELS.items():
        logging.getLogger(name).setLevel(level)


def enable_console_ctrl_c() -> bool:
    """Windows: bu süreçte Ctrl+C işlemeyi açar (SetConsoleCtrlHandler(NULL, FALSE)).

    "Ctrl+C yok say" bayrağı süreç başınadır ve alt süreçlere aktarılır: CREATE_NEW_PROCESS_GROUP ile veya
    bayrağı açık bir kabuktan (ör. arka plan kabuğu) başlatılan süreç, Python SIGINT işleyicisi kurulu olsa
    da Ctrl+C almaz (8.4'te gözlendi; Ctrl+Break bayraktan etkilenmez). Çağrı yalnızca bu sürecin bayrağını
    değiştirir; konsol yoksa (ör. Görev Zamanlayıcı) etkisizdir. True: çağrı başarılı.
    """
    import ctypes

    return bool(ctypes.windll.kernel32.SetConsoleCtrlHandler(None, False))


def install_signal_handlers(service: CollectorService, force_exit: Callable[[int], None] = os._exit,
                            platform: str | None = None,
                            enable_ctrl_c: Callable[[], bool] = enable_console_ctrl_c,
                            ) -> tuple[Callable, Callable[[], None]]:
    """İlk Ctrl+C (SIGINT/SIGBREAK/SIGTERM) kontrollü kapanış ister; ikincisi hemen çıkar (kilit kendiliğinden kalkar,
    yarım kalan kayıtlar pending kalır ve bir sonraki açılıştaki replay taramasına kalır).

    Windows'ta ayrıca bu sürecin devraldığı "Ctrl+C yok say" bayrağı kapatılır (enable_console_ctrl_c).
    Diğer platformlarda yalnızca sinyal işleyicileri kurulur.
    """
    if (platform or sys.platform) == "win32":
        try:
            if not enable_ctrl_c():
                log.warning("Windows Ctrl+C işleme açılamadı; Ctrl+Break ile durdurulabilir")
        except Exception:
            log.exception("Windows Ctrl+C işleme açılamadı; Ctrl+Break ile durdurulabilir")
    received = {"count": 0}

    def handler(signum, frame) -> None:
        received["count"] += 1
        name = signal.Signals(signum).name
        if received["count"] == 1:
            service.request_stop(name)
        else:
            log.warning("İkinci %s: beklemeden çıkılıyor", name)
            logging.shutdown()
            force_exit(130)

    previous = {}
    for sig_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            previous[sig] = signal.signal(sig, handler)

    def restore() -> None:
        for sig, prev in previous.items():
            signal.signal(sig, prev)

    return handler, restore


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.scheduler.collector_service",
                                     description="GBFS beslemelerini sürekli toplar (SS 60 sn, SI 24 sa), data/raw "
                                                 "altına yazar ve Kafka'ya gönderir. Ctrl+C ile durur.")
    parser.add_argument("--no-kafka", action="store_true", help="Kafka'ya gönderme; yalnızca data/raw altına yaz.")
    parser.add_argument("--run-for-sec", type=float, default=None,
                        help="Bu kadar saniye sonra kendiliğinden dur (kontrollü test için).")
    args = parser.parse_args(argv)
    if args.run_for_sec is not None and args.run_for_sec <= 0:
        parser.error("--run-for-sec pozitif olmalı")

    try:
        sources_config = load_sources()
        settings = load_settings()
        scheduler = load_scheduler_settings()
        connection = None
        if not args.no_kafka:
            load_dotenv(PROJECT_ROOT / ".env", override=False)
            connection = load_kafka_connection(os.environ)
    except ConfigError as exc:
        print(f"Yapılandırma hatası: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    if not sources_config.active_sources:
        print("Yapılandırma hatası: aktif kaynak yok (sources.yaml).", file=sys.stderr)
        return EXIT_CONFIG

    lock = SingleInstanceLock(settings.logs_dir / LOCK_FILE_NAME)
    try:
        lock.acquire()
    except AlreadyLockedError as exc:
        print(f"Collector servisi başlatılmadı: {exc}", file=sys.stderr)
        return EXIT_ALREADY_RUNNING
    except LockError as exc:
        print(f"Collector servisi başlatılmadı: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    try:
        configure_daily_logging(settings.logs_dir, LOG_PREFIX, scheduler.log_retention_days)
        configure_service_loggers()
        replay_publisher = None
        if connection is not None:
            replay_publisher = RawFeedPublisher(settings.kafka,
                                                replace(connection, client_id=f"{connection.client_id}-replay"))
        service = CollectorService(sources_config, ServiceConfig.from_settings(settings, scheduler),
                                   raw_dir=settings.raw_dir, logs_dir=settings.logs_dir,
                                   make_resources=production_resources(sources_config, settings, connection),
                                   replay_publisher=replay_publisher, kafka_enabled=connection is not None)
        _, restore = install_signal_handlers(service)
        try:
            return service.run(run_for_sec=args.run_for_sec)
        finally:
            restore()
    finally:
        lock.release()


if __name__ == "__main__":
    sys.exit(main())
