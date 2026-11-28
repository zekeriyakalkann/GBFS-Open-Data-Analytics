"""Spark Runner: mevcut Spark işlemcilerini (availableNow) belirli aralıklarla, sırayla ve tek örnek olarak çalıştırır
(Gün 8 tasarımı, bölüm 7; Adım 8.6).

Proje kök dizininden (PowerShell):
    .\\.venv\\Scripts\\Activate.ps1
    python -m src.scheduler.spark_runner                      # Ctrl+C ile durur
    python -m src.scheduler.spark_runner --max-cycles 3       # 3 döngüden sonra durur
    python -m src.scheduler.spark_runner --reset-breaker all  # açık devre kesicileri elle sıfırlar

Yeni bir işlem hattı yoktur; 8.5'te elle çalıştırılan dört komut aynen çalıştırılır:
    1. raw_si        spark-submit --packages <kafka> raw_messages.py --feeds station_information
    2. raw_ss        spark-submit --packages <kafka> raw_messages.py --feeds station_status
    3. processed_si  spark-submit station_information.py
    4. processed_ss  spark-submit station_status.py
Komutlar `docker compose -f docker-compose.spark.yml exec -T spark flock -n -E 75 /tmp/gbfs-spark-runner.lock ...`
ile mevcut Spark container'ında çalışır; Kafka adresi işlemcilerin varsayılanıdır (kafka:29092).

Kurallar
  - Döngüler time.monotonic ile sabit oranlı (spark_interval_sec, 300 sn); iş uzarsa kaçırılan döngüler atlanır,
    üst üste çalıştırılmaz. İlk döngü açılışta hemen başlar.
  - Bir aşama başarısız olursa (veya zaman aşımına uğrarsa) o döngüde sonraki aşamalar çalışmaz. Sonraki döngü
    mevcut checkpoint'lerden devam eder; checkpoint, çıktı ve staging dosyalarına dokunulmaz.
  - Devre kesici: processed_si veya processed_ss üç ardışık döngüde başarısız olursa o aşama otomatik çalışmayı
    durdurur ve elle sıfırlanmayı bekler (--reset-breaker). Durum logs/status/spark.json'da saklanır; yeniden
    başlatma onu kapatmaz. Raw aşamalar devre kesiciye bağlı değildir. Açık devre kesicili processed aşama
    atlanır, diğer processed aşama çalışmaya devam eder (ikisi birbirinden bağımsızdır).
  - Zaman aşımı (spark_step_timeout_sec, 900 sn): docker exec istemcisini öldürmek container içindeki Spark'ı
    durdurmaz (8.6 ölçümü). Bu yüzden önce container içinde `pkill -TERM -f <aşama>`, TERM_GRACE_SEC sonra
    `pkill -KILL`, en sonda istemci sonlandırılır. Ardından checkpoint ve staging durumu loglanır.
  - Tekil çalışma: Windows tarafında logs/spark_runner.lock (collector servisinin kilidinden ayrı); container
    içinde flock. Kilit doluysa (çıkış 75) döngü "meşgul" sayılır, hata sayılmaz.
  - Kafka healthy değilse veya Spark container'ı çalıştırılamazsa döngü atlanır.
  - Container çalışmıyorsa runner `compose up -d --no-recreate --pull never` ile mevcut container'ı başlatır ve
    kapanışta yalnızca kendi başlattığı container'ı durdurur. Container `sleep infinity` çalıştırdığı için stop
    sonrası çıkış kodu 137'dir; bu, bir Spark aşamasının sonucu değildir ve öyle raporlanmaz.
  - Ctrl+C: çalışan aşama bitene kadar beklenir (yarıda kesilmez), sonraki aşamalar çalışmaz. İkinci Ctrl+C
    hemen çıkar; container içindeki aşama kendi başına tamamlanır ve kilidi bırakır.

Çıkış kodları: 0 = düzgün durdu, 2 = yapılandırma hatası, 3 = başka bir runner örneği çalışıyor.
"""

from __future__ import annotations

import argparse
import collections
import logging
import re
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from src.collectors.config_loader import PROJECT_ROOT, ConfigError, load_scheduler_settings, load_settings
from src.collectors.raw_storage import format_utc, parse_utc
from src.scheduler.collector_service import fmt_duration, install_signal_handlers, kv_line
from src.scheduler.locking import AlreadyLockedError, LockError, SingleInstanceLock
from src.scheduler.logging_setup import DailyUtcFileHandler, configure_daily_logging, make_formatter
from src.scheduler.state import COMPONENT_SPARK, JobStatus, read_status, write_status
from src.scheduler.timing import SystemClock, next_slot

log = logging.getLogger("gbfs.spark_runner")
spark_output_log = logging.getLogger("gbfs.spark.output")

COMPOSE_FILE = "docker-compose.spark.yml"
SPARK_SERVICE = "spark"
SPARK_CONTAINER = "gbfs-spark-spark-1"      # compose projesi gbfs-spark, servis spark
KAFKA_CONTAINER = "gbfs-kafka-1"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
PROCESSORS = "/opt/gbfs/src/processors"
CONTAINER_LOCK = "/tmp/gbfs-spark-runner.lock"
FLOCK_BUSY_EXIT = 75
TERM_GRACE_SEC = 60.0
KILL_GRACE_SEC = 15.0
BREAKER_THRESHOLD = 3
FAILURE_WARNING_AT = 3
FAILURE_ERROR_AT = 10
LOG_PREFIX = "spark_runner"
OUTPUT_LOG_PREFIX = "spark_output"
LOCK_FILE_NAME = "spark_runner.lock"
EXIT_OK, EXIT_CONFIG, EXIT_ALREADY_RUNNING = 0, 2, 3
CONTAINER_STOP_EXIT_NOTE = ("137 = container'daki `sleep infinity` stop ile SIGKILL aldı (beklenen); "
                            "bir Spark aşamasının sonucu değildir")

# Aşama sonuçları
OK, FAILED, TIMEOUT, BUSY, NOT_RUN, SKIPPED_BREAKER = "ok", "failed", "timeout", "busy", "not_run", "skipped_breaker"
SUMMARY_LINE = re.compile(r"^\[(raw_messages|station_information|station_status)\] "
                          r"(gbfs\.|OK|HATA|batch \d+:|.*VERİ TUTARSIZLIĞI)")


@dataclass(frozen=True)
class Stage:
    name: str
    layer: str                       # raw | processed
    script: str
    args: tuple[str, ...] = ()
    packages: bool = False

    @property
    def marker(self) -> str:
        """Container içindeki süreçleri (flock, spark-submit JVM, Python sürücüsü) bulan komut satırı parçası."""
        return " ".join((self.script, *self.args))

    def submit_args(self) -> list[str]:
        return [SPARK_SUBMIT, *(["--packages", KAFKA_PACKAGE] if self.packages else []), self.script, *self.args]


STAGES: tuple[Stage, ...] = (
    Stage("raw_si", "raw", f"{PROCESSORS}/raw_messages.py", ("--feeds", "station_information"), packages=True),
    Stage("raw_ss", "raw", f"{PROCESSORS}/raw_messages.py", ("--feeds", "station_status"), packages=True),
    Stage("processed_si", "processed", f"{PROCESSORS}/station_information.py"),
    Stage("processed_ss", "processed", f"{PROCESSORS}/station_status.py"),
)


@dataclass
class StageResult:
    stage: str
    outcome: str
    exit_code: int | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = None
    summary: list[str] = field(default_factory=list)
    error: str | None = None
    output_tail: list[str] = field(default_factory=list)
    termination: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for key in ("started_at", "finished_at"):
            data[key] = format_utc(data[key]) if data[key] else None
        data["output_tail"] = data["output_tail"][-10:]
        return data


# --------------------------------------------------------------------------- Docker


class DockerCli:
    """docker CLI çağrıları. Alt süreçler konsolsuz ve ayrı süreç grubunda başlar: Ctrl+C/Ctrl+Break docker
    istemcisine gitmez (aksi halde istemci kapanır, aşama container içinde sürerken başarısız görünürdü)."""

    def __init__(self, project_root: Path | str = PROJECT_ROOT, docker: str = "docker") -> None:
        self.project_root = Path(project_root)
        self.docker = docker

    @staticmethod
    def _flags() -> dict[str, Any]:
        if sys.platform == "win32":
            return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW}
        return {"start_new_session": True}

    def run(self, args: Sequence[str], timeout: float = 60) -> tuple[int, str]:
        try:
            done = subprocess.run([self.docker, *args], cwd=self.project_root, capture_output=True, text=True,
                                  encoding="utf-8", errors="replace", timeout=timeout, **self._flags())
        except (OSError, subprocess.TimeoutExpired) as exc:
            return -1, f"{type(exc).__name__}: {exc}"
        return done.returncode, (done.stdout + done.stderr).strip()

    def popen(self, args: Sequence[str]) -> subprocess.Popen:
        return subprocess.Popen([self.docker, *args], cwd=self.project_root, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, **self._flags())


class SparkDocker:
    """Mevcut Spark container'ının durumu, başlatılması/durdurulması ve aşamaların çalıştırılması."""

    def __init__(self, cli: Any, *, compose_file: str = COMPOSE_FILE, container: str = SPARK_CONTAINER,
                 kafka_container: str = KAFKA_CONTAINER, term_grace_sec: float = TERM_GRACE_SEC,
                 kill_grace_sec: float = KILL_GRACE_SEC, monotonic: Callable[[], float] = time.monotonic,
                 utc_now: Callable[[], datetime] | None = None, poll_sec: float = 0.5) -> None:
        self.cli = cli
        self.compose_file = compose_file
        self.container = container
        self.kafka_container = kafka_container
        self.term_grace_sec = term_grace_sec
        self.kill_grace_sec = kill_grace_sec
        self.monotonic = monotonic
        self.utc_now = utc_now or SystemClock().utc_now
        self.poll_sec = poll_sec

    # ------------------------------------------------------------------ container

    def container_state(self) -> dict[str, Any]:
        rc, out = self.cli.run(["inspect", "-f", "{{.State.Running}}|{{.State.Status}}|{{.State.ExitCode}}|{{.Id}}",
                                self.container])
        if rc != 0:
            return {"exists": False, "running": False, "status": "missing", "exit_code": None, "id": None,
                    "error": out[:300]}
        running, status, exit_code, cid = (out.splitlines()[-1].split("|") + ["", "", "", ""])[:4]
        state = {"exists": True, "running": running == "true", "status": status,
                 "exit_code": int(exit_code) if exit_code.lstrip("-").isdigit() else None, "id": cid[:12]}
        if not state["running"] and state["exit_code"] == 137:
            state["exit_code_note"] = CONTAINER_STOP_EXIT_NOTE
        return state

    def kafka_health(self) -> str:
        rc, out = self.cli.run(["inspect", "-f", "{{if .State.Health}}{{.State.Health.Status}}{{else}}"
                                "{{.State.Status}}{{end}}", self.kafka_container])
        return out.strip() if rc == 0 else "missing"

    def start_container(self) -> tuple[bool, str]:
        """Mevcut container'ı başlatır; yeniden oluşturmaz ve imaj çekmez."""
        rc, out = self.cli.run(["compose", "-f", self.compose_file, "up", "-d", "--no-recreate", "--pull", "never"],
                               timeout=180)
        return rc == 0, out[-500:]

    def stop_container(self) -> tuple[bool, str]:
        rc, out = self.cli.run(["compose", "-f", self.compose_file, "stop", SPARK_SERVICE], timeout=120)
        return rc == 0, out[-500:]

    # ------------------------------------------------------------------ aşamalar

    def stage_command(self, stage: Stage) -> list[str]:
        return ["compose", "-f", self.compose_file, "exec", "-T", SPARK_SERVICE,
                "flock", "-n", "-E", str(FLOCK_BUSY_EXIT), CONTAINER_LOCK, *stage.submit_args()]

    def signal_stage(self, stage: Stage, signal_name: str) -> int:
        rc, _ = self.cli.run(["exec", self.container, "pkill", f"-{signal_name}", "-f", stage.marker])
        return rc                                   # 0: süreç bulundu, 1: yok

    def stage_alive(self, stage: Stage) -> bool:
        rc, _ = self.cli.run(["exec", self.container, "pgrep", "-f", stage.marker])
        return rc == 0

    def _wait_exit(self, proc: Any, seconds: float) -> int | None:
        deadline = self.monotonic() + seconds
        while True:
            try:
                return proc.wait(timeout=self.poll_sec)
            except subprocess.TimeoutExpired:
                if self.monotonic() >= deadline:
                    return None

    def _terminate(self, stage: Stage, proc: Any) -> tuple[int | None, dict[str, Any]]:
        info: dict[str, Any] = {"term_found": self.signal_stage(stage, "TERM") == 0}
        log.error("[%s] Zaman aşımı: container içindeki süreçlere SIGTERM gönderildi (%g sn beklenecek)",
                  stage.name, self.term_grace_sec)
        rc = self._wait_exit(proc, self.term_grace_sec)
        if rc is None:
            info["kill_found"] = self.signal_stage(stage, "KILL") == 0
            log.error("[%s] SIGTERM ile kapanmadı; SIGKILL gönderildi", stage.name)
            rc = self._wait_exit(proc, self.kill_grace_sec)
        if rc is None:
            proc.kill()
            info["client_killed"] = True
            rc = self._wait_exit(proc, 5)
        info["alive_after"] = self.stage_alive(stage)
        return rc, info

    def run_stage(self, stage: Stage, timeout_sec: float,
                  on_line: Callable[[Stage, str], None] = lambda stage, line: None) -> StageResult:
        result = StageResult(stage.name, FAILED, started_at=self.utc_now())
        started = self.monotonic()
        tail: collections.deque[str] = collections.deque(maxlen=40)
        try:
            proc = self.cli.popen(self.stage_command(stage))
        except OSError as exc:
            result.error = f"başlatılamadı: {type(exc).__name__}: {exc}"
            result.finished_at, result.duration_ms = self.utc_now(), 0
            return result

        def read() -> None:
            for raw in proc.stdout:
                line = (raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw).rstrip()
                tail.append(line)
                if SUMMARY_LINE.match(line):
                    result.summary.append(line)
                try:
                    on_line(stage, line)
                except Exception:
                    pass

        reader = threading.Thread(target=read, name=f"spark-output-{stage.name}", daemon=True)
        reader.start()
        timed_out = False
        while True:
            try:
                rc = proc.wait(timeout=self.poll_sec)
                break
            except subprocess.TimeoutExpired:
                if self.monotonic() - started >= timeout_sec:
                    timed_out = True
                    rc, result.termination = self._terminate(stage, proc)
                    break
        reader.join(timeout=5)
        result.exit_code = rc
        result.finished_at = self.utc_now()
        result.duration_ms = round((self.monotonic() - started) * 1000)
        result.output_tail = list(tail)
        if timed_out:
            result.outcome, result.error = TIMEOUT, f"zaman aşımı ({timeout_sec:g} sn)"
        elif rc == 0:
            result.outcome = OK
        elif rc == FLOCK_BUSY_EXIT:
            result.outcome, result.error = BUSY, "container içinde başka bir Spark aşaması çalışıyor (flock)"
        else:
            result.outcome = FAILED
            hint = {137: "SIGKILL (container durduruldu veya süreç öldürüldü)", 143: "SIGTERM"}.get(rc, "")
            last = next((ln for ln in reversed(tail) if "Error" in ln or "HATA" in ln or "Exception" in ln), "")
            result.error = f"çıkış kodu {rc}{' ' + hint if hint else ''}{': ' + last[:300] if last else ''}"
        return result


def checkpoint_progress(project_root: Path | str) -> dict[str, Any]:
    """Checkpoint başına son offsets/commits batch numarası ve staging kalıntıları (salt okuma)."""
    root = Path(project_root)
    result: dict[str, Any] = {}
    cp_root = root / "checkpoint"
    if cp_root.is_dir():
        for cp in sorted(p for p in cp_root.iterdir() if p.is_dir()):
            def last(sub: str) -> int | None:
                d = cp / sub
                ids = [int(p.name) for p in d.iterdir() if p.name.isdigit()] if d.is_dir() else []
                return max(ids) if ids else None
            offsets, commits = last("offsets"), last("commits")
            result[cp.name] = {"last_offsets": offsets, "last_commit": commits,
                               "uncommitted_batch": offsets is not None and offsets != commits}
    staging = root / "data" / "processed" / "_staging"
    entries = sorted(str(p.relative_to(staging).as_posix()) for p in staging.rglob("*")) if staging.is_dir() else []
    return {"checkpoints": result, "staging_entries": entries[:50]}


# --------------------------------------------------------------------------- runner


class SparkRunner:
    def __init__(self, docker: Any, *, interval_sec: float, stage_timeout_sec: float, logs_dir: Path | str,
                 project_root: Path | str = PROJECT_ROOT, clock: SystemClock | None = None,
                 stages: Sequence[Stage] = STAGES, breaker_threshold: int = BREAKER_THRESHOLD,
                 sleeper: Callable[[float], bool] | None = None, status_writer: Callable[..., Any] = write_status,
                 reset_breakers: Sequence[str] = (), stop_container_on_exit: bool = True,
                 wait_step_sec: float = 1.0) -> None:
        self.docker = docker
        self.interval_sec = interval_sec
        self.stage_timeout_sec = stage_timeout_sec
        self.logs_dir = Path(logs_dir)
        self.project_root = Path(project_root)
        self.clock = clock or SystemClock()
        self.stages = tuple(stages)
        self.breaker_threshold = breaker_threshold
        self.stop_event = threading.Event()
        self.sleeper = sleeper or self.stop_event.wait
        self._status_writer = status_writer
        self.reset_breakers = tuple(reset_breakers)
        self.stop_container_on_exit = stop_container_on_exit
        self.wait_step_sec = wait_step_sec
        self.stop_reason: str | None = None
        self.state = "starting"
        self.started_at: datetime | None = None
        self.jobs = {s.name: JobStatus() for s in self.stages}
        self.breakers = {s.name: {"open": False, "opened_at": None, "reason": None}
                         for s in self.stages if s.layer == "processed"}
        unknown = [n for n in self.reset_breakers if n != "all" and n not in self.breakers]
        if unknown:
            raise ValueError(f"Bilinmeyen devre kesici: {', '.join(unknown)} (geçerli: all, {', '.join(self.breakers)})")
        self.stage_results: dict[str, dict[str, Any]] = {}
        self.active_stage: str | None = None
        self.last_cycle: dict[str, Any] | None = None
        self.last_success_cycle_at: str | None = None
        self.next_cycle_at: datetime | None = None
        self.cycles_total = 0
        self.skipped_cycles_total = 0
        self.slow_cycles_total = 0
        self.started_container = False
        self.docker_state: dict[str, Any] = {}
        self.last_error: str | None = None
        self.write_errors = 0

    # ------------------------------------------------------------------ durum

    def request_stop(self, reason: str) -> None:
        if not self.stop_event.is_set():
            self.stop_reason = reason
            log.info("Durdurma istendi (%s): çalışan aşama bitince durulacak, sonraki aşamalar çalışmayacak", reason)
            self.stop_event.set()

    def restore(self) -> None:
        """Önceki spark.json'dan son başarılı döngüyü, aşama geçmişini ve açık devre kesicileri geri yükler."""
        try:
            previous = read_status(self.logs_dir, COMPONENT_SPARK)
        except (OSError, ValueError) as exc:
            log.warning("Önceki spark.json okunamadı, sıfırdan başlanıyor: %s", exc)
            previous = None
        if previous:
            self.last_success_cycle_at = (previous.get("cycle") or {}).get("last_success_cycle_at")
            for name, data in (previous.get("jobs") or {}).items():
                if name in self.jobs:
                    job = self.jobs[name]
                    job.last_ok_at = parse_utc(data["last_ok_at"]) if data.get("last_ok_at") else None
                    job.consecutive_failures = int(data.get("consecutive_failures") or 0)
                    job.runs_total = int(data.get("runs_total") or 0)
                    job.failures_total = int(data.get("failures_total") or 0)
            for name, data in (previous.get("breakers") or {}).items():
                if name in self.breakers and data.get("open"):
                    self.breakers[name] = {"open": True, "opened_at": data.get("opened_at"), "reason": data.get("reason")}
                    log.error("[%s] Devre kesici açık (önceki çalışmadan): %s. Elle sıfırlamak için "
                              "--reset-breaker %s", name, data.get("reason"), name)
        for name in self.reset_breakers:
            targets = list(self.breakers) if name == "all" else [name]
            for target in targets:
                was_open = self.breakers[target]["open"]
                self.breakers[target] = {"open": False, "opened_at": None, "reason": None}
                self.jobs[target].consecutive_failures = 0
                log.warning("[%s] Devre kesici elle sıfırlandı (önceki durum: %s)", target,
                            "açık" if was_open else "kapalı")

    def write_status(self) -> None:
        extra = {
            "service": {"state": self.state, "started_at": format_utc(self.started_at) if self.started_at else None,
                        "stop_reason": self.stop_reason, "interval_sec": self.interval_sec,
                        "stage_timeout_sec": self.stage_timeout_sec, "stages": [s.name for s in self.stages]},
            "cycle": {"active_stage": self.active_stage, "last_cycle": self.last_cycle,
                      "last_success_cycle_at": self.last_success_cycle_at,
                      "next_cycle_at": format_utc(self.next_cycle_at) if self.next_cycle_at else None,
                      "cycles_total": self.cycles_total, "skipped_cycles_total": self.skipped_cycles_total,
                      "slow_cycles_total": self.slow_cycles_total},
            "stages": self.stage_results,
            "breakers": self.breakers,
            "docker": {**self.docker_state, "started_by_runner": self.started_container},
            "checkpoints": checkpoint_progress(self.project_root),
            "last_error": self.last_error,
        }
        try:
            self._status_writer(self.logs_dir, COMPONENT_SPARK, self.clock.utc_now(), self.jobs, extra)
        except Exception as exc:
            self.write_errors += 1
            log.warning("spark.json yazılamadı (%d. hata): %s: %s", self.write_errors, type(exc).__name__, exc)

    # ------------------------------------------------------------------ çalışma

    def run(self, run_for_sec: float | None = None, max_cycles: int | None = None) -> int:
        self.started_at = self.clock.utc_now()
        start_mono = self.clock.monotonic()
        self.restore()
        self.state = "running"
        log.info("Spark Runner başladı: aralık %g sn, aşama zaman aşımı %g sn, aşamalar %s, devre kesici eşiği %d%s",
                 self.interval_sec, self.stage_timeout_sec, ", ".join(s.name for s in self.stages),
                 self.breaker_threshold, f", {run_for_sec:g} sn sonra duracak" if run_for_sec else "")
        self.write_status()
        slot = self.clock.monotonic()
        deadline = start_mono + run_for_sec if run_for_sec else None
        try:
            while not self._wait_until(slot, deadline):
                self.run_cycle(slot)
                self.cycles_total += 1
                if max_cycles is not None and self.cycles_total >= max_cycles:
                    self.request_stop(f"max_cycles={max_cycles}")
                decision = next_slot(slot, self.interval_sec, self.clock.monotonic())
                if decision.skipped:
                    self.skipped_cycles_total += decision.skipped
                    log.warning("Döngü uzun sürdü; %d döngü atlandı (üst üste çalıştırılmaz)", decision.skipped)
                slot = decision.next_slot
                self.next_cycle_at = self.clock.utc_now() + timedelta(seconds=slot - self.clock.monotonic())
                self.write_status()
        except KeyboardInterrupt:
            self.request_stop("KeyboardInterrupt")
        finally:
            self._shutdown()
        return EXIT_OK

    def _wait_until(self, slot: float, deadline: float | None) -> bool:
        """True: durdurma istendi (veya süre doldu)."""
        while True:
            now = self.clock.monotonic()
            if deadline is not None and now >= deadline:
                self.request_stop("run_for_sec")
            if self.stop_event.is_set():
                return True
            remaining = slot - now
            if remaining <= 0:
                return False
            step = min(remaining, self.wait_step_sec)
            if deadline is not None:
                step = min(step, max(0.0, deadline - now))
            self.sleeper(step)

    def _on_line(self, stage: Stage, line: str) -> None:
        spark_output_log.info("[%s] %s", stage.name, line)

    def _not_run(self, stage: Stage, outcome: str, reason: str) -> StageResult:
        return StageResult(stage.name, outcome, error=reason)

    def run_cycle(self, slot: float) -> dict[str, Any]:
        started_mono = self.clock.monotonic()
        started_at = self.clock.utc_now()
        lag_ms = round(max(0.0, started_mono - slot) * 1000)
        results: list[StageResult] = []
        cycle_outcome = None

        self.docker_state = self.docker.container_state()
        if not self.docker_state.get("running"):
            log.info("Spark container çalışmıyor (%s); mevcut container başlatılıyor",
                     self.docker_state.get("status"))
            ok, out = self.docker.start_container()
            self.docker_state = self.docker.container_state()
            if ok and self.docker_state.get("running"):
                self.started_container = True
                log.info("Spark container başlatıldı (%s)", self.docker_state.get("id"))
            else:
                cycle_outcome = "docker_unavailable"
                self.last_error = f"Spark container başlatılamadı: {out[-300:]}"
                log.error(self.last_error)
        kafka = None
        if cycle_outcome is None:
            kafka = self.docker.kafka_health()
            self.docker_state["kafka_health"] = kafka
            if kafka != "healthy":
                cycle_outcome = "kafka_unhealthy"
                self.last_error = f"Kafka healthy değil ({kafka}); döngü atlandı"
                log.error(self.last_error)

        if cycle_outcome is None:
            blocked: str | None = None
            for stage in self.stages:
                if blocked is not None:
                    results.append(self._not_run(stage, NOT_RUN, blocked))
                    continue
                if self.stop_event.is_set():
                    results.append(self._not_run(stage, NOT_RUN, "stopping"))
                    continue
                if stage.name in self.breakers and self.breakers[stage.name]["open"]:
                    results.append(self._not_run(stage, SKIPPED_BREAKER, "devre kesici açık; elle sıfırlanmalı"))
                    continue
                self.active_stage = stage.name
                self.write_status()
                result = self.docker.run_stage(stage, self.stage_timeout_sec, self._on_line)
                self.active_stage = None
                self._record_stage(stage, result)
                results.append(result)
                if result.outcome == BUSY:
                    blocked = "busy"
                elif result.outcome != OK:
                    blocked = f"önceki aşama başarısız: {stage.name}"
                    self._inspect_after_failure(stage, result)
            outcomes = [r.outcome for r in results]
            if all(o == OK for o in outcomes):
                cycle_outcome = "ok"
            elif BUSY in outcomes:
                cycle_outcome = "busy"
            elif any(o in (FAILED, TIMEOUT) for o in outcomes):
                cycle_outcome = "failed"
            elif any(r.error == "stopping" for r in results):
                cycle_outcome = "stopped"
            else:
                cycle_outcome = "partial"          # yalnızca devre kesici nedeniyle atlanan aşama var

        finished_at = self.clock.utc_now()
        duration_ms = round((self.clock.monotonic() - started_mono) * 1000)
        if cycle_outcome == "ok":
            self.last_success_cycle_at = format_utc(finished_at)
        slow = duration_ms > self.interval_sec * 1000 / 2
        if slow:
            self.slow_cycles_total += 1
            log.warning("Döngü süresi %s, aralığın (%g sn) %%50'sini aştı; aralık değiştirilmedi",
                        fmt_duration(duration_ms / 1000), self.interval_sec)
        self.last_cycle = {"started_at": format_utc(started_at), "finished_at": format_utc(finished_at),
                           "duration_ms": duration_ms, "start_lag_ms": lag_ms, "outcome": cycle_outcome,
                           "over_half_interval": slow, "kafka_health": kafka,
                           "stages": {r.stage: {"outcome": r.outcome, "exit_code": r.exit_code,
                                                "duration_ms": r.duration_ms, "error": r.error} for r in results}}
        line = kv_line({"cycle": self.cycles_total + 1, "outcome": cycle_outcome, "started_at": started_at,
                        "duration_ms": duration_ms, "start_lag_ms": lag_ms,
                        **{r.stage: f"{r.outcome}:{r.duration_ms if r.duration_ms is not None else '-'}ms"
                           for r in results}})
        (log.info if cycle_outcome in ("ok", "partial", "stopped") else log.error)("spark_cycle %s", line)
        self.write_status()
        return self.last_cycle

    def _record_stage(self, stage: Stage, result: StageResult) -> None:
        job = self.jobs[stage.name]
        job.last_started_at, job.last_finished_at = result.started_at, result.finished_at
        job.last_duration_ms = result.duration_ms
        job.runs_total += 1
        for line in result.summary:
            log.info("[%s] %s", stage.name, line[:400])
        if result.outcome == OK:
            if job.consecutive_failures >= FAILURE_WARNING_AT:
                log.info("[%s] %d ardışık hatadan sonra yeniden başarılı", stage.name, job.consecutive_failures)
            job.last_ok, job.last_ok_at, job.consecutive_failures, job.last_error = True, result.finished_at, 0, None
        elif result.outcome == BUSY:
            job.last_error = result.error
            log.warning("[%s] %s; döngü atlandı (hata sayılmaz)", stage.name, result.error)
        else:
            job.last_ok, job.last_error = False, result.error
            job.failures_total += 1
            job.consecutive_failures += 1
            self.last_error = f"{stage.name}: {result.error}"
            log.error("[%s] %s (%d. ardışık hata); sonraki aşamalar bu döngüde çalışmayacak",
                      stage.name, result.error, job.consecutive_failures)
            if stage.name in self.breakers:
                if job.consecutive_failures >= self.breaker_threshold and not self.breakers[stage.name]["open"]:
                    self.breakers[stage.name] = {"open": True, "opened_at": format_utc(result.finished_at),
                                                 "reason": f"{job.consecutive_failures} ardışık hata: {result.error}"}
                    log.critical("[%s] DEVRE KESİCİ AÇILDI: %d ardışık hata. Bu aşama otomatik çalışmayacak; "
                                 "inceleyip `python -m src.scheduler.spark_runner --reset-breaker %s` ile sıfırlayın. "
                                 "Raw aşamalar çalışmaya devam eder.", stage.name, job.consecutive_failures, stage.name)
            elif job.consecutive_failures in (FAILURE_WARNING_AT, FAILURE_ERROR_AT):
                log.error("[%s] %d ardışık hata (raw aşamada devre kesici yok; her döngüde yeniden denenir)",
                          stage.name, job.consecutive_failures)
        self.stage_results[stage.name] = result.to_dict()

    def _inspect_after_failure(self, stage: Stage, result: StageResult) -> None:
        progress = checkpoint_progress(self.project_root)
        uncommitted = {k: v for k, v in progress["checkpoints"].items() if v["uncommitted_batch"]}
        if uncommitted or progress["staging_entries"]:
            log.warning("[%s] Hata sonrası durum: tamamlanmamış batch %s, staging %s. Dosyalara dokunulmadı; "
                        "Spark bir sonraki çalıştırmada checkpoint'ten devam eder.", stage.name,
                        uncommitted or "-", progress["staging_entries"][:5] or "-")
        else:
            log.info("[%s] Hata sonrası checkpoint'ler tutarlı (tamamlanmamış batch yok, staging boş)", stage.name)

    def _shutdown(self) -> None:
        self.state = "stopping"
        self.write_status()
        if self.started_container and self.stop_container_on_exit:
            ok, out = self.docker.stop_container()
            log.info("Runner'ın başlattığı Spark container durduruldu (%s)", "ok" if ok else f"hata: {out}")
        self.docker_state = self.docker.container_state()
        if self.docker_state.get("exit_code_note"):
            log.info("Spark container durumu: %s, çıkış kodu %s (%s)", self.docker_state.get("status"),
                     self.docker_state.get("exit_code"), self.docker_state["exit_code_note"])
        self.state = "stopped"
        self.write_status()
        log.info("Spark Runner durdu (%s); %d döngü, son başarılı döngü %s", self.stop_reason, self.cycles_total,
                 self.last_success_cycle_at or "-")


# --------------------------------------------------------------------------- CLI


def configure_output_log(logs_dir: Path, retention_days: int) -> DailyUtcFileHandler:
    """Spark'ın ham çıktısı ayrı günlük dosyaya (logs/spark_output-YYYYMMDD.log); ana loga yalnızca özet satırları."""
    handler = DailyUtcFileHandler(logs_dir, OUTPUT_LOG_PREFIX, retention_days)
    handler.setFormatter(make_formatter())
    spark_output_log.addHandler(handler)
    spark_output_log.setLevel(logging.INFO)
    spark_output_log.propagate = False
    return handler


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.scheduler.spark_runner",
                                     description="Spark Raw Message Layer ve işlenmiş katman işlerini 300 sn'de bir "
                                                 "sırayla çalıştırır. Ctrl+C ile durur.")
    parser.add_argument("--run-for-sec", type=float, default=None, help="Bu kadar saniye sonra dur.")
    parser.add_argument("--max-cycles", type=int, default=None, help="Bu kadar döngüden sonra dur.")
    parser.add_argument("--reset-breaker", action="append", default=[], metavar="AŞAMA",
                        help="processed_si, processed_ss veya all: açık devre kesiciyi elle sıfırla.")
    parser.add_argument("--keep-container", action="store_true",
                        help="Runner'ın başlattığı Spark container'ını kapanışta durdurma.")
    args = parser.parse_args(argv)
    if (args.run_for_sec is not None and args.run_for_sec <= 0) or (args.max_cycles is not None and args.max_cycles < 1):
        parser.error("--run-for-sec ve --max-cycles pozitif olmalı")
    try:
        settings = load_settings()
        scheduler = load_scheduler_settings()
    except ConfigError as exc:
        print(f"Yapılandırma hatası: {exc}", file=sys.stderr)
        return EXIT_CONFIG

    lock = SingleInstanceLock(settings.logs_dir / LOCK_FILE_NAME)
    try:
        lock.acquire()
    except AlreadyLockedError as exc:
        print(f"Spark Runner başlatılmadı: {exc}", file=sys.stderr)
        return EXIT_ALREADY_RUNNING
    except LockError as exc:
        print(f"Spark Runner başlatılmadı: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    try:
        configure_daily_logging(settings.logs_dir, LOG_PREFIX, scheduler.log_retention_days)
        configure_output_log(settings.logs_dir, scheduler.log_retention_days)
        try:
            runner = SparkRunner(SparkDocker(DockerCli()), interval_sec=scheduler.spark_interval_sec,
                                 stage_timeout_sec=scheduler.spark_step_timeout_sec, logs_dir=settings.logs_dir,
                                 reset_breakers=args.reset_breaker, stop_container_on_exit=not args.keep_container)
        except ValueError as exc:                     # bilinmeyen --reset-breaker adı
            print(f"Yapılandırma hatası: {exc}", file=sys.stderr)
            return EXIT_CONFIG
        _, restore = install_signal_handlers(runner)
        try:
            return runner.run(run_for_sec=args.run_for_sec, max_cycles=args.max_cycles)
        finally:
            restore()
    finally:
        lock.release()


if __name__ == "__main__":
    sys.exit(main())
