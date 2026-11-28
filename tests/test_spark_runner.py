"""Spark Runner testleri. Docker ve Spark sahtedir; zaman aşımı testlerinden biri gerçek alt süreç kullanır."""

from __future__ import annotations

import json
import logging
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

from src.scheduler import spark_runner as sr
from src.scheduler.locking import SingleInstanceLock
from src.scheduler.spark_runner import (
    BUSY,
    FAILED,
    NOT_RUN,
    OK,
    SKIPPED_BREAKER,
    STAGES,
    TIMEOUT,
    SparkDocker,
    SparkRunner,
    StageResult,
    checkpoint_progress,
)
from src.scheduler.state import read_status

NAMES = [s.name for s in STAGES]


class FakeClock:
    def __init__(self, mono: float = 1000.0) -> None:
        self.mono = mono
        self.start = mono
        self.utc0 = datetime(2026, 11, 28, 14, 0, tzinfo=timezone.utc)

    def monotonic(self) -> float:
        return self.mono

    def utc_now(self) -> datetime:
        return self.utc0 + timedelta(seconds=self.mono - self.start)

    def advance(self, seconds: float) -> None:
        self.mono += seconds


class FakeDocker:
    """Runner'ın gördüğü Docker arayüzü. script: aşama adı -> [(sonuç, süre sn), ...] (son öğe tekrarlanır)."""

    def __init__(self, clock: FakeClock, script=None, running=True, kafka="healthy", start_ok=True, on_stage=None):
        self.clock = clock
        self.script = {k: list(v) for k, v in (script or {}).items()}
        self.running = running
        self.kafka = kafka
        self.start_ok = start_ok
        self.on_stage = on_stage
        self.calls: list[str] = []
        self.stage_starts: list[tuple[str, float]] = []

    def container_state(self):
        if self.running:
            return {"exists": True, "running": True, "status": "running", "exit_code": 0, "id": "ecb12c8717ba"}
        return {"exists": True, "running": False, "status": "exited", "exit_code": 137, "id": "ecb12c8717ba",
                "exit_code_note": sr.CONTAINER_STOP_EXIT_NOTE}

    def kafka_health(self):
        return self.kafka

    def start_container(self):
        self.calls.append("start")
        if self.start_ok:
            self.running = True
        return self.start_ok, "" if self.start_ok else "Cannot connect to the Docker daemon"

    def stop_container(self):
        self.calls.append("stop")
        self.running = False
        return True, ""

    def run_stage(self, stage, timeout_sec, on_line=lambda s, l: None):
        self.calls.append(stage.name)
        self.stage_starts.append((stage.name, self.clock.monotonic()))
        items = self.script.get(stage.name, [(OK, 10)])
        outcome, duration = items.pop(0) if len(items) > 1 else items[0]
        started = self.clock.utc_now()
        if self.on_stage:
            self.on_stage(stage)
        self.clock.advance(duration)
        code = {OK: 0, BUSY: 75, TIMEOUT: None}.get(outcome, 1)
        return StageResult(stage.name, outcome, exit_code=code, started_at=started, finished_at=self.clock.utc_now(),
                           duration_ms=int(duration * 1000), summary=[f"[raw_messages] gbfs.x: {outcome}"],
                           error=None if outcome == OK else f"{outcome} (test)")


def make_runner(tmp_path, docker, clock, **kwargs):
    def sleeper(seconds):
        clock.advance(seconds)
        return runner.stop_event.is_set()

    runner = SparkRunner(docker, interval_sec=300, stage_timeout_sec=900, logs_dir=tmp_path / "logs",
                         project_root=tmp_path, clock=clock, sleeper=sleeper, **kwargs)
    return runner


def run(tmp_path, cycles, **docker_kwargs):
    clock = FakeClock()
    docker = FakeDocker(clock, **docker_kwargs)
    runner = make_runner(tmp_path, docker, clock)
    assert runner.run(max_cycles=cycles) == 0
    return runner, docker, clock


# --------------------------------------------------------------------------- sıra ve hata


def test_four_stages_run_in_order(tmp_path):
    runner, docker, _ = run(tmp_path, 1)
    assert docker.calls == NAMES
    assert runner.last_cycle["outcome"] == "ok"
    assert runner.last_success_cycle_at is not None
    status = read_status(tmp_path / "logs", "spark")
    assert status["service"]["state"] == "stopped"
    assert [s for s in status["cycle"]["last_cycle"]["stages"]] == NAMES
    assert all(status["jobs"][n]["last_ok"] is True for n in NAMES)


@pytest.mark.parametrize("failing", NAMES)
def test_failed_stage_blocks_following_stages(tmp_path, failing):
    runner, docker, _ = run(tmp_path, 1, script={failing: [(FAILED, 5)]})
    index = NAMES.index(failing)
    assert docker.calls == NAMES[:index + 1]
    stages = runner.last_cycle["stages"]
    assert stages[failing]["outcome"] == FAILED
    assert all(stages[n]["outcome"] == NOT_RUN for n in NAMES[index + 1:])
    assert runner.last_cycle["outcome"] == "failed" and runner.last_success_cycle_at is None
    assert runner.jobs[failing].consecutive_failures == 1


def test_next_cycle_retries_from_first_stage(tmp_path):
    runner, docker, _ = run(tmp_path, 2, script={"raw_ss": [(FAILED, 5), (OK, 5)]})
    assert docker.calls == ["raw_si", "raw_ss"] + NAMES
    assert runner.last_cycle["outcome"] == "ok" and runner.jobs["raw_ss"].consecutive_failures == 0


def test_timeout_counts_as_failure_and_blocks(tmp_path):
    runner, docker, _ = run(tmp_path, 1, script={"processed_si": [(TIMEOUT, 900)]})
    assert docker.calls == NAMES[:3]
    assert runner.last_cycle["stages"]["processed_si"]["outcome"] == TIMEOUT
    assert runner.last_cycle["stages"]["processed_ss"]["outcome"] == NOT_RUN
    assert runner.jobs["processed_si"].consecutive_failures == 1


def test_busy_is_not_a_failure(tmp_path):
    runner, docker, _ = run(tmp_path, 1, script={"raw_si": [(BUSY, 1)]})
    assert docker.calls == ["raw_si"]
    assert runner.last_cycle["outcome"] == "busy"
    assert runner.jobs["raw_si"].consecutive_failures == 0 and runner.jobs["raw_si"].failures_total == 0


def test_kafka_unhealthy_skips_cycle(tmp_path):
    runner, docker, _ = run(tmp_path, 1, kafka="unhealthy")
    assert docker.calls == []
    assert runner.last_cycle["outcome"] == "kafka_unhealthy"
    assert "Kafka healthy değil" in read_status(tmp_path / "logs", "spark")["last_error"]


# --------------------------------------------------------------------------- zamanlama


def test_cycles_every_300_seconds_fixed_rate(tmp_path):
    _, docker, _ = run(tmp_path, 3)
    starts = [t for name, t in docker.stage_starts if name == "raw_si"]
    assert starts == [1000.0, 1300.0, 1600.0]                 # her döngü 40 sn sürse de kayma yok


def test_long_cycle_skips_missed_cycles(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger="gbfs.spark_runner"):
        runner, docker, _ = run(tmp_path, 2, script={"raw_si": [(OK, 700), (OK, 10)]})
    starts = [t for name, t in docker.stage_starts if name == "raw_si"]
    assert starts == [1000.0, 1900.0]                         # 1300 ve 1600 atlandı, üst üste çalışmadı
    assert runner.skipped_cycles_total == 2
    assert any("2 döngü atlandı" in r.getMessage() for r in caplog.records)


def test_cycle_over_half_interval_is_reported_not_changed(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger="gbfs.spark_runner"):
        runner, _, _ = run(tmp_path, 1, script={"raw_si": [(OK, 151)]})
    assert runner.last_cycle["over_half_interval"] is True and runner.slow_cycles_total == 1
    assert runner.interval_sec == 300
    assert any("%50" in r.getMessage() for r in caplog.records)


# --------------------------------------------------------------------------- devre kesici


def test_breaker_opens_after_three_processed_failures(tmp_path, caplog):
    with caplog.at_level(logging.CRITICAL, logger="gbfs.spark_runner"):
        runner, docker, _ = run(tmp_path, 5, script={"processed_si": [(FAILED, 5)]})
    per_cycle = [docker.calls[i:i + 3] for i in range(0, 9, 3)]
    assert per_cycle == [["raw_si", "raw_ss", "processed_si"]] * 3       # 3 döngü: processed_ss çalışmadı
    assert docker.calls[9:] == ["raw_si", "raw_ss", "processed_ss"] * 2  # açık: processed_si atlanır, ss çalışır
    assert runner.breakers["processed_si"]["open"] is True
    assert runner.breakers["processed_ss"]["open"] is False
    assert runner.last_cycle["stages"]["processed_si"]["outcome"] == SKIPPED_BREAKER
    assert runner.last_cycle["outcome"] == "partial"
    assert docker.calls.count("processed_si") == 3                      # 3. hatadan sonra otomatik çalışmadı
    assert any("DEVRE KESİCİ AÇILDI" in r.getMessage() for r in caplog.records)
    status = read_status(tmp_path / "logs", "spark")
    assert status["breakers"]["processed_si"]["open"] is True


def test_raw_failures_never_open_breaker(tmp_path):
    runner, docker, _ = run(tmp_path, 5, script={"raw_si": [(FAILED, 5)]})
    assert docker.calls == ["raw_si"] * 5                                 # her döngüde yeniden denenir
    assert runner.jobs["raw_si"].consecutive_failures == 5
    assert not any(b["open"] for b in runner.breakers.values())


def test_breaker_persists_across_restart_until_manual_reset(tmp_path):
    run(tmp_path, 3, script={"processed_ss": [(FAILED, 5)]})
    clock = FakeClock()
    docker = FakeDocker(clock)
    restarted = make_runner(tmp_path, docker, clock)
    restarted.run(max_cycles=1)
    assert "processed_ss" not in docker.calls and restarted.breakers["processed_ss"]["open"]
    clock2 = FakeClock()
    docker2 = FakeDocker(clock2)
    reset = make_runner(tmp_path, docker2, clock2, reset_breakers=["processed_ss"])
    reset.run(max_cycles=1)
    assert docker2.calls == NAMES and not reset.breakers["processed_ss"]["open"]
    assert reset.jobs["processed_ss"].consecutive_failures == 0


def test_unknown_breaker_name_rejected(tmp_path):
    clock = FakeClock()
    with pytest.raises(ValueError, match="Bilinmeyen devre kesici"):
        make_runner(tmp_path, FakeDocker(clock), clock, reset_breakers=["raw_si"])


def test_last_success_survives_restart(tmp_path):
    first, _, _ = run(tmp_path, 1)
    clock = FakeClock()
    second = make_runner(tmp_path, FakeDocker(clock, kafka="unhealthy"), clock)
    second.run(max_cycles=1)
    assert second.last_success_cycle_at == first.last_success_cycle_at
    assert read_status(tmp_path / "logs", "spark")["cycle"]["last_success_cycle_at"] == first.last_success_cycle_at


# --------------------------------------------------------------------------- container ve kapanış


def test_runner_starts_stopped_container_and_stops_it_on_exit(tmp_path):
    runner, docker, _ = run(tmp_path, 1, running=False)
    assert docker.calls == ["start", *NAMES, "stop"]
    status = read_status(tmp_path / "logs", "spark")
    assert status["docker"]["started_by_runner"] is True
    assert status["docker"]["exit_code"] == 137 and "beklenen" in status["docker"]["exit_code_note"]
    assert status["last_error"] is None                                 # 137, aşama hatası sayılmadı
    assert all(status["jobs"][n]["last_ok"] for n in NAMES)


def test_runner_does_not_stop_container_it_did_not_start(tmp_path):
    _, docker, _ = run(tmp_path, 1, running=True)
    assert "start" not in docker.calls and "stop" not in docker.calls


def test_keep_container_option(tmp_path):
    clock = FakeClock()
    docker = FakeDocker(clock, running=False)
    make_runner(tmp_path, docker, clock, stop_container_on_exit=False).run(max_cycles=1)
    assert docker.calls[0] == "start" and "stop" not in docker.calls


def test_container_start_failure_skips_cycle(tmp_path):
    runner, docker, _ = run(tmp_path, 1, running=False, start_ok=False)
    assert docker.calls == ["start"]
    assert runner.last_cycle["outcome"] == "docker_unavailable"


def test_stop_during_stage_finishes_it_and_skips_rest(tmp_path):
    clock = FakeClock()
    holder = {}

    def on_stage(stage):
        if stage.name == "raw_ss":
            holder["runner"].request_stop("SIGINT")

    docker = FakeDocker(clock, on_stage=on_stage)
    runner = make_runner(tmp_path, docker, clock)
    holder["runner"] = runner
    runner.run()
    assert docker.calls == ["raw_si", "raw_ss"]                          # raw_ss yarıda kesilmedi
    stages = runner.last_cycle["stages"]
    assert stages["raw_ss"]["outcome"] == OK
    assert stages["processed_si"]["outcome"] == NOT_RUN and stages["processed_si"]["error"] == "stopping"
    assert runner.last_cycle["outcome"] == "stopped" and runner.stop_reason == "SIGINT"
    assert read_status(tmp_path / "logs", "spark")["service"]["state"] == "stopped"


def test_ctrl_c_handler_requests_stop(tmp_path):
    clock = FakeClock()
    runner = make_runner(tmp_path, FakeDocker(clock), clock)
    names = [s for s in ("SIGINT", "SIGTERM", "SIGBREAK") if hasattr(signal, s)]
    before = {s: signal.getsignal(getattr(signal, s)) for s in names}
    exits = []
    handler, restore = sr.install_signal_handlers(runner, force_exit=exits.append, platform="win32",
                                                  enable_ctrl_c=lambda: True)
    try:
        handler(signal.SIGINT, None)
        assert runner.stop_event.is_set() and runner.stop_reason == "SIGINT"
        handler(signal.SIGINT, None)
        assert exits == [130]
    finally:
        restore()
        for s, h in before.items():
            signal.signal(getattr(signal, s), h)


def test_run_for_sec_stops(tmp_path):
    clock = FakeClock()
    runner = make_runner(tmp_path, FakeDocker(clock), clock)
    runner.run(run_for_sec=650)
    assert runner.cycles_total == 3 and runner.stop_reason == "run_for_sec"     # 1000, 1300, 1600


# --------------------------------------------------------------------------- status


def test_status_written_atomically_to_separate_file(tmp_path, monkeypatch):
    from src.scheduler import state
    calls = []
    real = state.write_json_atomic
    monkeypatch.setattr(state, "write_json_atomic", lambda path, doc, **kw: calls.append(path) or real(path, doc, **kw))
    run(tmp_path, 1)
    assert calls and all(p == tmp_path / "logs" / "status" / "spark.json" for p in calls)
    assert sorted(p.name for p in (tmp_path / "logs" / "status").iterdir()) == ["spark.json"]   # collector.json yok
    status = json.loads((tmp_path / "logs" / "status" / "spark.json").read_text(encoding="utf-8"))
    assert status["component"] == "spark"
    for key in ("service", "cycle", "stages", "breakers", "docker", "checkpoints", "last_error"):
        assert key in status
    for key in ("active_stage", "last_cycle", "last_success_cycle_at", "next_cycle_at"):
        assert key in status["cycle"]
    assert status["stages"]["raw_si"]["duration_ms"] == 10000
    assert status["jobs"]["raw_si"]["consecutive_failures"] == 0


def test_active_stage_is_visible_in_status_while_running(tmp_path):
    clock = FakeClock()
    seen = []
    holder = {}

    def on_stage(stage):
        seen.append(read_status(tmp_path / "logs", "spark")["cycle"]["active_stage"])

    docker = FakeDocker(clock, on_stage=on_stage)
    holder["r"] = make_runner(tmp_path, docker, clock)
    holder["r"].run(max_cycles=1)
    assert seen == NAMES


# --------------------------------------------------------------------------- SparkDocker (sahte CLI)


class FakeProc:
    """Sahte docker exec istemcisi. exit_after: kaç wait çağrısından sonra çıkacağı (None: sinyal bekler)."""

    def __init__(self, rc=0, lines=(), exit_after=0, clock=None):
        self.rc = rc
        self.stdout = iter([(ln + "\n").encode() for ln in lines])
        self.exit_after = exit_after
        self.waits = 0
        self.clock = clock
        self.killed = False

    def wait(self, timeout=None):
        if self.exit_after is not None and self.waits >= self.exit_after:
            return self.rc
        self.waits += 1
        if self.clock is not None and timeout:
            self.clock.advance(timeout)
        raise subprocess.TimeoutExpired("docker", timeout)

    def kill(self):
        self.killed = True
        self.exit_after, self.rc = 0, 1


class FakeCli:
    def __init__(self, proc=None, run_results=None, on_run=None):
        self.proc = proc
        self.run_results = run_results or {}
        self.on_run = on_run
        self.commands: list[list[str]] = []

    def run(self, args, timeout=60):
        self.commands.append(list(args))
        if self.on_run:
            result = self.on_run(list(args))
            if result is not None:
                return result
        for key, value in self.run_results.items():
            if key in " ".join(args):
                return value
        return 0, ""

    def popen(self, args):
        self.commands.append(list(args))
        return self.proc


def docker_with(cli, clock=None, **kwargs):
    clock = clock or FakeClock()
    return SparkDocker(cli, monotonic=clock.monotonic, utc_now=clock.utc_now, poll_sec=0.5, **kwargs), clock


def test_stage_commands_match_live_8_5_commands():
    docker, _ = docker_with(FakeCli())
    prefix = ["compose", "-f", "docker-compose.spark.yml", "exec", "-T", "spark",
              "flock", "-n", "-E", "75", "/tmp/gbfs-spark-runner.lock", "/opt/spark/bin/spark-submit"]
    pkg = ["--packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"]
    proc = "/opt/gbfs/src/processors"
    assert [docker.stage_command(s) for s in STAGES] == [
        prefix + pkg + [f"{proc}/raw_messages.py", "--feeds", "station_information"],
        prefix + pkg + [f"{proc}/raw_messages.py", "--feeds", "station_status"],
        prefix + [f"{proc}/station_information.py"],
        prefix + [f"{proc}/station_status.py"],
    ]
    markers = [s.marker for s in STAGES]
    assert len(set(markers)) == 4
    assert not any(m in other for m in markers for other in markers if m != other)   # bir işaret diğerini yakalamaz


@pytest.mark.parametrize(("rc", "outcome", "hint"), [(0, OK, None), (1, FAILED, "çıkış kodu 1"),
                                                     (75, BUSY, "flock"), (137, FAILED, "SIGKILL")])
def test_exit_code_mapping(rc, outcome, hint):
    lines = ["Ivy resolve ...", "[raw_messages] gbfs.station_status.raw: OK | yeni mesaj 3", "son"]
    docker, _ = docker_with(FakeCli(FakeProc(rc, lines)))
    result = docker.run_stage(STAGES[1], 900)
    assert result.outcome == outcome and result.exit_code == rc
    assert result.summary == ["[raw_messages] gbfs.station_status.raw: OK | yeni mesaj 3"]
    if hint:
        assert hint in result.error


def test_output_lines_forwarded():
    seen = []
    docker, _ = docker_with(FakeCli(FakeProc(0, ["a", "b"])))
    docker.run_stage(STAGES[2], 900, on_line=lambda stage, line: seen.append((stage.name, line)))
    assert seen == [("processed_si", "a"), ("processed_si", "b")]


def test_timeout_terminates_inside_container_with_term():
    clock = FakeClock()
    proc = FakeProc(exit_after=None, clock=clock)

    def on_run(args):
        if "pkill" in args and "-TERM" in args:
            proc.exit_after, proc.rc = 0, 143          # container içindeki süreç TERM ile kapanır
            return 0, ""
        if "pgrep" in args:
            return 1, ""                              # artık yok
        return None

    cli = FakeCli(proc, on_run=on_run)
    docker, _ = docker_with(cli, clock)
    result = docker.run_stage(STAGES[3], 900)
    assert result.outcome == TIMEOUT and result.exit_code == 143
    assert result.termination == {"term_found": True, "alive_after": False}
    pkills = [c for c in cli.commands if "pkill" in c]
    assert pkills == [["exec", "gbfs-spark-spark-1", "pkill", "-TERM", "-f", STAGES[3].marker]]
    assert not proc.killed


def test_timeout_escalates_to_kill_then_client_kill():
    clock = FakeClock()
    proc = FakeProc(exit_after=None, clock=clock)
    cli = FakeCli(proc, run_results={"pgrep": (0, "123")})   # hiçbir sinyal işe yaramıyor
    docker, _ = docker_with(cli, clock)
    result = docker.run_stage(STAGES[0], 900)
    assert result.outcome == TIMEOUT
    assert [c[3] for c in cli.commands if "pkill" in c] == ["-TERM", "-KILL"]
    assert result.termination["client_killed"] is True and result.termination["alive_after"] is True
    assert proc.killed


def test_timeout_with_real_subprocess():
    """Gerçek bir alt süreç 'docker exec istemcisi' yerine geçer; container içi pkill onu sonlandırır."""
    real = subprocess.Popen([sys.executable, "-c", "import time; print('[station_status] batch 0: test', "
                            "flush=True); time.sleep(60)"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def on_run(args):
        if "pkill" in args:
            real.terminate()
            return 0, ""
        if "pgrep" in args:
            return (1, "") if real.poll() is not None else (0, str(real.pid))
        return None

    docker = SparkDocker(FakeCli(real, on_run=on_run), term_grace_sec=5, kill_grace_sec=2, poll_sec=0.1)
    started = time.monotonic()
    result = docker.run_stage(STAGES[3], timeout_sec=1.0)
    assert result.outcome == TIMEOUT
    assert time.monotonic() - started < 10
    assert real.poll() is not None
    assert result.summary == ["[station_status] batch 0: test"]
    assert result.termination["alive_after"] is False


def test_container_state_parsing():
    docker, _ = docker_with(FakeCli(run_results={"inspect": (0, "false|exited|137|ecb12c8717ba9999")}))
    state = docker.container_state()
    assert state == {"exists": True, "running": False, "status": "exited", "exit_code": 137, "id": "ecb12c8717ba",
                     "exit_code_note": sr.CONTAINER_STOP_EXIT_NOTE}
    running, _ = docker_with(FakeCli(run_results={"inspect": (0, "true|running|0|ecb12c8717ba")}))
    assert running.container_state()["running"] is True and "exit_code_note" not in running.container_state()
    missing, _ = docker_with(FakeCli(run_results={"inspect": (1, "Error: No such object")}))
    assert missing.container_state()["exists"] is False


def test_start_and_stop_use_existing_container_only():
    cli = FakeCli()
    docker, _ = docker_with(cli)
    docker.start_container()
    docker.stop_container()
    assert cli.commands == [["compose", "-f", "docker-compose.spark.yml", "up", "-d", "--no-recreate", "--pull", "never"],
                            ["compose", "-f", "docker-compose.spark.yml", "stop", "spark"]]


def test_no_destructive_docker_commands_anywhere(tmp_path):
    """Runner + SparkDocker bir tam döngüde ve kapanışta hiçbir silme/sıfırlama komutu üretmez."""
    clock = FakeClock()
    cli = FakeCli(FakeProc(0, []), run_results={"inspect -f {{.State.Running}}": (0, "false|exited|137|x"),
                                                "Health": (0, "healthy")})
    started = {"n": 0}

    def on_run(args):
        if args[:2] == ["compose", "-f"] and "up" in args:
            started["n"] += 1
            cli.run_results["inspect -f {{.State.Running}}"] = (0, "true|running|0|x")
        return None

    cli.on_run = on_run
    docker = SparkDocker(cli, monotonic=clock.monotonic, utc_now=clock.utc_now)
    runner = make_runner(tmp_path, docker, clock)
    procs = iter([FakeProc(0, []) for _ in range(4)])
    cli.popen = lambda args: (cli.commands.append(list(args)), next(procs))[1]
    runner.run(max_cycles=1)
    flat = [" ".join(c) for c in cli.commands]
    for word in ("rm ", " down", " -v", "prune", "volume", "checkpoint", "--force-recreate", "pull always"):
        assert not any(word in c for c in flat), (word, flat)
    assert started["n"] == 1 and any(c.endswith("stop spark") for c in flat)


# --------------------------------------------------------------------------- checkpoint inceleme


def test_checkpoint_progress_detects_uncommitted_batch_without_modifying(tmp_path):
    cp = tmp_path / "checkpoint" / "station_status"
    for sub, ids in (("offsets", [0, 1, 2]), ("commits", [0, 1])):
        (cp / sub).mkdir(parents=True)
        for i in ids:
            (cp / sub / str(i)).write_text("v1", encoding="utf-8")
        (cp / sub / f".{ids[-1]}.crc").write_text("x", encoding="utf-8")
    staging = tmp_path / "data" / "processed" / "_staging" / "station_status" / "batch-000002"
    staging.mkdir(parents=True)
    before = sorted((p, p.stat().st_mtime_ns) for p in tmp_path.rglob("*"))
    progress = checkpoint_progress(tmp_path)
    assert progress["checkpoints"]["station_status"] == {"last_offsets": 2, "last_commit": 1, "uncommitted_batch": True}
    assert progress["staging_entries"] == ["station_status", "station_status/batch-000002"]
    assert sorted((p, p.stat().st_mtime_ns) for p in tmp_path.rglob("*")) == before


def test_project_checkpoints_are_consistent_and_untouched():
    from src.collectors.config_loader import PROJECT_ROOT
    root = PROJECT_ROOT
    if not (root / "checkpoint").is_dir():
        pytest.skip("checkpoint yok")
    before = sorted((p, p.stat().st_size, p.stat().st_mtime_ns) for p in (root / "checkpoint").rglob("*"))
    progress = checkpoint_progress(root)
    assert progress["checkpoints"] and not any(v["uncommitted_batch"] for v in progress["checkpoints"].values())
    assert sorted((p, p.stat().st_size, p.stat().st_mtime_ns) for p in (root / "checkpoint").rglob("*")) == before


# --------------------------------------------------------------------------- CLI


@pytest.fixture
def cli_config(config_dir, tmp_path, monkeypatch):
    from conftest import SETTINGS_YAML
    from src.collectors import config_loader
    from test_scheduler_settings import SCHEDULER_YAML
    (config_dir / "settings.yaml").write_text(SETTINGS_YAML + SCHEDULER_YAML, encoding="utf-8")
    root = tmp_path / "proje"
    monkeypatch.setattr(sr, "load_settings",
                        lambda: config_loader.load_settings(config_dir / "settings.yaml", project_root=root))
    monkeypatch.setattr(sr, "load_scheduler_settings",
                        lambda: config_loader.load_scheduler_settings(config_dir / "settings.yaml"))
    return root


def test_second_runner_instance_refused(cli_config, capsys):
    logs = cli_config / "logs"
    with SingleInstanceLock(logs / sr.LOCK_FILE_NAME):
        assert sr.main(["--max-cycles", "1"]) == sr.EXIT_ALREADY_RUNNING
    assert "Başka bir örnek çalışıyor" in capsys.readouterr().err
    assert sorted(p.name for p in logs.iterdir()) == [sr.LOCK_FILE_NAME]


def test_runner_lock_is_separate_from_collector_lock(cli_config):
    from src.scheduler import collector_service as cs
    assert sr.LOCK_FILE_NAME != cs.LOCK_FILE_NAME
    logs = cli_config / "logs"
    with SingleInstanceLock(logs / cs.LOCK_FILE_NAME):        # collector servisi çalışıyor gibi
        with SingleInstanceLock(logs / sr.LOCK_FILE_NAME):    # runner kilidi yine alınabilir
            pass


def test_unknown_reset_breaker_exits_2(cli_config, capsys, monkeypatch):
    root_logger = logging.getLogger()
    before = list(root_logger.handlers)
    try:
        assert sr.main(["--reset-breaker", "raw_si"]) == sr.EXIT_CONFIG
    finally:
        for h in list(root_logger.handlers):
            if h not in before:
                root_logger.removeHandler(h)
                h.close()
        for h in list(sr.spark_output_log.handlers):
            sr.spark_output_log.removeHandler(h)
            h.close()
    assert "Bilinmeyen devre kesici" in capsys.readouterr().err


def test_docker_cli_isolates_children_from_console_signals():
    flags = sr.DockerCli._flags()
    if sys.platform == "win32":
        assert flags["creationflags"] & subprocess.CREATE_NEW_PROCESS_GROUP
        assert flags["creationflags"] & subprocess.CREATE_NO_WINDOW
    else:
        assert flags == {"start_new_session": True}
