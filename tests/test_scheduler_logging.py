from __future__ import annotations

import logging
from datetime import date, datetime, timezone

import pytest

from src.scheduler.logging_setup import (
    DailyUtcFileHandler,
    cleanup_old_logs,
    configure_daily_logging,
    log_file_name,
    make_formatter,
)

TODAY = date(2026, 11, 28)


def touch(directory, name: str, text: str = "x\n"):
    path = directory / name
    path.write_text(text, encoding="utf-8")
    return path


def record(day_utc: datetime, message: str = "mesaj") -> logging.LogRecord:
    rec = logging.LogRecord("gbfs.test", logging.INFO, __file__, 1, message, None, None)
    rec.created = day_utc.timestamp()
    rec.msecs = 0
    return rec


def test_log_file_name():
    assert log_file_name("scheduler", TODAY) == "scheduler-20261128.log"
    with pytest.raises(ValueError, match="Geçersiz log öneki"):
        log_file_name("../x", TODAY)


def test_cleanup_keeps_last_retention_days_including_today(tmp_path):
    kept = [touch(tmp_path, f"scheduler-202611{d:02d}.log") for d in range(15, 29)]   # 15..28 = 14 gün
    old = [touch(tmp_path, "scheduler-20261114.log"), touch(tmp_path, "scheduler-20251231.log")]
    result = cleanup_old_logs(tmp_path, "scheduler", 14, TODAY)
    assert sorted(result.deleted) == sorted(old)
    assert result.failed == []
    assert all(p.exists() for p in kept)
    assert not any(p.exists() for p in old)


def test_cleanup_touches_only_own_prefix_and_pattern(tmp_path):
    others = [
        touch(tmp_path, "collector.log"),
        touch(tmp_path, "replay.log"),
        touch(tmp_path, "spark_runner-20200101.log"),   # başka önek
        touch(tmp_path, "scheduler-20200101.log.bak"),
        touch(tmp_path, "scheduler-2020010.log"),
        touch(tmp_path, "scheduler-20201399.log"),      # geçersiz tarih
        touch(tmp_path, ".gitkeep", ""),
    ]
    (tmp_path / "scheduler-20200102.log").mkdir()       # dizin
    result = cleanup_old_logs(tmp_path, "scheduler", 14, TODAY)
    assert result.deleted == []
    assert all(p.exists() for p in others)
    assert (tmp_path / "scheduler-20200102.log").is_dir()


def test_cleanup_reports_undeletable_file_and_continues(tmp_path, monkeypatch):
    locked = touch(tmp_path, "scheduler-20200101.log")
    other = touch(tmp_path, "scheduler-20200102.log")
    real_unlink = type(locked).unlink

    def unlink(self, *args, **kwargs):
        if self.name == locked.name:
            raise PermissionError(13, "dosya başka süreçte açık (test)")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(type(locked), "unlink", unlink)
    result = cleanup_old_logs(tmp_path, "scheduler", 14, TODAY)
    assert result.deleted == [other]
    assert [p for p, _ in result.failed] == [locked]
    assert locked.exists()


def test_cleanup_missing_directory_and_invalid_retention(tmp_path):
    assert cleanup_old_logs(tmp_path / "yok", "scheduler", 14, TODAY).deleted == []
    for bad in (0, -1, 1.5, True):
        with pytest.raises(ValueError, match="retention_days"):
            cleanup_old_logs(tmp_path, "scheduler", bad, TODAY)


def test_handler_writes_daily_files_by_utc_date(tmp_path):
    handler = DailyUtcFileHandler(tmp_path, "scheduler", 14)
    handler.setFormatter(make_formatter())
    try:
        handler.handle(record(datetime(2026, 11, 27, 23, 59, 59, tzinfo=timezone.utc), "dün"))
        handler.handle(record(datetime(2026, 11, 28, 0, 0, 1, tzinfo=timezone.utc), "bugün"))
        # Başka iş parçacığından geç gelen eski günlü kayıt: açık dosyaya yazılır, eski dosya açılmaz.
        handler.handle(record(datetime(2026, 11, 27, 23, 59, 59, 900000, tzinfo=timezone.utc), "geç"))
    finally:
        handler.close()
    yesterday = (tmp_path / "scheduler-20261127.log").read_text(encoding="utf-8")
    today = (tmp_path / "scheduler-20261128.log").read_text(encoding="utf-8")
    assert "dün" in yesterday and "bugün" not in yesterday
    assert "bugün" in today and "geç" in today
    assert today.startswith("2026-11-28T00:00:01.000Z INFO    gbfs.test: bugün")


def test_handler_appends_to_existing_file_without_renaming(tmp_path):
    existing = touch(tmp_path, "scheduler-20261128.log", "önceki satır\n")
    handler = DailyUtcFileHandler(tmp_path, "scheduler", 14)
    try:
        handler.handle(record(datetime(2026, 11, 28, 10, 0, tzinfo=timezone.utc), "yeni"))
    finally:
        handler.close()
    lines = existing.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "önceki satır" and lines[1].endswith("yeni")
    assert sorted(p.name for p in tmp_path.iterdir()) == ["scheduler-20261128.log"]


def test_handler_cleans_old_files_on_rollover(tmp_path):
    old = touch(tmp_path, "scheduler-20261101.log")
    keep = touch(tmp_path, "scheduler-20261115.log")
    replay = touch(tmp_path, "replay.log")
    handler = DailyUtcFileHandler(tmp_path, "scheduler", 14)
    try:
        handler.handle(record(datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)))   # 07.11'den eskiler silinir
        assert not old.exists() and keep.exists()
        handler.handle(record(datetime(2026, 11, 29, 0, 0, tzinfo=timezone.utc)))   # 16.11'den eskiler
        assert not keep.exists()
    finally:
        handler.close()
    assert replay.read_text(encoding="utf-8") == "x\n"
    assert (tmp_path / "scheduler-20261120.log").exists() and (tmp_path / "scheduler-20261129.log").exists()


def test_handler_rejects_invalid_arguments(tmp_path):
    with pytest.raises(ValueError):
        DailyUtcFileHandler(tmp_path, "Scheduler", 14)
    with pytest.raises(ValueError):
        DailyUtcFileHandler(tmp_path, "scheduler", 0)


def test_configure_daily_logging_is_idempotent(tmp_path):
    root = logging.getLogger("gbfs.test.daily")
    root.propagate = False
    try:
        first = configure_daily_logging(tmp_path, "scheduler", 14, console=False, root=root)
        second = configure_daily_logging(tmp_path, "scheduler", 14, console=False, root=root)
        assert first is second
        assert [h for h in root.handlers if isinstance(h, DailyUtcFileHandler)] == [first]
        root.info("merhaba")
        assert "merhaba" in first.current_path.read_text(encoding="utf-8")
        assert first.current_path.name == log_file_name("scheduler", datetime.now(timezone.utc).date())
    finally:
        for handler in list(root.handlers):
            root.removeHandler(handler)
            handler.close()
