from __future__ import annotations

import pytest

from conftest import SETTINGS_YAML
from src.collectors.config_loader import (
    ConfigError,
    SchedulerSettings,
    load_scheduler_settings,
    load_settings,
)

SCHEDULER_YAML = """
scheduler:
  spark_interval_sec: 300
  spark_step_timeout_sec: 900
  si_failure_retry_sec: 900
  kafka_reconnect_sec: 60
  replay_interval_sec: 900
  replay_min_age_sec: 300
  min_free_disk_gb: 20
  log_retention_days: 14
"""

EXPECTED = SchedulerSettings(spark_interval_sec=300, spark_step_timeout_sec=900, si_failure_retry_sec=900,
                             kafka_reconnect_sec=60, replay_interval_sec=900, replay_min_age_sec=300,
                             min_free_disk_gb=20, log_retention_days=14)


@pytest.fixture
def settings_path(tmp_path):
    path = tmp_path / "settings.yaml"
    path.write_text(SETTINGS_YAML + SCHEDULER_YAML, encoding="utf-8")
    return path


def test_project_scheduler_settings_load():
    """Gerçek config/settings.yaml: onaylanan değerler."""
    assert load_scheduler_settings() == EXPECTED


def test_project_existing_settings_unchanged():
    """scheduler bölümü eklenince mevcut ayarlar aynı kalır."""
    settings = load_settings()
    assert (settings.station_status_interval_sec, settings.station_information_interval_sec) == (60, 86400)
    assert (settings.http.connect_timeout_sec, settings.http.read_timeout_sec,
            settings.http.max_attempts, settings.http.backoff_base_sec) == (5, 15, 3, 1)
    assert settings.kafka.delivery_timeout_ms == 30000
    assert settings.quality["stale_after_sec"] == 86400


def test_scheduler_settings_load(settings_path):
    settings = load_scheduler_settings(settings_path)
    assert settings == EXPECTED
    assert settings.min_free_disk_bytes == 20 * 1024**3


def test_fractional_disk_threshold_accepted(settings_path):
    settings_path.write_text(settings_path.read_text(encoding="utf-8").replace(
        "min_free_disk_gb: 20", "min_free_disk_gb: 0.5"), encoding="utf-8")
    assert load_scheduler_settings(settings_path).min_free_disk_bytes == 512 * 1024**2


def test_load_settings_does_not_require_scheduler_section(config_dir):
    """Tek seferlik collector ve replay, scheduler bölümü olmadan da çalışır (davranış değişmez)."""
    assert "scheduler" not in (config_dir / "settings.yaml").read_text(encoding="utf-8")
    load_settings(config_dir / "settings.yaml", project_root=config_dir)
    with pytest.raises(ConfigError, match="zorunlu alan eksik: 'scheduler'"):
        load_scheduler_settings(config_dir / "settings.yaml")


KEYS = ["spark_interval_sec", "spark_step_timeout_sec", "si_failure_retry_sec", "kafka_reconnect_sec",
        "replay_interval_sec", "replay_min_age_sec", "min_free_disk_gb", "log_retention_days"]
VALUES = {"spark_interval_sec": "300", "spark_step_timeout_sec": "900", "si_failure_retry_sec": "900",
          "kafka_reconnect_sec": "60", "replay_interval_sec": "900", "replay_min_age_sec": "300",
          "min_free_disk_gb": "20", "log_retention_days": "14"}


@pytest.mark.parametrize("key", KEYS)
def test_missing_key_rejected(settings_path, key):
    text = settings_path.read_text(encoding="utf-8")
    line = f"  {key}: {VALUES[key]}\n"
    assert line in text
    settings_path.write_text(text.replace(line, ""), encoding="utf-8")
    with pytest.raises(ConfigError, match=f"zorunlu alan eksik: '{key}'"):
        load_scheduler_settings(settings_path)


@pytest.mark.parametrize("key", KEYS)
@pytest.mark.parametrize("bad", ["0", "-5", "beş", "true", "null", "[]"])
def test_invalid_value_rejected(settings_path, key, bad):
    text = settings_path.read_text(encoding="utf-8")
    settings_path.write_text(text.replace(f"  {key}: {VALUES[key]}\n", f"  {key}: {bad}\n"), encoding="utf-8")
    with pytest.raises(ConfigError, match=key):
        load_scheduler_settings(settings_path)


@pytest.mark.parametrize("key", [k for k in KEYS if k != "min_free_disk_gb"])
def test_integer_keys_reject_fractions(settings_path, key):
    text = settings_path.read_text(encoding="utf-8")
    settings_path.write_text(text.replace(f"  {key}: {VALUES[key]}\n", f"  {key}: 2.5\n"), encoding="utf-8")
    with pytest.raises(ConfigError, match=rf"scheduler\.{key}: pozitif tamsayı"):
        load_scheduler_settings(settings_path)


def test_scheduler_section_must_be_mapping(settings_path):
    settings_path.write_text(SETTINGS_YAML + "\nscheduler: [300]\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="scheduler: sözlük"):
        load_scheduler_settings(settings_path)


@pytest.mark.parametrize("retry", ["86400", "90000"])
def test_si_retry_must_be_shorter_than_si_interval(settings_path, retry):
    text = settings_path.read_text(encoding="utf-8")
    settings_path.write_text(text.replace("si_failure_retry_sec: 900", f"si_failure_retry_sec: {retry}"),
                             encoding="utf-8")
    with pytest.raises(ConfigError, match="si_failure_retry_sec .* küçük olmalı"):
        load_scheduler_settings(settings_path)


@pytest.mark.parametrize("min_age", ["30", "10"])
def test_replay_min_age_must_exceed_delivery_timeout(settings_path, min_age):
    text = settings_path.read_text(encoding="utf-8")
    settings_path.write_text(text.replace("replay_min_age_sec: 300", f"replay_min_age_sec: {min_age}"),
                             encoding="utf-8")
    with pytest.raises(ConfigError, match="replay_min_age_sec .* uzun olmalı"):
        load_scheduler_settings(settings_path)


def test_replay_min_age_just_above_delivery_timeout_accepted(settings_path):
    text = settings_path.read_text(encoding="utf-8")
    settings_path.write_text(text.replace("replay_min_age_sec: 300", "replay_min_age_sec: 31"), encoding="utf-8")
    assert load_scheduler_settings(settings_path).replay_min_age_sec == 31
