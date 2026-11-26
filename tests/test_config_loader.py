from __future__ import annotations

import pytest

from src.collectors.config_loader import (
    PROJECT_ROOT,
    ConfigError,
    load_settings,
    load_sources,
)


def test_project_config_loads():
    """Gerçek proje yapılandırması okunur ve değerler dosyalardan gelir."""
    sources = load_sources()
    settings = load_settings()

    assert sources.gbfs_version == "2.3"
    assert [s.system_id for s in sources.sources] == ["citi_bike", "docomo_tokyo", "bicing"]
    assert [s.language for s in sources.sources] == ["en", "ja", "en"]
    citi = sources.sources[0]
    assert citi.feeds["station_information"].startswith("https://gbfs.lyft.com/")
    assert citi.feeds["gbfs"].startswith("https://gbfs.citibikenyc.com/")
    assert "/v2/en/" in sources.sources[2].feeds["station_status"]

    assert settings.http.connect_timeout_sec == 5
    assert settings.http.read_timeout_sec == 15
    assert settings.http.max_attempts == 3
    assert settings.http.backoff_base_sec == 1
    assert settings.station_status_interval_sec == 60
    assert settings.station_information_interval_sec == 86400
    assert settings.quality["stale_after_sec"] == 86400
    assert settings.raw_dir == (PROJECT_ROOT / "data" / "raw").resolve()


def test_all_project_sources_active():
    sources = load_sources()
    assert [s.system_id for s in sources.active_sources] == ["citi_bike", "docomo_tokyo", "bicing"]


def test_active_sources_respect_enabled_flag(config_dir):
    sources = load_sources(config_dir / "sources.yaml")
    assert [s.system_id for s in sources.sources] == ["alpha", "beta", "gamma"]
    assert [s.system_id for s in sources.active_sources] == ["alpha", "gamma"]


def test_fractional_backoff_is_accepted(config_dir):
    path = config_dir / "settings.yaml"
    path.write_text(path.read_text(encoding="utf-8").replace("http_backoff_base_sec: 1", "http_backoff_base_sec: 0.5"),
                    encoding="utf-8")
    assert load_settings(path, project_root=config_dir).http.backoff_base_sec == 0.5


def test_settings_relative_paths_resolved_against_root(config_dir):
    settings = load_settings(config_dir / "settings.yaml", project_root=config_dir)
    assert settings.raw_dir == (config_dir / "data" / "raw").resolve()
    assert settings.logs_dir == (config_dir / "logs").resolve()
    assert settings.http.max_attempts == 3
    assert settings.http.backoff_base_sec == 1
    assert settings.interval_for("station_status") == 60


def test_missing_file_gives_clear_error(tmp_path):
    with pytest.raises(ConfigError, match="bulunamadı"):
        load_sources(tmp_path / "yok.yaml")


def test_invalid_yaml_gives_clear_error(tmp_path):
    path = tmp_path / "sources.yaml"
    path.write_text("sources: [\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="geçerli bir YAML değil"):
        load_sources(path)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("      station_status: https://alpha.test/station_status.json\n", "", "station_status"),
        ("https://alpha.test/station_information.json", "ftp://alpha.test/x", "geçersiz HTTP"),
        ("system_id: gamma", "system_id: alpha", "birden fazla"),
        ("enabled: false", "enabled: hayir", "true veya false"),
        ('gbfs_version: "2.3"\n', "", "gbfs_version"),
    ],
)
def test_invalid_sources_rejected(config_dir, old, new, message):
    path = config_dir / "sources.yaml"
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    with pytest.raises(ConfigError, match=message):
        load_sources(path)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("http_read_timeout_sec: 15", "http_read_timeout_sec: 0", "pozitif"),
        ("http_connect_timeout_sec: 5", "http_connect_timeout_sec: beş", "pozitif"),
        ("  stale_after_sec: 86400\n", "", "stale_after_sec"),
        ("  raw: data/raw\n", "", "raw"),
        # http_max_attempts: pozitif tamsayı olmalı
        ("http_max_attempts: 3", "http_max_attempts: 0", r"http\.http_max_attempts: pozitif tamsayı"),
        ("http_max_attempts: 3", "http_max_attempts: -2", r"http\.http_max_attempts: pozitif tamsayı"),
        ("http_max_attempts: 3", "http_max_attempts: 2.5", r"http\.http_max_attempts: pozitif tamsayı"),
        ("http_max_attempts: 3", "http_max_attempts: üç", r"http\.http_max_attempts: pozitif tamsayı"),
        ("http_max_attempts: 3", "http_max_attempts: true", r"http\.http_max_attempts: pozitif tamsayı"),
        ("  http_max_attempts: 3\n", "", "zorunlu alan eksik: 'http_max_attempts'"),
        # http_backoff_base_sec: pozitif sayı olmalı
        ("http_backoff_base_sec: 1", "http_backoff_base_sec: 0", r"http\.http_backoff_base_sec: pozitif sayı"),
        ("http_backoff_base_sec: 1", "http_backoff_base_sec: -0.5", r"http\.http_backoff_base_sec: pozitif sayı"),
        ("http_backoff_base_sec: 1", "http_backoff_base_sec: bir", r"http\.http_backoff_base_sec: pozitif sayı"),
        ("http_backoff_base_sec: 1", "http_backoff_base_sec: false", r"http\.http_backoff_base_sec: pozitif sayı"),
        ("  http_backoff_base_sec: 1\n", "", "zorunlu alan eksik: 'http_backoff_base_sec'"),
    ],
)
def test_invalid_settings_rejected(config_dir, old, new, message):
    path = config_dir / "settings.yaml"
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    with pytest.raises(ConfigError, match=message):
        load_settings(path, project_root=config_dir)
