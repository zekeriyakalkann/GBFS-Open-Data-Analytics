"""Ortak test yardımcıları. Birim testleri gerçek GBFS API'lerine bağlanmaz."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
import requests

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "integration: gerçek GBFS API'lerine bağlanır; GBFS_RUN_INTEGRATION=1 ile çalışır"
    )


def make_response(status: int = 200, body: bytes | str | dict = b"", headers: dict | None = None,
                  url: str = "https://example.test/feed.json") -> requests.Response:
    response = requests.Response()
    response.status_code = status
    if isinstance(body, dict):
        body = json.dumps(body)
    response._content = body.encode("utf-8") if isinstance(body, str) else body
    response.headers.update(headers or {})
    response.url = url
    return response


def gbfs_body(stations: list | None = None, last_updated: int = 1795714723, ttl: int = 60,
              version: str = "2.3") -> bytes:
    """Sunucudan gelmiş gibi, bilerek alışılmadık biçimlendirilmiş bir GBFS gövdesi."""
    payload = {"last_updated": last_updated, "ttl": ttl, "version": version,
               "data": {"stations": stations if stations is not None else [{"station_id": "1"}]}}
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8") + b"\n"


class FakeSession:
    """URL başına sırayla dönülecek yanıt veya istisna listesi tutar; çağrıları kaydeder."""

    def __init__(self, routes: dict[str, list]) -> None:
        self.routes = {url: list(items) for url, items in routes.items()}
        self.calls: list[tuple[str, object]] = []

    def get(self, url, timeout=None):
        self.calls.append((url, timeout))
        items = self.routes.get(url)
        if not items:
            raise requests.exceptions.ConnectionError(f"test: rota yok: {url}")
        item = items.pop(0) if len(items) > 1 else items[0]
        if isinstance(item, BaseException):
            raise item
        return item

    def close(self) -> None:
        pass


class FixedClock:
    def __init__(self, start: datetime | None = None) -> None:
        self.current = start or datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.current


SOURCES_YAML = """
gbfs_version: "2.3"
sources:
  - system_id: alpha
    name: Alpha Bike
    timezone: America/New_York
    language: en
    feeds:
      gbfs: https://alpha.test/gbfs.json
      station_information: https://alpha.test/station_information.json
      station_status: https://alpha.test/station_status.json
  - system_id: beta
    name: Beta Bike
    timezone: Asia/Tokyo
    language: ja
    enabled: false
    feeds:
      station_information: https://beta.test/station_information.json
      station_status: https://beta.test/station_status.json
  - system_id: gamma
    name: Gamma Bike
    timezone: Europe/Madrid
    language: en
    feeds:
      station_information: https://gamma.test/v2/en/station_information
      station_status: https://gamma.test/v2/en/station_status
"""

SETTINGS_YAML = """
collection:
  station_status_interval_sec: 60
  station_information_interval_sec: 86400
http:
  http_connect_timeout_sec: 5
  http_read_timeout_sec: 15
  http_max_attempts: 3
  http_backoff_base_sec: 1
kafka:
  topics:
    station_information: test.station_information.raw
    station_status: test.station_status.raw
  topic_partitions: 1
  topic_replication_factor: 1
  topic_retention_ms: 604800000
  admin_timeout_sec: 10
  acks: all
  enable_idempotence: true
  compression_type: gzip
  message_max_bytes: 5242880
  delivery_timeout_ms: 30000
quality:
  min_valid_epoch: 946684800
  future_tolerance_sec: 300
  stale_after_sec: 86400
  known_station_exceptions: []
paths:
  raw: data/raw
  logs: logs
"""


@pytest.fixture
def config_dir(tmp_path: Path) -> Path:
    (tmp_path / "sources.yaml").write_text(SOURCES_YAML, encoding="utf-8")
    (tmp_path / "settings.yaml").write_text(SETTINGS_YAML, encoding="utf-8")
    return tmp_path
