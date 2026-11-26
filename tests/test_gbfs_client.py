from __future__ import annotations

import pytest
import requests

from conftest import FakeSession, FixedClock, gbfs_body, make_response
from src.collectors.config_loader import load_settings
from src.collectors.gbfs_client import GBFSClient

URL = "https://feed.test/station_status.json"


def make_client(routes, max_attempts=3):
    sleeps: list[float] = []
    session = FakeSession(routes)
    client = GBFSClient(5, 15, max_attempts=max_attempts, backoff_base_sec=1.0,
                        session=session, sleep=sleeps.append, clock=FixedClock())
    return client, session, sleeps


def test_success_returns_original_bytes_and_uses_config_timeouts():
    body = gbfs_body()
    client, session, sleeps = make_client({URL: [make_response(200, body)]})

    result = client.fetch(URL, data_list_key="stations")

    assert result.ok and result.http_status == 200 and result.attempts == 1
    assert result.content == body  # bayt bayt aynı
    assert result.payload["data"]["stations"] == [{"station_id": "1"}]
    assert result.error_message is None
    assert session.calls == [(URL, (5, 15))]
    assert sleeps == []


def test_http_404_is_not_retried():
    client, session, sleeps = make_client({URL: [make_response(404, "not found")]})
    result = client.fetch(URL)
    assert not result.ok and result.http_status == 404 and result.attempts == 1
    assert result.error_message == "http_error: HTTP 404"
    assert result.content is None
    assert len(session.calls) == 1 and sleeps == []


def test_http_500_is_not_retried():
    client, session, _ = make_client({URL: [make_response(500, "oops")]})
    result = client.fetch(URL)
    assert not result.ok and result.attempts == 1 and len(session.calls) == 1


def test_http_503_then_success_is_retried_with_backoff():
    client, session, sleeps = make_client({URL: [make_response(503, ""), make_response(200, gbfs_body())]})
    result = client.fetch(URL, data_list_key="stations")
    assert result.ok and result.attempts == 2
    assert sleeps == [1.0]


def test_retry_after_header_is_respected_and_capped():
    client, _, sleeps = make_client({URL: [make_response(429, "", {"Retry-After": "7"}),
                                           make_response(429, "", {"Retry-After": "999"}),
                                           make_response(429, "")]})
    result = client.fetch(URL)
    assert not result.ok and result.http_status == 429 and result.attempts == 3
    assert sleeps == [7.0, 30.0]


def test_connect_timeout_retried_until_max_attempts():
    client, session, sleeps = make_client({URL: [requests.exceptions.ConnectTimeout("connect timed out")]})
    result = client.fetch(URL)
    assert not result.ok and result.attempts == 3
    assert result.http_status is None
    assert result.error_message.startswith("timeout: ConnectTimeout")
    assert len(session.calls) == 3
    assert sleeps == [1.0, 2.0]


def test_read_timeout_then_success():
    client, _, sleeps = make_client({URL: [requests.exceptions.ReadTimeout("read timed out"),
                                           make_response(200, gbfs_body())]})
    result = client.fetch(URL, data_list_key="stations")
    assert result.ok and result.attempts == 2 and sleeps == [1.0]


def test_connection_error_is_reported():
    client, _, _ = make_client({URL: [requests.exceptions.ConnectionError("refused")]}, max_attempts=2)
    result = client.fetch(URL)
    assert not result.ok and result.attempts == 2
    assert result.error_message.startswith("connection_error: ConnectionError")


def test_invalid_json_is_failure_without_retry():
    client, session, _ = make_client({URL: [make_response(200, "<html>bakımda</html>")]})
    result = client.fetch(URL)
    assert not result.ok and result.http_status == 200 and result.attempts == 1
    assert result.error_message.startswith("invalid_json")
    assert result.content is None and result.payload is None
    assert len(session.calls) == 1


def test_from_settings_uses_project_config_values():
    settings = load_settings()
    client = GBFSClient.from_settings(settings.http, session=FakeSession({}))
    assert client.timeout == (5, 15)
    assert client.max_attempts == 3
    assert client.backoff_base_sec == 1


@pytest.mark.parametrize(("attempts", "backoff", "expected_sleeps"), [
    (4, 0.5, [0.5, 1.0, 2.0]),
    (2, 3, [3]),
    (1, 1, []),
])
def test_retry_uses_values_from_settings(config_dir, attempts, backoff, expected_sleeps):
    path = config_dir / "settings.yaml"
    text = path.read_text(encoding="utf-8")
    text = text.replace("http_max_attempts: 3", f"http_max_attempts: {attempts}")
    text = text.replace("http_backoff_base_sec: 1", f"http_backoff_base_sec: {backoff}")
    path.write_text(text, encoding="utf-8")
    settings = load_settings(path, project_root=config_dir)

    sleeps: list[float] = []
    session = FakeSession({URL: [requests.exceptions.ConnectTimeout("timeout")]})
    client = GBFSClient.from_settings(settings.http, session=session, sleep=sleeps.append, clock=FixedClock())
    result = client.fetch(URL)

    assert not result.ok and result.attempts == attempts
    assert len(session.calls) == attempts
    assert all(timeout == (5, 15) for _, timeout in session.calls)
    assert sleeps == expected_sleeps


def test_retry_after_cap_unchanged_with_config_backoff(config_dir):
    """Bekleme 30 sn sınırını aşmaz; yapılandırma tabanı büyük olsa bile."""
    path = config_dir / "settings.yaml"
    path.write_text(path.read_text(encoding="utf-8").replace("http_backoff_base_sec: 1", "http_backoff_base_sec: 20"),
                    encoding="utf-8")
    settings = load_settings(path, project_root=config_dir)
    sleeps: list[float] = []
    client = GBFSClient.from_settings(settings.http, session=FakeSession({URL: [make_response(503, "")]}),
                                      sleep=sleeps.append, clock=FixedClock())
    assert client.fetch(URL).attempts == 3
    assert sleeps == [20, 30.0]


def test_json_that_is_not_gbfs_is_failure():
    client, _, _ = make_client({URL: [make_response(200, "[1, 2, 3]")]})
    assert client.fetch(URL).error_message.startswith("invalid_gbfs: üst düzey")

    client, _, _ = make_client({URL: [make_response(200, {"last_updated": 1, "ttl": 0, "data": {}})]})
    assert "data.stations" in client.fetch(URL, data_list_key="stations").error_message
