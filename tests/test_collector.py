from __future__ import annotations

import json
import uuid

import requests

from conftest import FakeSession, FixedClock, gbfs_body, make_response
from src.collectors.collector import Collector, new_collection_id
from src.collectors.config_loader import load_sources
from src.collectors.gbfs_client import GBFSClient
from src.collectors.raw_storage import RawStorage

ALPHA_SI = "https://alpha.test/station_information.json"
ALPHA_SS = "https://alpha.test/station_status.json"
GAMMA_SI = "https://gamma.test/v2/en/station_information"
GAMMA_SS = "https://gamma.test/v2/en/station_status"


def run(config_dir, routes, tmp_path, id_factory=new_collection_id):
    sources = load_sources(config_dir / "sources.yaml")
    client = GBFSClient(5, 15, max_attempts=2, backoff_base_sec=1, session=FakeSession(routes),
                        sleep=lambda _: None, clock=FixedClock())
    storage = RawStorage(tmp_path / "raw")
    return Collector(sources, client, storage, id_factory=id_factory).run_once(), storage


def test_collects_both_feeds_for_active_sources_only(config_dir, tmp_path):
    routes = {url: [make_response(200, gbfs_body())] for url in (ALPHA_SI, ALPHA_SS, GAMMA_SI, GAMMA_SS)}
    summary, storage = run(config_dir, routes, tmp_path)

    assert [(o.system_id, o.feed_name) for o in summary.outcomes] == [
        ("alpha", "station_information"), ("alpha", "station_status"),
        ("gamma", "station_information"), ("gamma", "station_status"),
    ]  # beta: enabled: false
    assert summary.all_ok
    assert summary.per_source() == {"alpha": (2, 0), "gamma": (2, 0)}
    assert not (storage.raw_dir / "beta").exists()
    for o in summary.outcomes:
        assert o.body_path.parent == storage.raw_dir / o.system_id / o.feed_name
        assert o.body_path.read_bytes() == gbfs_body()


def test_metadata_extracted_from_response(config_dir, tmp_path):
    stations = [{"station_id": "a"}, {"station_id": "b"}, {"station_id": "c"}]
    routes = {ALPHA_SS: [make_response(200, gbfs_body(stations, last_updated=1795714723, ttl=0))]}
    summary, _ = run(config_dir, routes, tmp_path)

    outcome = next(o for o in summary.outcomes if (o.system_id, o.feed_name) == ("alpha", "station_status"))
    doc = json.loads(outcome.metadata_path.read_text(encoding="utf-8"))
    md = doc["collection_metadata"]
    assert md["collection_id"] == outcome.collection_id
    assert md["feed_url"] == ALPHA_SS
    assert md["language"] == "en"
    assert md["gbfs_version"] == "2.3"
    assert md["http_status"] == 200
    assert md["ttl"] == 0
    assert md["record_count"] == 3
    assert md["source_last_updated"] == "2026-11-26T17:38:43.000000Z"  # date -u -d @1795714723
    assert md["collected_at"] == "2026-11-27T09:00:00.123456Z"
    assert md["error_message"] is None
    assert doc["fetch"]["attempts"] == 1 and doc["fetch"]["warnings"] == []


def test_version_mismatch_is_warning_not_failure(config_dir, tmp_path):
    routes = {url: [make_response(200, gbfs_body(version="3.0"))] for url in (ALPHA_SI, ALPHA_SS, GAMMA_SI, GAMMA_SS)}
    summary, _ = run(config_dir, routes, tmp_path)
    assert summary.all_ok
    doc = json.loads(summary.outcomes[0].metadata_path.read_text(encoding="utf-8"))
    assert doc["collection_metadata"]["gbfs_version"] == "3.0"
    assert "beklenen '2.3'" in doc["fetch"]["warnings"][0]


def test_failing_source_does_not_stop_others(config_dir, tmp_path):
    routes = {
        ALPHA_SI: [requests.exceptions.ConnectTimeout("timeout")],
        ALPHA_SS: [make_response(500, "error")],
        GAMMA_SI: [make_response(200, gbfs_body())],
        GAMMA_SS: [make_response(200, "not json")],
    }
    summary, storage = run(config_dir, routes, tmp_path)

    assert summary.per_source() == {"alpha": (0, 2), "gamma": (1, 1)}
    assert not summary.all_ok
    failed = [o for o in summary.outcomes if not o.ok]
    assert [o.error_message.split(":")[0] for o in failed] == ["timeout", "http_error", "invalid_json"]
    for o in failed:
        assert o.body_path is None and o.metadata_path.exists()  # yalnızca metadata
    bodies = [p for p in storage.raw_dir.rglob("*.json") if not p.name.endswith(".meta.json")]
    assert len(bodies) == 1


def test_unexpected_client_exception_is_contained(config_dir, tmp_path):
    class BrokenClient:
        def fetch(self, url, data_list_key=None):
            if "alpha" in url:
                raise RuntimeError("beklenmeyen hata")
            return GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1,
                              session=FakeSession({url: [make_response(200, gbfs_body())]}),
                              clock=FixedClock()).fetch(url, data_list_key)

    sources = load_sources(config_dir / "sources.yaml")
    summary = Collector(sources, BrokenClient(), RawStorage(tmp_path / "raw")).run_once()
    assert summary.per_source() == {"alpha": (0, 2), "gamma": (2, 0)}
    assert summary.outcomes[0].error_message.startswith("internal_error: RuntimeError")


def test_collection_ids_unique_per_fetch(config_dir, tmp_path):
    routes = {url: [make_response(200, gbfs_body())] for url in (ALPHA_SI, ALPHA_SS, GAMMA_SI, GAMMA_SS)}
    first, _ = run(config_dir, routes, tmp_path / "1")
    second, _ = run(config_dir, routes, tmp_path / "2")
    ids = [o.collection_id for o in first.outcomes + second.outcomes]
    assert len(ids) == len(set(ids)) == 8
    for value in ids:
        assert uuid.UUID(value).version == 4


def test_new_collection_id_is_unique_at_scale():
    ids = {new_collection_id() for _ in range(20_000)}
    assert len(ids) == 20_000
