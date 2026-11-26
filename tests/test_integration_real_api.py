"""Gerçek GBFS API'lerine kontrollü bağlantı testi.

Varsayılan olarak atlanır. Çalıştırmak için (PowerShell):
    $env:GBFS_RUN_INTEGRATION = "1"; python -m pytest -m integration -v
Ham dosyalar geçici bir klasöre yazılır; data/raw kullanılmaz.
"""

from __future__ import annotations

import os

import pytest

from src.collectors.collector import Collector
from src.collectors.config_loader import load_settings, load_sources
from src.collectors.gbfs_client import GBFSClient
from src.collectors.raw_storage import RawStorage

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("GBFS_RUN_INTEGRATION") != "1",
                       reason="Gerçek API testi için GBFS_RUN_INTEGRATION=1 ayarlayın"),
]


def test_real_sources_return_valid_gbfs(tmp_path):
    sources = load_sources()
    settings = load_settings()
    client = GBFSClient.from_settings(settings.http)
    try:
        summary = Collector(sources, client, RawStorage(tmp_path)).run_once()
    finally:
        client.close()

    report = {f"{o.system_id}/{o.feed_name}": (o.ok, o.http_status, o.record_count, o.error_message)
              for o in summary.outcomes}
    print(report)
    assert len(summary.outcomes) == 2 * len(sources.active_sources)
    assert summary.all_ok, report
