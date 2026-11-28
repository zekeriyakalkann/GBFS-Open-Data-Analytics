"""RawFeedPublisher.close() ve servisin kapanışta kullanması. Gerçek broker yok (sahte Producer/AdminClient)."""

from __future__ import annotations

import logging

import pytest

from src.collectors.config_loader import KafkaConnection, load_settings
from src.kafka.producer import KafkaUnavailableError, RawFeedPublisher
from src.scheduler.collector_service import close_publisher
from test_kafka_producer import FakeAdmin, FakeProducer, metadata

CONNECTION = KafkaConnection(bootstrap_servers="localhost:9092")


class ClosableProducer(FakeProducer):
    """close() çağrılarını ve close anındaki kuyruk uzunluğunu kaydeder."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.closed = 0
        self.queue_at_close: list[int] = []
        self.flush_calls = 0

    def flush(self, timeout=None):
        self.flush_calls += 1
        return super().flush(timeout)

    def close(self):
        self.closed += 1
        self.queue_at_close.append(len(self._callbacks))
        return True


def make_publisher(config_dir, producer):
    settings = load_settings(config_dir / "settings.yaml", project_root=config_dir)
    publisher = RawFeedPublisher(settings.kafka, CONNECTION, producer, FakeAdmin())
    publisher.ensure_topics()
    return publisher


def test_close_flushes_pending_then_closes_producer(config_dir):
    producer = ClosableProducer()
    publisher = make_publisher(config_dir, producer)
    publisher.publish(metadata(), b"{}", "x/y.json")
    results = publisher.close()
    assert list(results) == [metadata().collection_id] and results[metadata().collection_id].ok
    assert producer.flush_calls == 1                       # önce süre sınırlı flush
    assert producer.closed == 1 and producer.queue_at_close == [0]   # close boş kuyrukla
    assert not publisher.available


def test_close_twice_closes_producer_once(config_dir):
    producer = ClosableProducer()
    publisher = make_publisher(config_dir, producer)
    publisher.close()
    assert publisher.close() == {}
    assert producer.closed == 1 and producer.flush_calls == 0   # bekleyen yoksa producer.flush çağrılmaz


def test_publish_after_close_is_recorded_as_failure(config_dir):
    producer = ClosableProducer()
    publisher = make_publisher(config_dir, producer)
    publisher.close()
    publisher.publish(metadata(), b"{}", "x/y.json")
    assert producer.messages == []
    result = publisher.flush()[metadata().collection_id]
    assert not result.ok and result.error == "publisher_closed"


def test_ensure_topics_after_close_raises(config_dir):
    publisher = make_publisher(config_dir, ClosableProducer())
    publisher.close()
    with pytest.raises(KafkaUnavailableError, match="publisher_closed"):
        publisher.ensure_topics()
    assert not publisher.available


def test_close_without_connected_producer(config_dir):
    settings = load_settings(config_dir / "settings.yaml", project_root=config_dir)
    publisher = RawFeedPublisher(settings.kafka, CONNECTION, ClosableProducer(), FakeAdmin())
    assert publisher.close() == {}                        # ensure_topics hiç çağrılmadı: producer yok


def test_close_with_producer_lacking_close_method(config_dir):
    publisher = make_publisher(config_dir, FakeProducer())   # eski sahte producer: close() yok
    assert publisher.close() == {}


def test_close_reports_undelivered_messages(config_dir):
    producer = ClosableProducer(never_ack=True)
    publisher = make_publisher(config_dir, producer)
    publisher.publish(metadata(), b"{}", "x/y.json")
    results = publisher.close()
    assert not results[metadata().collection_id].ok
    assert results[metadata().collection_id].error.startswith("delivery_timeout")
    assert producer.closed == 1


def test_producer_close_error_does_not_propagate(config_dir, caplog):
    class Broken(ClosableProducer):
        def close(self):
            raise RuntimeError("kapanmadı")

    publisher = make_publisher(config_dir, Broken())
    assert publisher.close() == {}
    assert not publisher.available
    assert any("producer kapatılamadı" in r.getMessage() for r in caplog.records)


def test_service_close_publisher_logs_result(config_dir, caplog):
    producer = ClosableProducer(never_ack=True)
    publisher = make_publisher(config_dir, producer)
    publisher.publish(metadata(), b"{}", "x/y.json")
    with caplog.at_level(logging.INFO, logger="gbfs.scheduler"):
        close_publisher("ss/alpha", publisher)
        close_publisher("ss/alpha", publisher)             # ikinci kapanış: producer yeniden kapatılmaz
        close_publisher("yok", None)
    messages = [r.getMessage() for r in caplog.records if r.name == "gbfs.scheduler"]
    assert any("1 bekleyen teslimat sonucu" in m for m in messages)
    assert any("bekleyen sonuç yok" in m for m in messages)
    assert producer.closed == 1


def test_production_resources_close_publisher_and_session(config_dir, monkeypatch):
    from src.collectors.config_loader import load_sources
    from src.scheduler import collector_service as cs
    settings = load_settings(config_dir / "settings.yaml", project_root=config_dir)
    sources = load_sources(config_dir / "sources.yaml")
    make = cs.production_resources(sources, settings, CONNECTION)
    resources = make(cs.JobSpec(sources.sources[0], "station_status"), lambda: "cid")
    closed_sessions = []
    monkeypatch.setattr(resources.collector.client, "close", lambda: closed_sessions.append(1))
    assert resources.publisher.connection.client_id == "gbfs-collector-ss-alpha"
    resources.close()
    assert closed_sessions == [1]
    with pytest.raises(KafkaUnavailableError, match="publisher_closed"):
        resources.publisher.ensure_topics()                # gerçek ağ denemesi yapılmadan reddedilir
