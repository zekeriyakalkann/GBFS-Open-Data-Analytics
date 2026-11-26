"""Kafka producer birim testleri. Gerçek broker'a bağlanmaz; Producer ve AdminClient sahtedir."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

import pytest
from confluent_kafka import KafkaError, KafkaException

from conftest import FakeSession, FixedClock, gbfs_body, make_response
from src.collectors.collector import (
    KAFKA_DELIVERED,
    KAFKA_DISABLED,
    KAFKA_FAILED,
    KAFKA_NOT_SENT,
    Collector,
)
from src.collectors.config_loader import (
    ConfigError,
    KafkaConnection,
    load_kafka_connection,
    load_settings,
    load_sources,
)
from src.collectors.gbfs_client import GBFSClient
from src.collectors.raw_storage import CollectionMetadata, RawStorage
from src.kafka.producer import KafkaUnavailableError, RawFeedPublisher, build_headers

CONNECTION = KafkaConnection(bootstrap_servers="localhost:9092")


# ----------------------------------------------------------------------------- sahte Kafka


class FakeTopicMeta:
    def __init__(self, partitions: int = 1) -> None:
        self.partitions = {i: object() for i in range(partitions)}


class FakeFuture:
    def __init__(self, error: KafkaException | None = None) -> None:
        self.error = error

    def result(self, timeout=None):
        if self.error is not None:
            raise self.error
        return None


class FakeAdmin:
    def __init__(self, existing=(), fail_list: Exception | None = None, create_errors=None) -> None:
        self.existing = {t: FakeTopicMeta() for t in existing}
        self.fail_list = fail_list
        self.create_errors = create_errors or {}
        self.created: list = []
        self.config: dict | None = None

    def __call__(self, config):
        self.config = config
        return self

    def list_topics(self, timeout=None):
        if self.fail_list is not None:
            raise self.fail_list
        return type("Meta", (), {"topics": dict(self.existing)})()

    def create_topics(self, new_topics, operation_timeout=None, request_timeout=None):
        self.created.extend(new_topics)
        return {t.topic: FakeFuture(self.create_errors.get(t.topic)) for t in new_topics}


class FakeMessage:
    def __init__(self, topic, partition, offset):
        self._t, self._p, self._o = topic, partition, offset

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o


class FakeProducer:
    def __init__(self, deliver: bool = True, produce_error: Exception | None = None, never_ack: bool = False):
        self.deliver = deliver
        self.produce_error = produce_error
        self.never_ack = never_ack
        self.messages: list[dict] = []
        self.config: dict | None = None
        self._callbacks = []

    def __call__(self, config):
        self.config = config
        return self

    def produce(self, topic, value=None, key=None, headers=None, timestamp=None, on_delivery=None):
        if self.produce_error is not None:
            raise self.produce_error
        self.messages.append(dict(topic=topic, value=value, key=key, headers=headers, timestamp=timestamp))
        self._callbacks.append((on_delivery, topic, len(self.messages) - 1))

    def poll(self, timeout=None):
        return 0

    def flush(self, timeout=None):
        if self.never_ack:
            return len(self._callbacks)
        for callback, topic, offset in self._callbacks:
            if self.deliver:
                callback(None, FakeMessage(topic, 0, offset))
            else:
                callback(KafkaError(KafkaError._MSG_TIMED_OUT), None)
        self._callbacks.clear()
        return 0


def kafka_settings(config_dir):
    return load_settings(config_dir / "settings.yaml", project_root=config_dir).kafka


def metadata(feed_name="station_status", **overrides) -> CollectionMetadata:
    values = dict(
        collection_id="11111111-2222-3333-4444-555555555555", system_id="citi_bike", feed_name=feed_name,
        feed_url="https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json", gbfs_version="2.3", language="en",
        collected_at=datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc), http_status=200,
        source_last_updated=datetime(2026, 11, 27, 8, 59, 30, tzinfo=timezone.utc), ttl=60, record_count=1,
        error_message=None,
    )
    values.update(overrides)
    return CollectionMetadata(**values)


# ----------------------------------------------------------------------------- yapılandırma


def test_project_kafka_settings():
    k = load_settings().kafka
    assert k.topics == {"station_information": "gbfs.station_information.raw",
                        "station_status": "gbfs.station_status.raw"}
    assert (k.topic_partitions, k.topic_replication_factor, k.topic_retention_ms) == (1, 1, 604800000)
    assert (k.acks, k.enable_idempotence, k.compression_type) == ("all", True, "gzip")
    assert k.message_max_bytes == 5242880 and k.delivery_timeout_ms == 30000


@pytest.mark.parametrize(("old", "new", "message"), [
    ("compression_type: gzip", "compression_type: brotli", "compression_type"),
    ("acks: all", "acks: 1", "enable_idempotence: true için acks 'all'"),
    ("acks: all", "acks: hepsi", "acks"),
    ("enable_idempotence: true", "enable_idempotence: evet", "true veya false"),
    ("topic_partitions: 1", "topic_partitions: 0", "pozitif tamsayı"),
    ("message_max_bytes: 5242880", "message_max_bytes: -1", "pozitif tamsayı"),
    ("station_status: test.station_status.raw", "station_status: test.station_information.raw", "farklı bir topic"),
    ("station_status: test.station_status.raw", "station_status: 'geçersiz topic'", "geçersiz topic adı"),
    ("    station_status: test.station_status.raw\n", "", "station_status"),
])
def test_invalid_kafka_settings_rejected(config_dir, old, new, message):
    path = config_dir / "settings.yaml"
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    with pytest.raises(ConfigError, match=message):
        load_settings(path, project_root=config_dir)


def test_kafka_connection_from_env():
    c = load_kafka_connection({"KAFKA_BOOTSTRAP_SERVERS": " localhost:9092 ", "KAFKA_SASL_PASSWORD": "gizli",
                               "KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_USERNAME": "u"})
    assert c.bootstrap_servers == "localhost:9092"
    assert c.client_id == "gbfs-collector" and c.security_protocol == "SASL_SSL"
    assert c.client_config()["sasl.password"] == "gizli"
    assert "gizli" not in repr(c)  # parola loglara/repr'e sızmaz


def test_kafka_connection_defaults_and_errors():
    assert load_kafka_connection({"KAFKA_BOOTSTRAP_SERVERS": "kafka:29092"}).client_config() == {
        "bootstrap.servers": "kafka:29092", "client.id": "gbfs-collector", "security.protocol": "PLAINTEXT"}
    with pytest.raises(ConfigError, match="KAFKA_BOOTSTRAP_SERVERS tanımlı değil"):
        load_kafka_connection({"KAFKA_BOOTSTRAP_SERVERS": "  "})
    with pytest.raises(ConfigError, match="KAFKA_SECURITY_PROTOCOL"):
        load_kafka_connection({"KAFKA_BOOTSTRAP_SERVERS": "x:1", "KAFKA_SECURITY_PROTOCOL": "TLS"})


# ----------------------------------------------------------------------------- topic kurulumu


def test_ensure_topics_creates_missing_with_configured_settings(config_dir):
    admin, producer = FakeAdmin(existing=["test.station_information.raw"]), FakeProducer()
    publisher = RawFeedPublisher(kafka_settings(config_dir), CONNECTION, producer, admin)
    publisher.ensure_topics()

    assert publisher.available
    assert [t.topic for t in admin.created] == ["test.station_status.raw"]
    created = admin.created[0]
    assert (created.num_partitions, created.replication_factor) == (1, 1)
    assert created.config == {"retention.ms": "604800000"}
    assert admin.config["bootstrap.servers"] == "localhost:9092"
    for key, value in {"acks": "all", "enable.idempotence": True, "compression.type": "gzip",
                       "message.max.bytes": 5242880, "delivery.timeout.ms": 30000}.items():
        assert producer.config[key] == value


def test_ensure_topics_tolerates_already_exists_race(config_dir):
    error = KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))
    admin = FakeAdmin(create_errors={"test.station_status.raw": error})
    publisher = RawFeedPublisher(kafka_settings(config_dir), CONNECTION, FakeProducer(), admin)
    publisher.ensure_topics()
    assert publisher.available


def test_unreachable_kafka_marks_publisher_unavailable(config_dir):
    admin = FakeAdmin(fail_list=KafkaException(KafkaError(KafkaError._TRANSPORT)))
    publisher = RawFeedPublisher(kafka_settings(config_dir), CONNECTION, FakeProducer(), admin)
    with pytest.raises(KafkaUnavailableError, match="kafka_unavailable"):
        publisher.ensure_topics()
    assert not publisher.available
    publisher.publish(metadata(), gbfs_body(), "x.json")
    result = publisher.flush()["11111111-2222-3333-4444-555555555555"]
    assert not result.ok and result.error.startswith("kafka_unavailable")


# ----------------------------------------------------------------------------- mesaj biçimi


def test_message_has_original_value_key_timestamp_and_headers(config_dir):
    producer = FakeProducer()
    publisher = RawFeedPublisher(kafka_settings(config_dir), CONNECTION, producer, FakeAdmin())
    publisher.ensure_topics()
    body = gbfs_body()
    publisher.publish(metadata(), body, "citi_bike/station_status/x.json")
    results = publisher.flush()

    msg = producer.messages[0]
    assert msg["topic"] == "test.station_status.raw"
    assert msg["value"] == body  # bayt bayt orijinal gövde
    assert msg["key"] == b"citi_bike"
    assert msg["timestamp"] == int(datetime(2026, 11, 27, 9, 0, 0, 123456, tzinfo=timezone.utc).timestamp() * 1000)
    headers = {k: v.decode() for k, v in msg["headers"]}
    assert headers == {
        "collection_id": "11111111-2222-3333-4444-555555555555", "system_id": "citi_bike",
        "feed_name": "station_status", "feed_url": "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json",
        "gbfs_version": "2.3", "language": "en", "collected_at": "2026-11-27T09:00:00.123456Z",
        "http_status": "200", "source_last_updated": "2026-11-27T08:59:30.000000Z", "ttl": "60",
        "record_count": "1", "raw_file": "citi_bike/station_status/x.json",
        "content_sha256": hashlib.sha256(body).hexdigest(),
    }
    assert results["11111111-2222-3333-4444-555555555555"].ok


def test_null_metadata_fields_are_not_sent_as_headers():
    names = [k for k, _ in build_headers(metadata(gbfs_version=None, ttl=None), b"{}", None)]
    assert "gbfs_version" not in names and "ttl" not in names and "raw_file" not in names
    assert "error_message" not in names


def test_delivery_failure_and_timeout_and_produce_error(config_dir):
    for producer, expected in [(FakeProducer(deliver=False), "delivery_error"),
                               (FakeProducer(never_ack=True), "delivery_timeout"),
                               (FakeProducer(produce_error=KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))),
                                "produce_error")]:
        publisher = RawFeedPublisher(kafka_settings(config_dir), CONNECTION, producer, FakeAdmin())
        publisher.ensure_topics()
        publisher.publish(metadata(), gbfs_body(), "x.json")
        result = publisher.flush()["11111111-2222-3333-4444-555555555555"]
        assert not result.ok and result.error.startswith(expected)


# ----------------------------------------------------------------------------- collector entegrasyonu

ALPHA_SI = "https://alpha.test/station_information.json"
ALPHA_SS = "https://alpha.test/station_status.json"
GAMMA_SI = "https://gamma.test/v2/en/station_information"
GAMMA_SS = "https://gamma.test/v2/en/station_status"


def run_collector(config_dir, tmp_path, routes, producer=None, admin=None, publisher_available=True):
    sources = load_sources(config_dir / "sources.yaml")
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1, session=FakeSession(routes), clock=FixedClock())
    storage = RawStorage(tmp_path / "raw")
    publisher = None
    if producer is not None:
        publisher = RawFeedPublisher(kafka_settings(config_dir), CONNECTION, producer, admin or FakeAdmin())
        if publisher_available:
            publisher.ensure_topics()
    return Collector(sources, client, storage, publisher=publisher).run_once(), storage


def test_collector_publishes_saved_responses(config_dir, tmp_path):
    routes = {ALPHA_SI: [make_response(200, gbfs_body())], ALPHA_SS: [make_response(200, gbfs_body(ttl=0))],
              GAMMA_SI: [make_response(200, gbfs_body())], GAMMA_SS: [make_response(200, gbfs_body())]}
    producer = FakeProducer()
    summary, storage = run_collector(config_dir, tmp_path, routes, producer)

    assert summary.all_ok
    assert [o.kafka_status for o in summary.outcomes] == [KAFKA_DELIVERED] * 4
    assert summary.kafka_per_source() == {"alpha": (2, 0), "gamma": (2, 0)}
    assert [(m["topic"], m["key"]) for m in producer.messages] == [
        ("test.station_information.raw", b"alpha"), ("test.station_status.raw", b"alpha"),
        ("test.station_information.raw", b"gamma"), ("test.station_status.raw", b"gamma")]
    for o, msg in zip(summary.outcomes, producer.messages):
        assert msg["value"] == o.body_path.read_bytes()  # Kafka değeri = diskteki dosya
        headers = dict(msg["headers"])
        assert headers["collection_id"].decode() == o.collection_id
        assert headers["raw_file"].decode() == o.body_path.relative_to(storage.raw_dir).as_posix()


def test_failed_fetch_is_not_published(config_dir, tmp_path):
    routes = {ALPHA_SI: [make_response(503, "")], ALPHA_SS: [make_response(200, gbfs_body())],
              GAMMA_SI: [make_response(200, "bozuk")], GAMMA_SS: [make_response(200, gbfs_body())]}
    producer = FakeProducer()
    summary, _ = run_collector(config_dir, tmp_path, routes, producer)
    assert [o.kafka_status for o in summary.outcomes] == [KAFKA_NOT_SENT, KAFKA_DELIVERED,
                                                          KAFKA_NOT_SENT, KAFKA_DELIVERED]
    assert len(producer.messages) == 2


def test_kafka_down_still_saves_to_disk(config_dir, tmp_path):
    routes = {url: [make_response(200, gbfs_body())] for url in (ALPHA_SI, ALPHA_SS, GAMMA_SI, GAMMA_SS)}
    admin = FakeAdmin(fail_list=KafkaException(KafkaError(KafkaError._TRANSPORT)))
    sources = load_sources(config_dir / "sources.yaml")
    publisher = RawFeedPublisher(kafka_settings(config_dir), CONNECTION, FakeProducer(), admin)
    with pytest.raises(KafkaUnavailableError):
        publisher.ensure_topics()
    client = GBFSClient(5, 15, max_attempts=1, backoff_base_sec=1, session=FakeSession(routes), clock=FixedClock())
    summary = Collector(sources, client, RawStorage(tmp_path / "raw"), publisher=publisher).run_once()

    assert all(o.ok and o.body_path.exists() and o.metadata_path.exists() for o in summary.outcomes)
    assert [o.kafka_status for o in summary.outcomes] == [KAFKA_FAILED] * 4
    assert summary.outcomes[0].kafka_error.startswith("kafka_unavailable")
    assert not summary.all_ok  # çıkış kodu 1
    # sözleşme alanları, raw_file ve fetch korunur; Kafka durumu ayrı bölümde "failed" olarak kalıcıdır
    doc = json.loads(summary.outcomes[0].metadata_path.read_text(encoding="utf-8"))
    assert set(doc) == {"collection_metadata", "raw_file", "fetch", "kafka_delivery"}
    assert doc["collection_metadata"]["error_message"] is None and doc["raw_file"]["sha256"]
    assert doc["kafka_delivery"]["status"] == "failed"
    assert doc["kafka_delivery"]["error_message"].startswith("kafka_unavailable")


def test_without_publisher_kafka_is_disabled(config_dir, tmp_path):
    routes = {url: [make_response(200, gbfs_body())] for url in (ALPHA_SI, ALPHA_SS, GAMMA_SI, GAMMA_SS)}
    summary, _ = run_collector(config_dir, tmp_path, routes)
    assert summary.all_ok
    assert {o.kafka_status for o in summary.outcomes} == {KAFKA_DISABLED}
