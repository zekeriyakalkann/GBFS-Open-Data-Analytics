"""Ham GBFS yanıtlarını Kafka'ya gönderen producer.

Mesaj biçimi (çekim başına bir mesaj):
    topic     : settings.yaml kafka.topics[feed_name]
    key       : system_id (UTF-8)
    value     : API'nin orijinal JSON gövdesi, değiştirilmeden (data/raw'daki dosyayla bayt bayt aynı)
    timestamp : collected_at (ms, CreateTime)
    headers   : Collection Metadata alanları (sözleşme 5. bölüm) + raw_file + content_sha256;
                değeri boş (None) olan alanlar header olarak eklenmez.

Gönderim asenkron yapılır; sonuçlar flush() ile toplanır. Kafka'ya ulaşılamazsa
yayın devre dışı kalır ve her mesaj başarısız olarak raporlanır; disk kaydı etkilenmez.
Teslim garantisi en az bir kezdir; tekrar gönderilen mesajlar collection_id header'ıyla ayırt edilir
(bkz. src/kafka/delivery.py, src/kafka/replay.py).
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.collectors.config_loader import KafkaConnection, KafkaSettings
from src.collectors.raw_storage import CollectionMetadata

log = logging.getLogger("gbfs.kafka")
librdkafka_log = logging.getLogger("gbfs.kafka.librdkafka")

FLUSH_MARGIN_SEC = 5.0


class KafkaUnavailableError(RuntimeError):
    """Kafka'ya bağlanılamadığında veya topic'ler hazırlanamadığında."""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class DeliveryResult:
    ok: bool
    topic: str
    error: str | None = None
    partition: int | None = None
    offset: int | None = None
    attempted_at: datetime | None = None
    delivered_at: datetime | None = None


def build_headers(metadata: CollectionMetadata, content: bytes, raw_file: str | None) -> list[tuple[str, bytes]]:
    values: dict[str, Any] = dict(metadata.to_dict())
    values.pop("error_message", None)  # yalnızca başarılı çekimler gönderilir
    values["raw_file"] = raw_file
    values["content_sha256"] = hashlib.sha256(content).hexdigest()
    return [(name, str(value).encode("utf-8")) for name, value in values.items() if value is not None]


class RawFeedPublisher:
    def __init__(
        self,
        settings: KafkaSettings,
        connection: KafkaConnection,
        producer_factory: Callable[[dict], Any] = Producer,
        admin_factory: Callable[[dict], Any] = AdminClient,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self.settings = settings
        self.connection = connection
        self._producer_factory = producer_factory
        self._admin_factory = admin_factory
        self._clock = clock
        self._producer: Any = None
        self._unavailable_reason: str | None = "ensure_topics() çağrılmadı"
        self._pending: dict[str, str] = {}               # collection_id -> topic
        self._results: dict[str, DeliveryResult] = {}
        self._closed = False

    # ------------------------------------------------------------------ kurulum

    @property
    def available(self) -> bool:
        return self._unavailable_reason is None

    def topic_for(self, feed_name: str) -> str:
        return self.settings.topics[feed_name]

    def _base_config(self) -> dict[str, Any]:
        return {**self.connection.client_config(), "logger": librdkafka_log}

    def ensure_topics(self) -> None:
        """Eksik topic'leri oluşturur, ardından producer'ı hazırlar. Başarısızlıkta KafkaUnavailableError."""
        if self._closed:
            raise KafkaUnavailableError("publisher_closed: close() sonrası yeniden kullanılamaz")
        timeout = self.settings.admin_timeout_sec
        try:
            admin = self._admin_factory(self._base_config())
            existing = admin.list_topics(timeout=timeout).topics
            missing = [t for t in self.settings.topics.values() if t not in existing]
            for topic in self.settings.topics.values():
                if topic in existing:
                    log.info("Topic mevcut: %s (%d partition)", topic, len(existing[topic].partitions))
            if missing:
                new_topics = [
                    NewTopic(topic, num_partitions=self.settings.topic_partitions,
                             replication_factor=self.settings.topic_replication_factor,
                             config={"retention.ms": str(self.settings.topic_retention_ms)})
                    for topic in missing
                ]
                futures = admin.create_topics(new_topics, operation_timeout=timeout, request_timeout=timeout)
                for topic, future in futures.items():
                    try:
                        future.result(timeout=timeout + FLUSH_MARGIN_SEC)
                        log.info("Topic oluşturuldu: %s (%d partition, replikasyon %d, retention.ms %d)", topic,
                                 self.settings.topic_partitions, self.settings.topic_replication_factor,
                                 self.settings.topic_retention_ms)
                    except KafkaException as exc:
                        if exc.args and getattr(exc.args[0], "code", lambda: None)() == KafkaError.TOPIC_ALREADY_EXISTS:
                            log.info("Topic başka bir istemci tarafından oluşturulmuş: %s", topic)
                        else:
                            raise
            self._producer = self._producer_factory({
                **self._base_config(),
                "acks": self.settings.acks,
                "enable.idempotence": self.settings.enable_idempotence,
                "compression.type": self.settings.compression_type,
                "message.max.bytes": self.settings.message_max_bytes,
                "delivery.timeout.ms": self.settings.delivery_timeout_ms,
            })
        except Exception as exc:  # KafkaException, zaman aşımı, yapılandırma reddi
            self._unavailable_reason = f"kafka_unavailable: {type(exc).__name__}: {exc}"
            raise KafkaUnavailableError(self._unavailable_reason) from exc
        self._unavailable_reason = None

    # ------------------------------------------------------------------ gönderim

    def publish(self, metadata: CollectionMetadata, content: bytes, raw_file: str | None,
                topic: str | None = None) -> None:
        """Mesajı kuyruğa ekler. Sonuç flush() ile alınır. İstisna fırlatmaz.

        topic verilmezse settings.yaml'daki besleme topic'i kullanılır (replay, ilk gönderimin
        kaydedilmiş topic'ini verir). Anahtar, değer, zaman damgası ve header'lar her gönderimde
        aynı girdilerden üretilir; replay mesajı ilk mesajla birebir aynıdır.
        """
        cid = metadata.collection_id
        topic = topic or self.topic_for(metadata.feed_name)
        attempted_at = self._clock()
        if not self.available:
            self._results[cid] = DeliveryResult(False, topic, self._unavailable_reason, attempted_at=attempted_at)
            return

        def on_delivery(err, msg) -> None:
            self._pending.pop(cid, None)
            if err is not None:
                self._results[cid] = DeliveryResult(False, topic, f"delivery_error: {err}", attempted_at=attempted_at)
            else:
                self._results[cid] = DeliveryResult(True, msg.topic(), None, msg.partition(), msg.offset(),
                                                    attempted_at=attempted_at, delivered_at=self._clock())

        try:
            self._producer.produce(
                topic,
                value=content,
                key=metadata.system_id.encode("utf-8"),
                headers=build_headers(metadata, content, raw_file),
                timestamp=int(metadata.collected_at.timestamp() * 1000),
                on_delivery=on_delivery,
            )
            self._pending[cid] = (topic, attempted_at)
            self._producer.poll(0)
        except (BufferError, KafkaException, ValueError, TypeError) as exc:
            self._results[cid] = DeliveryResult(False, topic, f"produce_error: {type(exc).__name__}: {exc}",
                                                attempted_at=attempted_at)

    def flush(self) -> dict[str, DeliveryResult]:
        """Kuyruktaki mesajların teslimini bekler; bu flush'a kadar biriken sonuçları döndürür ve temizler."""
        if self._producer is not None and self._pending:
            timeout = self.settings.delivery_timeout_ms / 1000 + FLUSH_MARGIN_SEC
            remaining = self._producer.flush(timeout)
            if remaining:
                log.error("%d mesaj %.0f sn içinde teslim edilemedi", remaining, timeout)
        for cid, (topic, attempted_at) in list(self._pending.items()):
            self._results[cid] = DeliveryResult(False, topic, "delivery_timeout: teslim onayı gelmedi",
                                                attempted_at=attempted_at)
        self._pending.clear()
        results, self._results = self._results, {}
        return results

    def close(self) -> dict[str, DeliveryResult]:
        """Önce flush() (süre sınırlı), sonra producer'ı kapatır; flush sonuçlarını döndürür.

        Kapanıştan sonra publisher kullanılamaz: publish() başarısız sonuç kaydeder, ensure_topics()
        KafkaUnavailableError fırlatır. İkinci çağrı bir şey yapmaz ve boş sözlük döndürür.
        Producer.close() (confluent-kafka 2.x) kuyrukta kalanları zaman aşımı olmadan flush eder; bu yüzden
        önce delivery_timeout_ms'e bağlı flush() çağrılır, close() boş bir kuyrukla çalışır.
        """
        if self._closed:
            return {}
        try:
            results = self.flush()
        finally:
            self._closed = True
            self._unavailable_reason = "publisher_closed"
            producer, self._producer = self._producer, None
            close = getattr(producer, "close", None)
            if close is not None:
                try:
                    close()
                except Exception:   # kapanış hatası kapatmayı engellemez
                    log.exception("Kafka producer kapatılamadı")
        return results
