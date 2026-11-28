"""GBFS collector: aktif kaynakların station_information ve station_status beslemelerini
tek seferlik çeker, data/raw altında saklar ve başarılı yanıtları Kafka'ya gönderir.

Proje kök dizininden çalıştırma (PowerShell):
    .\\.venv\\Scripts\\Activate.ps1
    python -m src.collectors.collector             # disk + Kafka
    python -m src.collectors.collector --no-kafka  # yalnızca disk

Sıra: çekim -> disk (data/raw, kalıcı kaynak) -> Kafka. Kafka'ya ulaşılamazsa disk kaydı yine yapılır.
Çıkış kodları: 0 = bütün çekimler ve Kafka gönderimleri başarılı, 1 = en az biri başarısız,
2 = yapılandırma hatası.

Bu sürümde scheduler yoktur; toplama aralıkları yapılandırmadan okunur ve yalnızca loglanır.
Normalizasyon ve SI–SS eşleştirmesi sonraki aşamalara aittir.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

from src.collectors.config_loader import (
    COLLECTED_FEEDS,
    PROJECT_ROOT,
    ConfigError,
    Settings,
    Source,
    SourcesConfig,
    load_kafka_connection,
    load_settings,
    load_sources,
)
from src.collectors.gbfs_client import FetchResult, GBFSClient, utc_now
from src.collectors.raw_storage import CollectionMetadata, RawStorage
from src.kafka.delivery import after_result, initial_delivery
from src.kafka.producer import DeliveryResult, KafkaUnavailableError, RawFeedPublisher

# Kafka gönderim durumu (FetchOutcome.kafka_status)
KAFKA_DISABLED = "disabled"     # publisher yok (--no-kafka veya testler)
KAFKA_NOT_SENT = "not_sent"     # çekim başarısız; Kafka'ya gönderilmez
KAFKA_DELIVERED = "delivered"
KAFKA_FAILED = "failed"

log = logging.getLogger("gbfs.collector")

LOG_FILE_NAME = "collector.log"


def new_collection_id() -> str:
    """Her HTTP çekimi için benzersiz kimlik (sözleşme 5. bölüm)."""
    return str(uuid.uuid4())


@dataclass(frozen=True)
class FetchOutcome:
    system_id: str
    feed_name: str
    collection_id: str
    ok: bool
    http_status: int | None
    record_count: int | None
    error_message: str | None
    metadata_path: Path | None
    body_path: Path | None
    kafka_status: str = KAFKA_DISABLED
    kafka_error: str | None = None
    kafka_topic: str | None = None
    kafka_offset: int | None = None


@dataclass
class RunSummary:
    started_at: datetime
    finished_at: datetime | None = None
    outcomes: list[FetchOutcome] = field(default_factory=list)

    @property
    def all_ok(self) -> bool:
        return bool(self.outcomes) and all(o.ok and o.kafka_status != KAFKA_FAILED for o in self.outcomes)

    def per_source(self) -> dict[str, tuple[int, int]]:
        """system_id -> (başarılı, başarısız) endpoint sayısı."""
        counts: dict[str, list[int]] = {}
        for o in self.outcomes:
            entry = counts.setdefault(o.system_id, [0, 0])
            entry[0 if o.ok else 1] += 1
        return {k: (v[0], v[1]) for k, v in counts.items()}

    def kafka_per_source(self) -> dict[str, tuple[int, int]]:
        """system_id -> (Kafka'ya teslim edilen, teslim edilemeyen) mesaj sayısı."""
        counts: dict[str, list[int]] = {}
        for o in self.outcomes:
            entry = counts.setdefault(o.system_id, [0, 0])
            if o.kafka_status == KAFKA_DELIVERED:
                entry[0] += 1
            elif o.kafka_status == KAFKA_FAILED:
                entry[1] += 1
        return {k: (v[0], v[1]) for k, v in counts.items()}


def build_metadata(
    collection_id: str,
    source: Source,
    feed_name: str,
    result: FetchResult,
    expected_version: str,
) -> tuple[CollectionMetadata, list[str]]:
    """FetchResult'tan sözleşmedeki Collection Metadata kaydını üretir. Veri normalize edilmez."""
    warnings: list[str] = []
    gbfs_version = ttl = source_last_updated = record_count = None
    payload = result.payload if result.ok else None
    if payload is not None:
        version = payload.get("version")
        gbfs_version = version if isinstance(version, str) else None
        if gbfs_version != expected_version:
            warnings.append(f"gbfs_version {gbfs_version!r} != beklenen {expected_version!r}")

        raw_ttl = payload.get("ttl")
        ttl = raw_ttl if isinstance(raw_ttl, int) and not isinstance(raw_ttl, bool) else None

        last_updated = payload.get("last_updated")
        if isinstance(last_updated, int) and not isinstance(last_updated, bool):
            try:
                source_last_updated = datetime.fromtimestamp(last_updated, tz=timezone.utc)
            except (OverflowError, OSError, ValueError):
                warnings.append(f"last_updated dönüştürülemedi: {last_updated!r}")
        else:
            warnings.append(f"last_updated POSIX tamsayı değil: {last_updated!r}")

        stations = payload["data"].get("stations")
        record_count = len(stations) if isinstance(stations, list) else None

    metadata = CollectionMetadata(
        collection_id=collection_id,
        system_id=source.system_id,
        feed_name=feed_name,
        feed_url=source.feeds[feed_name],
        gbfs_version=gbfs_version,
        language=source.language,
        collected_at=result.received_at,
        http_status=result.http_status,
        source_last_updated=source_last_updated,
        ttl=ttl,
        record_count=record_count,
        error_message=None if result.ok else (result.error_message or "unknown_error"),
    )
    return metadata, warnings


class Collector:
    def __init__(
        self,
        sources_config: SourcesConfig,
        client: GBFSClient,
        storage: RawStorage,
        id_factory: Callable[[], str] = new_collection_id,
        publisher: RawFeedPublisher | None = None,
    ) -> None:
        self.sources_config = sources_config
        self.client = client
        self.storage = storage
        self.id_factory = id_factory
        self.publisher = publisher

    def run_once(self) -> RunSummary:
        summary = RunSummary(started_at=utc_now())
        for source in self.sources_config.active_sources:
            for feed_name in COLLECTED_FEEDS:
                summary.outcomes.append(self._collect_feed(source, feed_name))
        if self.publisher is not None:
            summary.outcomes = self._apply_deliveries(summary.outcomes)
        summary.finished_at = utc_now()
        return summary

    def collect_one(self, source: Source, feed_name: str) -> FetchOutcome:
        """Tek bir (kaynak, besleme) çekimi; run_once'taki adımların aynısı, tek kayıt için.

        Çekim -> disk (data/raw) -> publisher varsa Kafka gönderimi, flush ve kafka_delivery güncellemesi.
        Sürekli toplama servisi (src/scheduler/collector_service.py) kullanır. flush() bekleyen bütün
        sonuçları döndürdüğü için bir publisher aynı anda yalnızca bir Collector tarafından kullanılmalıdır.
        """
        if feed_name not in COLLECTED_FEEDS:
            raise ValueError(f"Toplanmayan besleme: {feed_name!r} ({', '.join(COLLECTED_FEEDS)})")
        outcome = self._collect_feed(source, feed_name)
        if self.publisher is not None:
            outcome = self._apply_deliveries([outcome])[0]
        return outcome

    def _publish(self, metadata: CollectionMetadata, content: bytes, body_path: Path) -> None:
        raw_file = body_path.relative_to(self.storage.raw_dir).as_posix()
        try:
            self.publisher.publish(metadata, content, raw_file)
        except Exception:  # publish() istisna fırlatmamalı; yine de diğer kaynakları koru
            log.exception("[%s/%s] Kafka'ya gönderilemedi", metadata.system_id, metadata.feed_name)

    def _apply_deliveries(self, outcomes: list[FetchOutcome]) -> list[FetchOutcome]:
        try:
            results = self.publisher.flush()
        except Exception as exc:
            log.exception("Kafka flush başarısız")
            results = {}
            flush_error = f"flush_error: {type(exc).__name__}: {exc}"
        else:
            flush_error = "kafka_result_missing"
        updated = []
        for o in outcomes:
            if not o.ok or o.body_path is None:
                updated.append(replace(o, kafka_status=KAFKA_NOT_SENT))
                continue
            result = results.get(o.collection_id)
            self._record_delivery(o, result if result is not None else DeliveryResult(
                False, self.publisher.topic_for(o.feed_name), flush_error, attempted_at=utc_now()))
            if result is not None and result.ok:
                updated.append(replace(o, kafka_status=KAFKA_DELIVERED, kafka_topic=result.topic,
                                       kafka_offset=result.offset))
                log.info("[%s/%s] Kafka OK -> %s [partition %s, offset %s]", o.system_id, o.feed_name,
                         result.topic, result.partition, result.offset)
            else:
                error = result.error if result is not None else flush_error
                updated.append(replace(o, kafka_status=KAFKA_FAILED, kafka_error=error,
                                       kafka_topic=result.topic if result is not None else None))
                log.error("[%s/%s] Kafka BAŞARISIZ: %s (ham dosya diskte: %s)", o.system_id, o.feed_name,
                          error, o.body_path.name)
        return updated

    def _record_delivery(self, outcome: FetchOutcome, result: DeliveryResult) -> None:
        """Teslim sonucunu .meta.json'daki kafka_delivery bölümüne atomik olarak yazar."""
        try:
            previous = self.storage.read_metadata(outcome.metadata_path).get("kafka_delivery") \
                or initial_delivery(result.topic)
            self.storage.update_section(outcome.metadata_path, "kafka_delivery", after_result(previous, result))
        except Exception:
            # Metadata güncellenemezse kayıt "pending" kalır; replay onu yeniden gönderebilir (en az bir kez).
            log.exception("[%s/%s] kafka_delivery güncellenemedi: %s", outcome.system_id, outcome.feed_name,
                          outcome.metadata_path)

    def _collect_feed(self, source: Source, feed_name: str) -> FetchOutcome:
        collection_id = self.id_factory()
        url = source.feeds[feed_name]
        started = time.monotonic()
        try:
            result = self.client.fetch(url, data_list_key="stations")
        except Exception as exc:  # İstemcideki beklenmeyen bir hata diğer kaynakları durdurmamalı.
            log.exception("[%s/%s] Beklenmeyen istemci hatası", source.system_id, feed_name)
            result = FetchResult(url=url, ok=False, http_status=None, received_at=utc_now(),
                                 attempts=1, error_message=f"internal_error: {type(exc).__name__}: {exc}")
        duration_ms = round((time.monotonic() - started) * 1000)

        metadata, warnings = build_metadata(collection_id, source, feed_name, result,
                                            self.sources_config.gbfs_version)
        for warning in warnings:
            log.warning("[%s/%s] %s", source.system_id, feed_name, warning)

        fetch_info = {"attempts": result.attempts, "duration_ms": duration_ms, "warnings": warnings}
        # Başarılı çekim: kafka_delivery "pending" ile başlar (--no-kafka'da da; replay sonra gönderebilir).
        kafka_delivery = None
        if result.ok:
            kafka_delivery = initial_delivery(self.publisher.topic_for(feed_name) if self.publisher else None)
        try:
            saved = self.storage.save(metadata, result.content if result.ok else None, fetch_info, kafka_delivery)
        except Exception as exc:
            log.exception("[%s/%s] Kayıt yazılamadı (collection_id=%s)", source.system_id, feed_name, collection_id)
            return FetchOutcome(source.system_id, feed_name, collection_id, False, metadata.http_status,
                                metadata.record_count, f"storage_error: {type(exc).__name__}: {exc}", None, None)

        if result.ok:
            log.info("[%s/%s] OK HTTP %s, %s istasyon, %d deneme, %d ms -> %s",
                     source.system_id, feed_name, metadata.http_status, metadata.record_count,
                     result.attempts, duration_ms, saved.body_path.name)
            if self.publisher is not None:
                self._publish(metadata, result.content, saved.body_path)
        else:
            log.error("[%s/%s] BAŞARISIZ (%d deneme, %d ms): %s",
                      source.system_id, feed_name, result.attempts, duration_ms, metadata.error_message)
        return FetchOutcome(source.system_id, feed_name, collection_id, result.ok, metadata.http_status,
                            metadata.record_count, metadata.error_message, saved.metadata_path, saved.body_path)


def configure_logging(logs_dir: Path, file_name: str = LOG_FILE_NAME) -> None:
    logs_dir.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter("%(asctime)s.%(msecs)03dZ %(levelname)-7s %(name)s: %(message)s",
                                  datefmt="%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime  # log zamanları UTC
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="backslashreplace")
    console = logging.StreamHandler()
    file_handler = logging.FileHandler(logs_dir / file_name, encoding="utf-8")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for handler in (console, file_handler):
        handler.setFormatter(formatter)
        root.addHandler(handler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m src.collectors.collector",
        description="GBFS station_information ve station_status beslemelerini tek seferlik çeker, "
                    "data/raw altına yazar ve Kafka'ya gönderir.",
    )
    parser.add_argument("--no-kafka", action="store_true",
                        help="Kafka'ya gönderme; yalnızca data/raw altına yaz.")
    args = parser.parse_args(argv)

    try:
        sources_config = load_sources()
        settings: Settings = load_settings()
        connection = None
        if not args.no_kafka:
            load_dotenv(PROJECT_ROOT / ".env", override=False)  # mevcut ortam değişkenlerini ezmez
            connection = load_kafka_connection(os.environ)
    except ConfigError as exc:
        print(f"Yapılandırma hatası: {exc}", file=sys.stderr)
        return 2

    configure_logging(settings.logs_dir)
    active = sources_config.active_sources
    if not active:
        log.error("Aktif kaynak yok (sources.yaml).")
        return 2

    log.info("Collector başladı: %d aktif kaynak (%s), GBFS %s", len(active),
             ", ".join(s.system_id for s in active), sources_config.gbfs_version)
    log.info("Toplama aralıkları (bu sürümde scheduler yok, tek seferlik çalışma): "
             "station_status %d sn, station_information %d sn",
             settings.station_status_interval_sec, settings.station_information_interval_sec)
    log.info("HTTP: bağlantı %.0f sn, okuma %.0f sn zaman aşımı, en fazla %d deneme, bekleme tabanı %g sn",
             settings.http.connect_timeout_sec, settings.http.read_timeout_sec,
             settings.http.max_attempts, settings.http.backoff_base_sec)

    publisher = None
    if connection is not None:
        log.info("Kafka: %s, topic'ler %s", connection.bootstrap_servers, ", ".join(settings.kafka.topics.values()))
        publisher = RawFeedPublisher(settings.kafka, connection)
        try:
            publisher.ensure_topics()
        except KafkaUnavailableError as exc:
            log.error("Kafka kullanılamıyor; çekimler yalnızca diske yazılacak: %s", exc)
    else:
        log.info("Kafka devre dışı (--no-kafka); çekimler yalnızca diske yazılacak.")

    client = GBFSClient.from_settings(settings.http)
    try:
        summary = Collector(sources_config, client, RawStorage(settings.raw_dir), publisher=publisher).run_once()
    finally:
        client.close()

    kafka_counts = summary.kafka_per_source()
    for system_id, (ok, failed) in summary.per_source().items():
        line = f"Özet {system_id:<13} başarılı {ok}, başarısız {failed}"
        if publisher is not None:
            sent, not_sent = kafka_counts.get(system_id, (0, 0))
            line += f" | Kafka teslim {sent}, teslim edilemedi {not_sent}"
        log.info(line)
    total_ok = sum(o.ok for o in summary.outcomes)
    log.info("Collector bitti: %d/%d endpoint başarılı. Ham veri: %s",
             total_ok, len(summary.outcomes), settings.raw_dir)
    if publisher is not None:
        delivered = sum(o.kafka_status == KAFKA_DELIVERED for o in summary.outcomes)
        log.info("Kafka: %d/%d mesaj teslim edildi.", delivered, total_ok)
    return 0 if summary.all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
