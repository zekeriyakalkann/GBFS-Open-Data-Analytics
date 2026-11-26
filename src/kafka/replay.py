"""Kafka'ya teslim edilmemiş ham GBFS yanıtlarını yeniden gönderir (açıkça çalıştırılan tek seferlik komut).

Proje kök dizininden (PowerShell):
    .\\.venv\\Scripts\\Activate.ps1
    python -m src.kafka.replay              # pending ve failed kayıtları gönder
    python -m src.kafka.replay --dry-run    # yalnızca listele; Kafka'ya bağlanmaz, dosya değiştirmez

Kurallar:
  - Yalnızca başarılı çekimler (raw_file dolu) ve kafka_delivery.status pending/failed olan kayıtlar.
  - Henüz collector tarafından gönderiliyor olabilecek yeni pending kayıtlar --min-age-sec süresi
    dolana kadar atlanır (varsayılan 60 sn).
  - kafka_delivery bölümü olmayan eski kayıtlar (bu özellikten önce yazılanlar) atlanır ve sayılır.
  - Ham dosyanın bayt sayısı ve SHA-256'sı doğrulanır; uyuşmazlıkta mesaj gönderilmez.
  - Mesaj ilk gönderimle aynı topic, anahtar, zaman damgası, header ve değerle üretilir;
    collection_id korunur. Ham JSON dosyası değiştirilmez; yalnızca kafka_delivery güncellenir.
  - Teslim garantisi en az bir kezdir; aşağı akış collection_id ile mükerrerleri ayıklamalıdır.

Çıkış kodları: 0 = gönderilecek kayıt yok veya hepsi teslim edildi, 1 = en az bir kayıt teslim
edilemedi, 2 = yapılandırma hatası.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.collectors.config_loader import PROJECT_ROOT, ConfigError, load_kafka_connection, load_settings
from src.collectors.raw_storage import CollectionMetadata, RawStorage, parse_utc
from src.kafka.delivery import DELIVERED, PENDING, REPLAYABLE, after_integrity_error, after_result
from src.kafka.producer import DeliveryResult, KafkaUnavailableError, RawFeedPublisher, _utc_now

log = logging.getLogger("gbfs.replay")

DEFAULT_MIN_AGE_SEC = 60
DEFAULT_BATCH_SIZE = 100
LOG_FILE_NAME = "replay.log"


@dataclass(frozen=True)
class Candidate:
    metadata_path: Path
    document: dict[str, Any]

    @property
    def collection_id(self) -> str:
        return self.document["collection_metadata"]["collection_id"]

    @property
    def delivery(self) -> dict[str, Any]:
        return self.document["kafka_delivery"]


@dataclass
class ReplaySummary:
    scanned: int = 0
    skipped_failed_fetch: int = 0
    skipped_legacy: int = 0
    skipped_delivered: int = 0
    skipped_recent: int = 0
    unreadable: int = 0
    candidates: list[Candidate] = field(default_factory=list)
    delivered: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)
    integrity_errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failed and not self.integrity_errors


def find_candidates(storage: RawStorage, now: datetime, min_age_sec: float) -> ReplaySummary:
    summary = ReplaySummary()
    for meta_path in storage.iter_metadata_files():
        summary.scanned += 1
        try:
            document = storage.read_metadata(meta_path)
        except (OSError, ValueError) as exc:
            summary.unreadable += 1
            log.error("Metadata okunamadı, atlandı: %s (%s)", meta_path, exc)
            continue
        if document.get("raw_file") is None:
            summary.skipped_failed_fetch += 1  # başarısız API çekimi; Kafka'ya gönderilmez
            continue
        delivery = document.get("kafka_delivery")
        if not isinstance(delivery, dict):
            summary.skipped_legacy += 1
            continue
        status = delivery.get("status")
        if status == DELIVERED:
            summary.skipped_delivered += 1
            continue
        if status not in REPLAYABLE:
            summary.unreadable += 1
            log.error("Bilinmeyen kafka_delivery.status %r, atlandı: %s", status, meta_path)
            continue
        if status == PENDING:
            reference = delivery.get("last_attempt_at") or document["collection_metadata"]["collected_at"]
            if (now - parse_utc(reference)).total_seconds() < min_age_sec:
                summary.skipped_recent += 1
                continue
        summary.candidates.append(Candidate(meta_path, document))
    return summary


class Replayer:
    def __init__(self, storage: RawStorage, publisher: RawFeedPublisher, batch_size: int = DEFAULT_BATCH_SIZE,
                 clock: Callable[[], datetime] = _utc_now) -> None:
        self.storage = storage
        self.publisher = publisher
        self.batch_size = batch_size
        self.clock = clock

    def run(self, summary: ReplaySummary) -> ReplaySummary:
        candidates = summary.candidates
        for start in range(0, len(candidates), self.batch_size):
            self._run_batch(candidates[start:start + self.batch_size], summary)
        return summary

    def _run_batch(self, batch: list[Candidate], summary: ReplaySummary) -> None:
        sent: list[Candidate] = []
        for candidate in batch:
            content, error = self.storage.verify_body(candidate.document)
            if error is not None:
                log.error("[%s] Gönderilmedi: %s", candidate.collection_id, error)
                summary.integrity_errors.append(candidate.collection_id)
                self._update(candidate, after_integrity_error(candidate.delivery, error))
                continue
            metadata = CollectionMetadata.from_dict(candidate.document["collection_metadata"])
            topic = candidate.delivery.get("topic") or self.publisher.topic_for(metadata.feed_name)
            self.publisher.publish(metadata, content, candidate.document["raw_file"]["path"], topic=topic)
            sent.append(candidate)

        results = self.publisher.flush() if sent else {}
        for candidate in sent:
            result = results.get(candidate.collection_id) or DeliveryResult(
                False, candidate.delivery.get("topic") or "", "kafka_result_missing", attempted_at=self.clock())
            self._update(candidate, after_result(candidate.delivery, result))
            if result.ok:
                summary.delivered.append(candidate.collection_id)
                log.info("[%s] Teslim edildi -> %s [partition %s, offset %s] (deneme %d)",
                         candidate.collection_id, result.topic, result.partition, result.offset,
                         int(candidate.delivery.get("attempts") or 0) + 1)
            else:
                summary.failed.append(candidate.collection_id)
                log.error("[%s] Teslim edilemedi: %s", candidate.collection_id, result.error)

    def _update(self, candidate: Candidate, delivery: dict[str, Any]) -> None:
        try:
            self.storage.update_section(candidate.metadata_path, "kafka_delivery", delivery)
        except Exception:
            log.exception("kafka_delivery güncellenemedi: %s", candidate.metadata_path)


def main(argv: list[str] | None = None) -> int:
    from src.collectors.collector import configure_logging  # döngüsel içe aktarmayı önlemek için

    parser = argparse.ArgumentParser(prog="python -m src.kafka.replay",
                                     description="Kafka'ya teslim edilmemiş (pending/failed) ham yanıtları yeniden gönderir.")
    parser.add_argument("--dry-run", action="store_true", help="Yalnızca listele; Kafka'ya bağlanma, dosya değiştirme.")
    parser.add_argument("--min-age-sec", type=float, default=DEFAULT_MIN_AGE_SEC,
                        help=f"Bu süreden yeni pending kayıtları atla (varsayılan {DEFAULT_MIN_AGE_SEC}).")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE,
                        help=f"Bir flush'ta gönderilecek en fazla mesaj (varsayılan {DEFAULT_BATCH_SIZE}).")
    args = parser.parse_args(argv)
    if args.batch_size < 1 or args.min_age_sec < 0:
        parser.error("--batch-size en az 1, --min-age-sec negatif olmamalı")

    try:
        settings = load_settings()
        connection = None
        if not args.dry_run:
            load_dotenv(PROJECT_ROOT / ".env", override=False)
            connection = load_kafka_connection(os.environ)
    except ConfigError as exc:
        print(f"Yapılandırma hatası: {exc}", file=sys.stderr)
        return 2

    configure_logging(settings.logs_dir, LOG_FILE_NAME)
    storage = RawStorage(settings.raw_dir)
    summary = find_candidates(storage, _utc_now(), args.min_age_sec)
    log.info("Tarandı: %d metadata | aday %d | atlandı: teslim edilmiş %d, başarısız çekim %d, "
             "kafka_delivery'siz eski kayıt %d, yeni pending %d, okunamayan %d",
             summary.scanned, len(summary.candidates), summary.skipped_delivered, summary.skipped_failed_fetch,
             summary.skipped_legacy, summary.skipped_recent, summary.unreadable)

    if args.dry_run:
        for c in summary.candidates:
            log.info("  aday: %s %s/%s status=%s attempts=%s", c.collection_id,
                     c.document["collection_metadata"]["system_id"], c.document["collection_metadata"]["feed_name"],
                     c.delivery.get("status"), c.delivery.get("attempts"))
        return 0
    if not summary.candidates:
        log.info("Gönderilecek kayıt yok.")
        return 0

    publisher = RawFeedPublisher(settings.kafka, connection)
    try:
        publisher.ensure_topics()
    except KafkaUnavailableError as exc:
        log.error("Kafka kullanılamıyor; adaylar failed olarak işaretlenecek: %s", exc)
    Replayer(storage, publisher, batch_size=args.batch_size).run(summary)
    log.info("Replay bitti: teslim %d, teslim edilemedi %d, bütünlük hatası %d",
             len(summary.delivered), len(summary.failed), len(summary.integrity_errors))
    return 0 if summary.ok else 1


if __name__ == "__main__":
    sys.exit(main())
