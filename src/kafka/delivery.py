"""Kafka teslimat durumu: .meta.json içindeki kafka_delivery bölümünün kuralları.

Durumlar:
    pending   : henüz gönderilmedi veya sonuç kesinleşmedi (başarılı çekimin ilk durumu)
    delivered : broker teslimi onayladı (acks=all)
    failed    : gönderim başarısız; replay ile yeniden denenebilir

Teslim garantisi "en az bir kez"dir (at-least-once). Bir kayıt, broker'a ulaştığı halde onayı
alınamadıysa replay ile ikinci kez gönderilebilir. Mükerrerler collection_id header'ı ile ayırt edilir.
"""

from __future__ import annotations

from typing import Any

from src.collectors.raw_storage import format_utc

PENDING = "pending"
DELIVERED = "delivered"
FAILED = "failed"
REPLAYABLE = frozenset({PENDING, FAILED})


def initial_delivery(topic: str | None) -> dict[str, Any]:
    """Başarılı çekimin metadata'sı ilk yazılırken kullanılan durum."""
    return {
        "status": PENDING,
        "topic": topic,
        "attempts": 0,
        "last_attempt_at": None,
        "delivered_at": None,
        "partition": None,
        "offset": None,
        "error_message": None,
    }


def after_result(previous: dict[str, Any], result: Any) -> dict[str, Any]:
    """Bir gönderim denemesinin sonucunu (producer.DeliveryResult) önceki duruma uygular."""
    updated = dict(previous)
    updated["attempts"] = int(previous.get("attempts") or 0) + 1
    updated["topic"] = result.topic
    if result.attempted_at is not None:
        updated["last_attempt_at"] = format_utc(result.attempted_at)
    if result.ok:
        updated.update(status=DELIVERED, error_message=None, partition=result.partition, offset=result.offset,
                       delivered_at=format_utc(result.delivered_at) if result.delivered_at else None)
    else:
        updated.update(status=FAILED, error_message=result.error, partition=None, offset=None, delivered_at=None)
    return updated


def after_integrity_error(previous: dict[str, Any], error: str) -> dict[str, Any]:
    """Ham dosya doğrulanamadı: mesaj gönderilmedi, deneme sayılmaz."""
    updated = dict(previous)
    updated.update(status=FAILED, error_message=error)
    return updated
