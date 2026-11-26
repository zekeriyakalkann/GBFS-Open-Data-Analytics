"""Orijinal GBFS yanıtlarını ve çekim metadata'sını data/raw altında saklar (sözleşme 9.4).

Dizin düzeni:
    {raw_dir}/{system_id}/{feed_name}/{YYYYMMDDTHHMMSSffffffZ}_{collection_id}.json       yanıt gövdesi
    {raw_dir}/{system_id}/{feed_name}/{YYYYMMDDTHHMMSSffffffZ}_{collection_id}.meta.json  metadata

- Gövde, sunucudan gelen baytlarla birebir yazılır; JSON yeniden biçimlendirilmez.
- Başarısız çekimde gövde dosyası oluşmaz; yalnızca metadata yazılır (sözleşme 5. bölüm).
- Yazım atomiktir: önce geçici dosyaya yazılır, sonra yerine taşınır. Metadata gövdeden sonra
  yazılır; bir çekimin kaydı ancak .meta.json dosyası varsa tamamdır.
- Metadata bölümleri: collection_metadata, raw_file, fetch (değişmez) ve kafka_delivery
  (yalnızca bu bölüm sonradan, atomik olarak güncellenir). Gövde dosyası hiçbir zaman yeniden yazılmaz.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

METADATA_SUFFIX = ".meta.json"
BODY_SUFFIX = ".json"
# Oluşturulduktan sonra değiştirilmeyen metadata bölümleri.
IMMUTABLE_SECTIONS = frozenset({"collection_metadata", "raw_file", "fetch"})


def format_utc(dt: datetime) -> str:
    """ISO 8601 UTC, mikrosaniye hassasiyetli: 2026-11-26T19:30:12.345678Z"""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_utc(value: str) -> datetime:
    """format_utc çıktısını geri çevirir."""
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def _file_timestamp(dt: datetime) -> str:
    """Windows dosya adlarında ':' kullanılamadığı için sıkıştırılmış biçim."""
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


@dataclass(frozen=True)
class CollectionMetadata:
    """Sözleşme 5. bölümdeki Collection Metadata alanları (aynı adlar ve anlamlar)."""

    collection_id: str
    system_id: str
    feed_name: str
    feed_url: str
    gbfs_version: str | None
    language: str | None
    collected_at: datetime
    http_status: int | None
    source_last_updated: datetime | None
    ttl: int | None
    record_count: int | None
    error_message: str | None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["collected_at"] = format_utc(self.collected_at)
        data["source_last_updated"] = (
            format_utc(self.source_last_updated) if self.source_last_updated is not None else None
        )
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CollectionMetadata":
        values = dict(data)
        values["collected_at"] = parse_utc(values["collected_at"])
        if values.get("source_last_updated") is not None:
            values["source_last_updated"] = parse_utc(values["source_last_updated"])
        return cls(**values)


@dataclass(frozen=True)
class SavedRecord:
    metadata_path: Path
    body_path: Path | None


def _atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with open(tmp, "xb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise


class RawStorage:
    def __init__(self, raw_dir: Path | str) -> None:
        self.raw_dir = Path(raw_dir)

    def paths_for(self, metadata: CollectionMetadata) -> tuple[Path, Path]:
        directory = self.raw_dir / metadata.system_id / metadata.feed_name
        stem = f"{_file_timestamp(metadata.collected_at)}_{metadata.collection_id}"
        return directory / f"{stem}{BODY_SUFFIX}", directory / f"{stem}{METADATA_SUFFIX}"

    def save(
        self,
        metadata: CollectionMetadata,
        content: bytes | None,
        fetch_info: dict[str, Any] | None = None,
        kafka_delivery: dict[str, Any] | None = None,
    ) -> SavedRecord:
        """Gövdeyi (varsa) ve metadata'yı yazar. Var olan dosyanın üzerine yazmaz.

        kafka_delivery yalnızca başarılı çekimde verilebilir; başarısız çekimde null yazılır.
        """
        if metadata.error_message is not None and content is not None:
            raise ValueError("Başarısız çekimin gövdesi ham veri olarak kaydedilmez.")
        if metadata.error_message is None and content is None:
            raise ValueError("Başarılı çekim için gövde gerekli.")
        if content is None and kafka_delivery is not None:
            raise ValueError("Başarısız çekim Kafka'ya gönderilmez; kafka_delivery verilemez.")

        body_path, meta_path = self.paths_for(metadata)
        for path in (body_path, meta_path):
            if path.exists():
                raise FileExistsError(f"Dosya zaten var, üzerine yazılmaz: {path}")
        body_path.parent.mkdir(parents=True, exist_ok=True)

        raw_file: dict[str, Any] | None = None
        if content is not None:
            _atomic_write(body_path, content)
            raw_file = {
                "path": body_path.relative_to(self.raw_dir).as_posix(),
                "bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }

        document = {
            "collection_metadata": metadata.to_dict(),
            "raw_file": raw_file,
            "fetch": fetch_info or {},
            "kafka_delivery": kafka_delivery,
        }
        _write_document(meta_path, document)
        return SavedRecord(metadata_path=meta_path, body_path=body_path if content is not None else None)

    # ------------------------------------------------------------------ metadata okuma/güncelleme

    def iter_metadata_files(self) -> list[Path]:
        return sorted(self.raw_dir.rglob(f"*{METADATA_SUFFIX}"))

    @staticmethod
    def read_metadata(meta_path: Path) -> dict[str, Any]:
        document = json.loads(Path(meta_path).read_text(encoding="utf-8"))
        if not isinstance(document, dict) or "collection_metadata" not in document:
            raise ValueError(f"Geçerli bir metadata dosyası değil: {meta_path}")
        return document

    def update_section(self, meta_path: Path, section: str, value: Any) -> dict[str, Any]:
        """Tek bir değiştirilebilir bölümü atomik olarak günceller; diğer bölümler aynen korunur."""
        if section in IMMUTABLE_SECTIONS:
            raise ValueError(f"'{section}' bölümü değiştirilemez.")
        document = self.read_metadata(meta_path)
        document[section] = value
        _write_document(Path(meta_path), document)
        return document

    def verify_body(self, document: dict[str, Any]) -> tuple[bytes | None, str | None]:
        """Ham gövdeyi okur ve bayt sayısı ile SHA-256'yı metadata'yla karşılaştırır. (içerik, hata)"""
        raw_file = document.get("raw_file")
        if not raw_file:
            return None, "integrity_error: metadata'da raw_file yok"
        body_path = self.raw_dir / raw_file["path"]
        if not body_path.resolve().is_relative_to(self.raw_dir.resolve()):
            return None, f"integrity_error: raw_file yolu ham veri klasörünün dışında: {raw_file['path']}"
        if not body_path.is_file():
            return None, f"integrity_error: ham dosya bulunamadı: {raw_file['path']}"
        content = body_path.read_bytes()
        if len(content) != raw_file["bytes"] or hashlib.sha256(content).hexdigest() != raw_file["sha256"]:
            return None, f"integrity_error: SHA-256/bayt uyuşmazlığı: {raw_file['path']}"
        return content, None


def _write_document(path: Path, document: dict[str, Any]) -> None:
    _atomic_write(path, json.dumps(document, ensure_ascii=False, indent=2).encode("utf-8"))
