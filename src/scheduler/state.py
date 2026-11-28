"""Zamanlayıcı durumu: ham veriden son çekimi bulma ve operasyonel status dosyaları (Gün 8 tasarımı, bölüm 5 ve 9).

Son çekim
    Zamanlayıcı ayrı bir durum dosyası tutmaz; tek doğru kaynak data/raw'daki .meta.json kayıtlarıdır.
    Başarılı çekim = raw_file bölümü dolu kayıt (gövde diske yazılmış). kafka_delivery bölümüne
    bakılmaz: Kafka'ya teslim edilememiş bir çekim de başarılı bir toplamadır (replay'e kalır).
    Dosya adları collected_at ile başladığı için ada göre sondan geriye bakılır; kayıt bulununca durulur.
    Hiçbir dosya değiştirilmez.

Status dosyaları
    logs/status/collector.json ve logs/status/spark.json: yalnızca operasyonel durum (son çalışma,
    ardışık hata sayısı vb.). Veri değildir, veri sözleşmesinin parçası değildir; data/ altına yazılmaz,
    ham veya işlenmiş katmana alan eklemek için kullanılmaz. Her yazım atomiktir (geçici dosya + os.replace).
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Mapping

from src.collectors.raw_storage import METADATA_SUFFIX, RawStorage, format_utc, parse_utc

log = logging.getLogger("gbfs.scheduler.state")

STATUS_SUBDIR = "status"
STATUS_SCHEMA_VERSION = 1
COMPONENT_COLLECTOR = "collector"
COMPONENT_SPARK = "spark"
STATUS_FILE_NAMES = {COMPONENT_COLLECTOR: "collector.json", COMPONENT_SPARK: "spark.json"}

# Windows'ta hedef dosya başka bir süreçte açıkken os.replace PermissionError verebilir (paylaşım ihlali).
REPLACE_ATTEMPTS = 5
REPLACE_RETRY_DELAY_SEC = 0.05


# --------------------------------------------------------------------------- son çekim


@dataclass(frozen=True)
class LastCollection:
    collection_id: str
    collected_at: datetime
    metadata_path: Path


@dataclass(frozen=True)
class LastCollectionScan:
    """find_last_collection sonucu: bulunan kayıt ve tarama sayaçları (loglama için)."""

    found: LastCollection | None
    scanned: int              # okunan .meta.json sayısı
    skipped_failed: int       # raw_file'ı boş (başarısız çekim) olduğu için atlanan
    unreadable: int           # okunamayan veya beklenen yapıda olmayan


def find_last_collection(raw_dir: Path | str, system_id: str, feed_name: str, *,
                         successful_only: bool = True) -> LastCollectionScan:
    """data/raw/{system_id}/{feed_name}/ altındaki en yeni çekim kaydı.

    successful_only=True: raw_file dolu olan son kayıt (SI ilk çalışma hesabı).
    successful_only=False: başarılı veya başarısız son kayıt (kesinti tahmini).
    Okunamayan kayıt atlanır ve loglanır; dizin yoksa found=None.
    """
    directory = Path(raw_dir) / system_id / feed_name
    try:
        with os.scandir(directory) as entries:
            names = [e.name for e in entries if e.name.endswith(METADATA_SUFFIX) and e.is_file()]
    except FileNotFoundError:
        return LastCollectionScan(None, 0, 0, 0)
    scanned = skipped_failed = unreadable = 0
    for name in sorted(names, reverse=True):
        path = directory / name
        scanned += 1
        try:
            document = RawStorage.read_metadata(path)
            metadata = document["collection_metadata"]
            collected_at = parse_utc(metadata["collected_at"])
            collection_id = metadata["collection_id"]
            raw_file = document.get("raw_file")
        except (OSError, ValueError, KeyError, TypeError) as exc:
            unreadable += 1
            log.warning("Metadata okunamadı, atlandı: %s (%s: %s)", path, type(exc).__name__, exc)
            continue
        if successful_only and not (isinstance(raw_file, Mapping) and raw_file.get("path")):
            skipped_failed += 1
            continue
        return LastCollectionScan(LastCollection(collection_id, collected_at, path), scanned, skipped_failed,
                                  unreadable)
    return LastCollectionScan(None, scanned, skipped_failed, unreadable)


# --------------------------------------------------------------------------- atomik JSON


def write_json_atomic(path: Path | str, document: Any, *, attempts: int = REPLACE_ATTEMPTS,
                      retry_delay_sec: float = REPLACE_RETRY_DELAY_SEC,
                      sleep: Callable[[float], None] = time.sleep) -> None:
    """JSON'u aynı dizinde geçici dosyaya yazar, fsync eder ve os.replace ile yerine koyar.

    Okuyan taraf her zaman ya eski ya yeni dosyanın tamamını görür. os.replace PermissionError verirse
    (Windows: dosya başka süreçte açık) kısa aralıklarla yeniden denenir; son denemenin hatası fırlatılır.
    Geçici dosya hata durumunda silinir.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(document, ensure_ascii=False, indent=2).encode("utf-8")
    tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with open(tmp, "xb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        for attempt in range(1, attempts + 1):
            try:
                os.replace(tmp, path)
                return
            except PermissionError:
                if attempt == attempts:
                    raise
                sleep(retry_delay_sec)
    finally:
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)


# --------------------------------------------------------------------------- status dosyaları


def _fmt(value: datetime | None) -> str | None:
    return format_utc(value) if value is not None else None


@dataclass
class JobStatus:
    """Bir zamanlanmış işin operasyonel durumu (status dosyasında jobs[ad])."""

    last_scheduled_at: datetime | None = None
    last_started_at: datetime | None = None
    last_finished_at: datetime | None = None
    last_ok_at: datetime | None = None
    last_ok: bool | None = None
    consecutive_failures: int = 0
    skipped_slots_total: int = 0
    last_error: str | None = None
    next_scheduled_at: datetime | None = None
    runs_total: int = 0
    failures_total: int = 0
    disk_skipped_total: int = 0
    last_duration_ms: int | None = None
    last_kafka_status: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for key, value in data.items():
            if isinstance(value, datetime):
                data[key] = _fmt(value)
        return data


def status_path(logs_dir: Path | str, component: str) -> Path:
    if component not in STATUS_FILE_NAMES:
        raise ValueError(f"Bilinmeyen bileşen {component!r}; {sorted(STATUS_FILE_NAMES)} değerlerinden biri olmalı")
    return Path(logs_dir) / STATUS_SUBDIR / STATUS_FILE_NAMES[component]


def build_status_document(component: str, updated_at: datetime, jobs: Mapping[str, JobStatus],
                          extra: Mapping[str, Any] | None = None, pid: int | None = None) -> dict[str, Any]:
    if component not in STATUS_FILE_NAMES:
        raise ValueError(f"Bilinmeyen bileşen {component!r}")
    document: dict[str, Any] = {
        "component": component,
        "schema_version": STATUS_SCHEMA_VERSION,
        "updated_at": format_utc(updated_at),
        "pid": os.getpid() if pid is None else pid,
        "jobs": {name: job.to_dict() for name, job in sorted(jobs.items())},
    }
    if extra:
        overlap = set(extra) & set(document)
        if overlap:
            raise ValueError(f"extra, ayrılmış alanları içeremez: {sorted(overlap)}")
        document.update(extra)
    return document


def write_status(logs_dir: Path | str, component: str, updated_at: datetime, jobs: Mapping[str, JobStatus],
                 extra: Mapping[str, Any] | None = None) -> Path:
    """Bileşenin status dosyasını atomik olarak yazar. Collector ve Spark ayrı dosyalardadır."""
    path = status_path(logs_dir, component)
    write_json_atomic(path, build_status_document(component, updated_at, jobs, extra))
    return path


def read_status(logs_dir: Path | str, component: str) -> dict[str, Any] | None:
    """Status dosyasını okur; yoksa None."""
    path = status_path(logs_dir, component)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
