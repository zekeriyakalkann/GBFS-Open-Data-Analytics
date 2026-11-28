"""Zamanlayıcı süreçleri için günlük UTC log dosyaları (Gün 8 tasarımı, bölüm 9).

Dosya adı: logs/{prefix}-YYYYMMDD.log (tarih UTC, kaydın oluşturulma anından).

- Dosya yeniden adlandırılmaz. Yeni günün ilk kaydında yeni dosya açılır. Bu yüzden Windows'ta
  dosya başka bir süreçte açıkken (ör. Get-Content -Wait) rollover başarısız olmaz; standart
  TimedRotatingFileHandler bu durumda yeniden adlandırma hatası verir.
- Saklama: bugün dahil son retention_days günün dosyaları kalır. Daha eskiler açılışta ve her gün
  değişiminde silinir. Yalnızca tam olarak {prefix}-YYYYMMDD.log biçimindeki dosyalara dokunulur;
  logs/collector.log, logs/replay.log ve başka önekli dosyalar etkilenmez.
- Silinemeyen dosya (Windows: başka süreçte açık) atlanır, bir sonraki temizlikte yeniden denenir.
- Kayıtlar dosyaya geldiği sırayla yazılır; günü geride kalmış geç bir kayıt (başka iş parçacığı)
  eski dosyayı yeniden açmaz, açık olan dosyaya yazılır.
"""

from __future__ import annotations

import logging
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import TextIO

LOG_FORMAT = "%(asctime)s.%(msecs)03dZ %(levelname)-7s %(name)s: %(message)s"   # collector.py ile aynı biçim
LOG_DATE_FORMAT = "%Y-%m-%dT%H:%M:%S"
_PREFIX = re.compile(r"^[a-z0-9_]+$")


def make_formatter() -> logging.Formatter:
    formatter = logging.Formatter(LOG_FORMAT, datefmt=LOG_DATE_FORMAT)
    formatter.converter = time.gmtime   # log zamanları UTC
    return formatter


def _validate_prefix(prefix: str) -> str:
    if not _PREFIX.match(prefix):
        raise ValueError(f"Geçersiz log öneki {prefix!r}: yalnızca küçük harf, rakam ve alt çizgi")
    return prefix


def log_file_name(prefix: str, day: date) -> str:
    return f"{_validate_prefix(prefix)}-{day:%Y%m%d}.log"


def _file_pattern(prefix: str) -> re.Pattern[str]:
    return re.compile(rf"^{re.escape(_validate_prefix(prefix))}-(\d{{8}})\.log$")


@dataclass
class CleanupResult:
    deleted: list[Path] = field(default_factory=list)
    failed: list[tuple[Path, str]] = field(default_factory=list)


def cleanup_old_logs(logs_dir: Path | str, prefix: str, retention_days: int, today: date) -> CleanupResult:
    """{prefix}-YYYYMMDD.log dosyalarından tarihi today − (retention_days − 1) günden eski olanları siler."""
    if isinstance(retention_days, bool) or not isinstance(retention_days, int) or retention_days < 1:
        raise ValueError(f"retention_days pozitif tamsayı olmalı (değer: {retention_days!r})")
    oldest_kept = today - timedelta(days=retention_days - 1)
    pattern = _file_pattern(prefix)
    result = CleanupResult()
    directory = Path(logs_dir)
    if not directory.is_dir():
        return result
    for path in sorted(directory.iterdir()):
        match = pattern.match(path.name)
        if not match or not path.is_file():
            continue
        try:
            file_day = datetime.strptime(match.group(1), "%Y%m%d").date()
        except ValueError:
            continue   # 20261399 gibi geçersiz tarih: bizim dosyamız değil
        if file_day >= oldest_kept:
            continue
        try:
            path.unlink()
            result.deleted.append(path)
        except OSError as exc:
            result.failed.append((path, f"{type(exc).__name__}: {exc}"))
    return result


class DailyUtcFileHandler(logging.Handler):
    """Her UTC günü için ayrı dosyaya ekleme modunda yazan handler."""

    def __init__(self, logs_dir: Path | str, prefix: str, retention_days: int,
                 encoding: str = "utf-8") -> None:
        super().__init__()
        self.logs_dir = Path(logs_dir)
        self.prefix = _validate_prefix(prefix)
        if isinstance(retention_days, bool) or not isinstance(retention_days, int) or retention_days < 1:
            raise ValueError(f"retention_days pozitif tamsayı olmalı (değer: {retention_days!r})")
        self.retention_days = retention_days
        self.encoding = encoding
        self.current_day: date | None = None
        self._stream: TextIO | None = None

    @property
    def current_path(self) -> Path | None:
        return self.logs_dir / log_file_name(self.prefix, self.current_day) if self.current_day else None

    def _open(self, day: date) -> None:
        if self._stream is not None:
            self._stream.close()
            self._stream = None
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.current_day = day
        self._stream = open(self.logs_dir / log_file_name(self.prefix, day), "a", encoding=self.encoding)
        result = cleanup_old_logs(self.logs_dir, self.prefix, self.retention_days, day)
        for path, error in result.failed:
            # Kendi handler'ımıza yazmak özyineleme yaratır; doğrudan dosyaya not düşülür.
            self._stream.write(f"# eski log silinemedi: {path.name} ({error})\n")

    def emit(self, record: logging.LogRecord) -> None:
        try:
            day = datetime.fromtimestamp(record.created, tz=timezone.utc).date()
            if self.current_day is None or day > self.current_day:
                self._open(day)
            assert self._stream is not None
            self._stream.write(self.format(record) + "\n")
            self._stream.flush()
        except Exception:
            self.handleError(record)

    def close(self) -> None:
        self.acquire()
        try:
            if self._stream is not None:
                self._stream.close()
                self._stream = None
        finally:
            self.release()
            super().close()


def configure_daily_logging(logs_dir: Path | str, prefix: str, retention_days: int, *,
                            console: bool = True, level: int = logging.INFO,
                            root: logging.Logger | None = None) -> DailyUtcFileHandler:
    """Kök logger'a günlük dosya handler'ı (ve isteğe bağlı konsol) ekler.

    Aynı dizin ve önek için ikinci kez çağrılırsa yeni handler eklenmez, mevcut olan döndürülür.
    collector.configure_logging (logs/collector.log) ve replay (logs/replay.log) bu fonksiyonu kullanmaz;
    onların davranışı değişmez.
    """
    root = root or logging.getLogger()
    logs_dir = Path(logs_dir)
    for handler in root.handlers:
        if (isinstance(handler, DailyUtcFileHandler) and handler.prefix == prefix
                and handler.logs_dir == logs_dir):
            return handler
    formatter = make_formatter()
    file_handler = DailyUtcFileHandler(logs_dir, prefix, retention_days)
    file_handler.setFormatter(formatter)
    root.addHandler(file_handler)
    if console:
        for stream in (sys.stdout, sys.stderr):
            if hasattr(stream, "reconfigure"):
                stream.reconfigure(errors="backslashreplace")
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        root.addHandler(console_handler)
    root.setLevel(level)
    return file_handler
