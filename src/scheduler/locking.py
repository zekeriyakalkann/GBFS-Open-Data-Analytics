"""Tek servis örneği için işletim sistemi düzeyinde dosya kilidi (Gün 8 tasarımı, bölüm 4).

Windows'ta msvcrt.locking, Linux/macOS'ta fcntl.flock kullanılır. Kilidi tutan dosya tanıtıcısıdır;
süreç kapanınca veya çökünce işletim sistemi kilidi kendiliğinden bırakır. Bu yüzden bayat kilit
olmaz ve PID dosyası tutulmaz.

- Kilit dosyası silinmez: kilidin göstergesi dosyanın varlığı değil, işletim sistemi kilididir.
  (Windows'ta açık bir dosya silinemez; silmek de başka bir sürecin kilidiyle yarış yaratırdı.)
- Kilit engellemeden denenir: başka bir örnek tutuyorsa AlreadyLockedError fırlatılır, beklenmez.
- Dosyaya bir şey yazılmaz; Windows'ta kilitli bayt başka süreçlerden okunamaz.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from types import TracebackType

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

LOCK_REGION_BYTES = 1


class LockError(RuntimeError):
    """Kilit dosyası açılamadı veya kilit beklenmedik biçimde kullanıldı."""


class AlreadyLockedError(LockError):
    """Kilit başka bir süreç (veya aynı süreçteki başka bir tanıtıcı) tarafından tutuluyor."""


def _try_lock(fd: int) -> bool:
    if sys.platform == "win32":
        os.lseek(fd, 0, os.SEEK_SET)
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, LOCK_REGION_BYTES)
        except OSError:
            return False
        return True
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (BlockingIOError, PermissionError):
        return False
    return True


def _unlock(fd: int) -> None:
    if sys.platform == "win32":
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, LOCK_REGION_BYTES)
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)


class SingleInstanceLock:
    """Kullanım:

        with SingleInstanceLock(logs_dir / "collector_service.lock"):
            ...  # servis

    veya acquire()/release(). acquire() kilidi alamazsa AlreadyLockedError fırlatır.
    """

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self._fd: int | None = None

    @property
    def held(self) -> bool:
        return self._fd is not None

    def acquire(self) -> None:
        if self._fd is not None:
            raise LockError(f"Kilit bu nesne tarafından zaten tutuluyor: {self.path}")
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            # O_CREAT, O_TRUNC olmadan: var olan dosya kesilmez, başka bir örneğin dosyasına dokunulmaz.
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0), 0o644)
        except OSError as exc:
            raise LockError(f"Kilit dosyası açılamadı: {self.path} ({type(exc).__name__}: {exc})") from exc
        if not _try_lock(fd):
            os.close(fd)
            raise AlreadyLockedError(
                f"Başka bir örnek çalışıyor; kilit alınamadı: {self.path}. "
                "Önce çalışan örneği durdurun (kilit, süreç kapanınca kendiliğinden kalkar).")
        self._fd = fd

    def release(self) -> None:
        """Kilidi bırakır ve dosyayı kapatır. Kilit tutulmuyorsa bir şey yapmaz."""
        fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            _unlock(fd)
        finally:
            os.close(fd)   # kapanış kilidi her durumda bırakır

    def __enter__(self) -> "SingleInstanceLock":
        self.acquire()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None,
                 tb: TracebackType | None) -> None:
        self.release()
