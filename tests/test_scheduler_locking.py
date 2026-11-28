"""Kilit testleri. İkinci örnek ve çökme senaryoları gerçek alt süreçlerle denenir."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from src.scheduler.locking import AlreadyLockedError, LockError, SingleInstanceLock

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SUBPROCESS_TIMEOUT_SEC = 30

# Kilidi alır, "LOCKED" yazar ve stdin kapanana (veya süreç öldürülene) kadar bekler.
HOLDER = textwrap.dedent("""
    import sys
    sys.path.insert(0, sys.argv[2])
    from src.scheduler.locking import SingleInstanceLock
    lock = SingleInstanceLock(sys.argv[1])
    lock.acquire()
    print("LOCKED", flush=True)
    sys.stdin.read()
""")

# Kilidi almayı dener; sonucu yazar.
TRY_ACQUIRE = textwrap.dedent("""
    import sys
    sys.path.insert(0, sys.argv[2])
    from src.scheduler.locking import AlreadyLockedError, SingleInstanceLock
    try:
        SingleInstanceLock(sys.argv[1]).acquire()
    except AlreadyLockedError:
        print("REFUSED")
    else:
        print("ACQUIRED")
""")


def start_holder(lock_path: Path) -> subprocess.Popen:
    proc = subprocess.Popen([sys.executable, "-c", HOLDER, str(lock_path), str(PROJECT_ROOT)],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert proc.stdout.readline().strip() == "LOCKED"
    return proc


def try_acquire_in_subprocess(lock_path: Path) -> str:
    result = subprocess.run([sys.executable, "-c", TRY_ACQUIRE, str(lock_path), str(PROJECT_ROOT)],
                            capture_output=True, text=True, timeout=SUBPROCESS_TIMEOUT_SEC, check=True)
    return result.stdout.strip()


def test_acquire_and_release(tmp_path):
    lock = SingleInstanceLock(tmp_path / "service.lock")
    lock.acquire()
    assert lock.held
    lock.release()
    assert not lock.held
    lock.release()   # ikinci bırakma bir şey yapmaz


def test_creates_parent_directory(tmp_path):
    path = tmp_path / "logs" / "nested" / "service.lock"
    with SingleInstanceLock(path):
        assert path.exists()


def test_second_lock_in_same_process_is_refused(tmp_path):
    path = tmp_path / "service.lock"
    with SingleInstanceLock(path):
        with pytest.raises(AlreadyLockedError, match="Başka bir örnek"):
            SingleInstanceLock(path).acquire()


def test_same_object_cannot_acquire_twice(tmp_path):
    with SingleInstanceLock(tmp_path / "service.lock") as lock:
        with pytest.raises(LockError, match="zaten tutuluyor"):
            lock.acquire()


def test_second_process_is_refused_while_first_holds_lock(tmp_path):
    path = tmp_path / "service.lock"
    holder = start_holder(path)
    try:
        assert try_acquire_in_subprocess(path) == "REFUSED"
        with pytest.raises(AlreadyLockedError):
            SingleInstanceLock(path).acquire()
    finally:
        holder.stdin.close()
        holder.wait(timeout=SUBPROCESS_TIMEOUT_SEC)


def test_lock_is_released_when_holder_exits(tmp_path):
    path = tmp_path / "service.lock"
    holder = start_holder(path)
    holder.stdin.close()   # normal çıkış; release() çağrılmadan
    assert holder.wait(timeout=SUBPROCESS_TIMEOUT_SEC) == 0
    assert try_acquire_in_subprocess(path) == "ACQUIRED"


def test_lock_is_released_when_holder_is_killed(tmp_path):
    """Çökme: süreç zorla sonlandırılır (Windows: TerminateProcess). Bayat kilit kalmaz."""
    path = tmp_path / "service.lock"
    holder = start_holder(path)
    holder.kill()
    holder.wait(timeout=SUBPROCESS_TIMEOUT_SEC)
    holder.stdin.close()
    holder.stdout.close()
    assert path.exists()   # dosya kalır; kilit kalmaz
    with SingleInstanceLock(path) as lock:
        assert lock.held


def test_release_after_context_allows_reacquire(tmp_path):
    path = tmp_path / "service.lock"
    with SingleInstanceLock(path):
        pass
    with SingleInstanceLock(path) as lock:
        assert lock.held


def test_existing_file_content_is_not_truncated(tmp_path):
    path = tmp_path / "service.lock"
    path.write_bytes(b"onceki")
    with SingleInstanceLock(path):
        pass
    assert path.read_bytes() == b"onceki"


def test_unopenable_path_raises_lock_error(tmp_path):
    directory = tmp_path / "bir_dizin"
    directory.mkdir()
    with pytest.raises(LockError, match="açılamadı") as info:
        SingleInstanceLock(directory).acquire()
    assert not isinstance(info.value, AlreadyLockedError)
