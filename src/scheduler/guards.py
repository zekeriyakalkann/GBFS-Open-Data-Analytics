"""Sürekli toplama servisinin ortak korumaları: disk eşiği ve Kafka bağlantı kapısı (Gün 8 tasarımı, bölüm 6 ve 8).

DiskGuard
    Her toplama işinden önce proje diskinin boş alanına bakar (shutil.disk_usage). Eşiğin altındaysa yeni
    toplama başlamaz; hiçbir dosya silinmez. Eşiğe ilk düşüşte ERROR, düşük kaldıkça 15 dakikada bir ERROR
    hatırlatması, alan yeniden yeterli olunca INFO loglanır. Toplama, bir sonraki slotta kendiliğinden devam eder.

KafkaGate
    Worker'ların publisher'ları için ortak yeniden bağlanma kuralı. Publisher kullanılamıyorsa
    (ensure_topics başarısız olmuş) yeniden deneme tek bir yerden ve Kafka kapalı bilindiği sürece
    en fazla kafka_reconnect_sec'te bir yapılır. Aynı anda yalnızca bir deneme yapılır; deneme sürerken
    başka bir worker beklemez, Kafka'sız devam eder (kayıt diskte kalır, teslimat failed olur, replay'e kalır).
    Kafka yeniden erişilebilir olunca on_recovered çağrılır (otomatik replay uyandırılır).

    İki ayrı durum tutulur:
      available    son ensure_topics() denemesinin sonucu (bağlantı / topic kontrolü). Producer bir kez
                   oluştuktan sonra bağlantı koparsa librdkafka kendisi yeniden bağlanır; bu alan değişmez.
      delivery_ok  son Kafka teslimatının sonucu (collector işi veya replay). Çalışma sırasındaki kesintiyi
                   gösteren tek alan budur; otomatik replay buna göre ertelenir.
    İkisinden biri değişince on_change çağrılır (status dosyası güncellenir).
"""

from __future__ import annotations

import logging
import shutil
import threading
from pathlib import Path
from typing import Any, Callable

from src.collectors.collector import KAFKA_DELIVERED, KAFKA_FAILED
from src.collectors.raw_storage import format_utc
from src.scheduler.timing import SystemClock

log = logging.getLogger("gbfs.scheduler")

REMINDER_INTERVAL_SEC = 900.0
GIB = 1024**3


def _existing_path(path: Path) -> Path:
    path = Path(path).resolve()
    while not path.exists() and path.parent != path:
        path = path.parent
    return path


class DiskGuard:
    def __init__(self, path: Path | str, min_free_bytes: int, clock: SystemClock | None = None,
                 disk_usage: Callable[[Path], Any] = shutil.disk_usage,
                 reminder_interval_sec: float = REMINDER_INTERVAL_SEC) -> None:
        self.path = Path(path)
        self.min_free_bytes = min_free_bytes
        self.clock = clock or SystemClock()
        self._disk_usage = disk_usage
        self.reminder_interval_sec = reminder_interval_sec
        self._lock = threading.Lock()
        self.blocked = False
        self.free_bytes: int | None = None
        self.blocked_checks = 0
        self._last_error_log: float | None = None
        self._measure_error_logged = False

    def check(self) -> bool:
        """True: yeni toplama başlayabilir. Ölçüm hatasında toplama engellenmez (hata loglanır)."""
        with self._lock:
            try:
                free = int(self._disk_usage(_existing_path(self.path)).free)
            except OSError as exc:
                if not self._measure_error_logged:
                    log.error("Disk boş alanı ölçülemedi (%s: %s); disk koruması bu kontrolde uygulanmadı",
                              type(exc).__name__, exc)
                    self._measure_error_logged = True
                return True
            self._measure_error_logged = False
            self.free_bytes = free
            now = self.clock.monotonic()
            if free < self.min_free_bytes:
                self.blocked_checks += 1
                due = self._last_error_log is None or now - self._last_error_log >= self.reminder_interval_sec
                if not self.blocked or due:
                    log.error("DİSK KORUMASI: boş alan %.2f GiB < eşik %.2f GiB (%s). Yeni toplama başlamıyor; "
                              "hiçbir dosya silinmez. Alan açılınca toplama bir sonraki slotta devam eder.",
                              free / GIB, self.min_free_bytes / GIB, self.path)
                    self._last_error_log = now
                self.blocked = True
                return False
            if self.blocked:
                log.info("Disk koruması kalktı: boş alan %.2f GiB >= eşik %.2f GiB; toplama devam ediyor",
                         free / GIB, self.min_free_bytes / GIB)
            self.blocked = False
            self._last_error_log = None
            return True

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"blocked": self.blocked,
                    "free_bytes": self.free_bytes,
                    "min_free_bytes": self.min_free_bytes,
                    "blocked_checks_total": self.blocked_checks}


class KafkaGate:
    def __init__(self, reconnect_sec: float, clock: SystemClock | None = None,
                 on_recovered: Callable[[str], None] | None = None,
                 on_delivery_failed: Callable[[str], None] | None = None,
                 reminder_interval_sec: float = REMINDER_INTERVAL_SEC,
                 on_change: Callable[[], None] | None = None) -> None:
        self.reconnect_sec = reconnect_sec
        self.clock = clock or SystemClock()
        self.on_recovered = on_recovered or (lambda reason: None)
        self.on_delivery_failed = on_delivery_failed or (lambda reason: None)
        self.on_change = on_change or (lambda: None)
        self.reminder_interval_sec = reminder_interval_sec
        self._probe_lock = threading.Lock()
        self._lock = threading.Lock()
        self.available: bool | None = None          # None: henüz denenmedi
        self.delivery_ok: bool | None = None
        self.last_probe_mono: float | None = None
        self.probes = 0
        self.last_error: str | None = None
        self.last_change_at = None
        self._last_down_log: float | None = None

    def ensure(self, publisher: Any, who: str) -> bool:
        """Publisher kullanılabilir mi; değilse (kurala uygunsa) ensure_topics ile yeniden bağlanmayı dener."""
        if publisher is None:
            return False
        if publisher.available:
            return True
        if not self._probe_lock.acquire(blocking=False):
            return False                         # başka bir worker deniyor; bu iş Kafka'sız devam eder
        try:
            now = self.clock.monotonic()
            with self._lock:
                if (self.available is False and self.last_probe_mono is not None
                        and now - self.last_probe_mono < self.reconnect_sec):
                    return False
                self.last_probe_mono = now
                self.probes += 1
            try:
                publisher.ensure_topics()
            except Exception as exc:              # KafkaUnavailableError veya beklenmeyen hata
                self._set_available(False, f"{type(exc).__name__}: {exc}", who)
                return False
            self._set_available(True, None, who)
            return True
        finally:
            self._probe_lock.release()

    def _notify_change(self) -> None:
        try:
            self.on_change()
        except Exception:
            log.exception("Kafka durum değişikliği bildirilemedi")

    def _set_available(self, ok: bool, error: str | None, who: str) -> None:
        recovered = False
        with self._lock:
            before = (self.available, self.delivery_ok)
            previous = self.available
            self.available = ok
            now = self.clock.monotonic()
            if ok:
                self.last_error = None
                self._last_down_log = None
                if previous is not True:
                    self.last_change_at = self.clock.utc_now()
                    if previous is False:
                        log.info("Kafka yeniden erişilebilir (%s); bekleyen kayıtlar otomatik replay ile gönderilecek",
                                 who)
                        recovered = True
                        self.delivery_ok = None          # kurtarma bir kez bildirilir (teslimat tekrar bildirmez)
                    else:
                        log.info("Kafka erişilebilir (%s)", who)
            else:
                self.last_error = error
                if previous is not False:
                    self.last_change_at = self.clock.utc_now()
                    log.error("Kafka erişilemiyor (%s): %s. Ham veri diske yazılmaya devam ediyor; teslim edilemeyen "
                              "kayıtlar replay'e kalır. Yeniden bağlanma en fazla %g sn'de bir denenir.",
                              who, error, self.reconnect_sec)
                    self._last_down_log = now
                elif self._last_down_log is None or now - self._last_down_log >= self.reminder_interval_sec:
                    log.error("Kafka hâlâ erişilemiyor (%d deneme): %s", self.probes, error)
                    self._last_down_log = now
            changed = before != (self.available, self.delivery_ok)
        if changed:
            self._notify_change()
        if recovered:
            self.on_recovered("kafka_recovered")

    def report_delivery(self, who: str, kafka_status: str, error: str | None) -> None:
        """Bir toplama işinin Kafka sonucunu bildirir (delivered / failed; diğerleri yok sayılır)."""
        if kafka_status not in (KAFKA_DELIVERED, KAFKA_FAILED):
            return
        recovered = failed = False
        with self._lock:
            previous = self.delivery_ok
            if kafka_status == KAFKA_DELIVERED:
                self.delivery_ok = True
                if previous is False:
                    log.info("Kafka teslimatı yeniden başarılı (%s)", who)
                    recovered = True
            else:
                self.delivery_ok = False
                failed = True
                if previous is not False:
                    log.error("Kafka teslimatı başarısız (%s): %s. Kayıt diskte; otomatik replay'e kaldı.", who, error)
            changed = previous != self.delivery_ok
        if changed:
            self._notify_change()
        if failed:
            self.on_delivery_failed("delivery_failed")
        if recovered:
            self.on_recovered("delivery_recovered")

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"available": self.available,
                    "delivery_ok": self.delivery_ok,
                    "probes_total": self.probes,
                    "last_error": self.last_error,
                    "last_change_at": format_utc(self.last_change_at) if self.last_change_at else None}
