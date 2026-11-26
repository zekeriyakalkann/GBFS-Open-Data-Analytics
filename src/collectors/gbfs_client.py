"""GBFS beslemeleri için HTTP istemcisi: zaman aşımı, sınırlı retry ve JSON doğrulaması.

Retry yalnızca geçici durumlarda yapılır:
  - bağlantı hatası, bağlantı/okuma zaman aşımı, yarıda kesilen yanıt
  - HTTP 429, 502, 503, 504
Diğer HTTP durumları (ör. 404, 500) ve geçersiz JSON tekrar denenmez.
Deneme sayısı ve bekleme tabanı settings.yaml'dan gelir (http_max_attempts, http_backoff_base_sec).
Sözleşme 10.1 (kural 4): başarısız çekim zaten bir sonraki toplama döngüsünde yeniden denenir.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

import requests

from src.collectors.config_loader import HttpSettings

log = logging.getLogger(__name__)

RETRYABLE_STATUS = frozenset({429, 502, 503, 504})
MAX_RETRY_AFTER_SEC = 30.0
USER_AGENT = "gbfs-collector/0.1 (ders projesi; python-requests)"
_MAX_ERROR_LEN = 300


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class FetchResult:
    """Tek bir besleme çekiminin sonucu.

    content yalnızca başarılı çekimde doludur ve sunucunun gönderdiği gövdedir
    (HTTP aktarım sıkıştırması açılmış, başka değişiklik yok).
    """

    url: str
    ok: bool
    http_status: int | None
    received_at: datetime
    attempts: int
    content: bytes | None = None
    payload: dict[str, Any] | None = None
    error_message: str | None = None
    warnings: tuple[str, ...] = field(default_factory=tuple)


def _short(text: str) -> str:
    return text if len(text) <= _MAX_ERROR_LEN else text[: _MAX_ERROR_LEN - 3] + "..."


def _retry_after_seconds(response: requests.Response) -> float | None:
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        return None  # HTTP tarih biçimi desteklenmez; varsayılan bekleme kullanılır.
    return seconds if seconds >= 0 else None


def validate_gbfs_payload(content: bytes, data_list_key: str | None) -> tuple[dict[str, Any] | None, str | None]:
    """Gövdeyi JSON olarak çözer ve GBFS zarfını kontrol eder. (payload, hata) döndürür."""
    try:
        payload = json.loads(content)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, _short(f"invalid_json: {exc}")
    if not isinstance(payload, dict):
        return None, f"invalid_gbfs: üst düzey JSON nesne değil ({type(payload).__name__})"
    if "last_updated" not in payload:
        return None, "invalid_gbfs: 'last_updated' alanı yok"
    data = payload.get("data")
    if not isinstance(data, dict):
        return None, "invalid_gbfs: 'data' alanı yok veya nesne değil"
    if data_list_key is not None and not isinstance(data.get(data_list_key), list):
        return None, f"invalid_gbfs: 'data.{data_list_key}' alanı yok veya liste değil"
    return payload, None


class GBFSClient:
    def __init__(
        self,
        connect_timeout_sec: float,
        read_timeout_sec: float,
        *,
        max_attempts: int,
        backoff_base_sec: float,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts en az 1 olmalı")
        self.timeout = (connect_timeout_sec, read_timeout_sec)
        self.max_attempts = max_attempts
        self.backoff_base_sec = backoff_base_sec
        self._sleep = sleep
        self._clock = clock
        if session is None:
            session = requests.Session()
            session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
        self.session = session

    @classmethod
    def from_settings(cls, http: HttpSettings, **kwargs: Any) -> "GBFSClient":
        """Zaman aşımı ve retry değerlerini settings.yaml'ın http bölümünden alır."""
        return cls(
            http.connect_timeout_sec,
            http.read_timeout_sec,
            max_attempts=http.max_attempts,
            backoff_base_sec=http.backoff_base_sec,
            **kwargs,
        )

    def close(self) -> None:
        self.session.close()

    def _backoff(self, attempt: int, response: requests.Response | None) -> float:
        delay = self.backoff_base_sec * (2 ** (attempt - 1))
        if response is not None and response.status_code in (429, 503):
            retry_after = _retry_after_seconds(response)
            if retry_after is not None:
                delay = max(delay, retry_after)
        return min(delay, MAX_RETRY_AFTER_SEC)

    def fetch(self, url: str, data_list_key: str | None = None) -> FetchResult:
        """URL'yi çeker. Hata durumunda istisna fırlatmaz; ok=False olan bir sonuç döndürür."""
        for attempt in range(1, self.max_attempts + 1):
            response: requests.Response | None = None
            status: int | None = None
            try:
                response = self.session.get(url, timeout=self.timeout)
                received_at = self._clock()
            except requests.exceptions.Timeout as exc:
                received_at = self._clock()
                error, retryable = _short(f"timeout: {type(exc).__name__}: {exc}"), True
            except (requests.exceptions.ConnectionError, requests.exceptions.ChunkedEncodingError) as exc:
                received_at = self._clock()
                error, retryable = _short(f"connection_error: {type(exc).__name__}: {exc}"), True
            except requests.exceptions.RequestException as exc:
                received_at = self._clock()
                error, retryable = _short(f"request_error: {type(exc).__name__}: {exc}"), False
            else:
                status = response.status_code
                if status == 200:
                    content = response.content
                    payload, error = validate_gbfs_payload(content, data_list_key)
                    if error is None:
                        return FetchResult(
                            url=url, ok=True, http_status=status, received_at=received_at,
                            attempts=attempt, content=content, payload=payload,
                        )
                    retryable = False
                else:
                    error, retryable = f"http_error: HTTP {status}", status in RETRYABLE_STATUS

            if not retryable or attempt == self.max_attempts:
                return FetchResult(
                    url=url, ok=False, http_status=status, received_at=received_at,
                    attempts=attempt, error_message=error,
                )
            delay = self._backoff(attempt, response)
            log.warning("Geçici hata (%s), %.1f sn sonra tekrar denenecek [%d/%d]: %s",
                        error, delay, attempt, self.max_attempts, url)
            self._sleep(delay)

        raise AssertionError("ulaşılamaz")  # pragma: no cover
