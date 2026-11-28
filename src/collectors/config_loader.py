"""Yapılandırma dosyalarını (config/sources.yaml, config/settings.yaml) okur ve doğrular.

Değerler yapılandırmadan okunur; bu modülde kaynak adresi, zaman aşımı, retry veya
eşik değeri sabit olarak yazılmaz.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlparse

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SOURCES_PATH = PROJECT_ROOT / "config" / "sources.yaml"
DEFAULT_SETTINGS_PATH = PROJECT_ROOT / "config" / "settings.yaml"

# Sözleşme 1. bölüm: periyodik toplama yalnızca bu iki beslemeden yapılır.
COLLECTED_FEEDS: tuple[str, ...] = ("station_information", "station_status")

REQUIRED_QUALITY_KEYS = ("min_valid_epoch", "future_tolerance_sec", "stale_after_sec")
REQUIRED_PATH_KEYS = ("raw", "logs")

KAFKA_COMPRESSION_TYPES = ("none", "gzip", "snappy", "lz4", "zstd")
KAFKA_ACKS = ("all", "-1", "0", "1")
KAFKA_SECURITY_PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
_TOPIC_NAME = re.compile(r"^[A-Za-z0-9._-]{1,249}$")
DEFAULT_KAFKA_CLIENT_ID = "gbfs-collector"


class ConfigError(ValueError):
    """Yapılandırma eksik veya geçersiz olduğunda fırlatılır."""


@dataclass(frozen=True)
class Source:
    system_id: str
    name: str
    timezone: str
    language: str
    feeds: Mapping[str, str]
    enabled: bool = True


@dataclass(frozen=True)
class SourcesConfig:
    gbfs_version: str
    sources: tuple[Source, ...]

    @property
    def active_sources(self) -> tuple[Source, ...]:
        return tuple(s for s in self.sources if s.enabled)


@dataclass(frozen=True)
class HttpSettings:
    connect_timeout_sec: float
    read_timeout_sec: float
    max_attempts: int
    backoff_base_sec: float


@dataclass(frozen=True)
class KafkaSettings:
    """settings.yaml kafka bölümü (gizli olmayan değerler)."""

    topics: Mapping[str, str]
    topic_partitions: int
    topic_replication_factor: int
    topic_retention_ms: int
    admin_timeout_sec: float
    acks: str
    enable_idempotence: bool
    compression_type: str
    message_max_bytes: int
    delivery_timeout_ms: int


@dataclass(frozen=True)
class KafkaConnection:
    """.env / ortam değişkenlerinden gelen bağlantı bilgileri. Parola repr'de görünmez."""

    bootstrap_servers: str
    client_id: str = DEFAULT_KAFKA_CLIENT_ID
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = field(default=None, repr=False)

    def client_config(self) -> dict[str, str]:
        config = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "security.protocol": self.security_protocol,
        }
        if self.sasl_mechanism:
            config["sasl.mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            config["sasl.username"] = self.sasl_username
        if self.sasl_password:
            config["sasl.password"] = self.sasl_password
        return config


@dataclass(frozen=True)
class Settings:
    station_status_interval_sec: int
    station_information_interval_sec: int
    http: HttpSettings
    kafka: KafkaSettings
    quality: Mapping[str, Any]
    paths: Mapping[str, Path]

    @property
    def raw_dir(self) -> Path:
        return self.paths["raw"]

    @property
    def logs_dir(self) -> Path:
        return self.paths["logs"]

    def interval_for(self, feed_name: str) -> int:
        return {
            "station_status": self.station_status_interval_sec,
            "station_information": self.station_information_interval_sec,
        }[feed_name]


@dataclass(frozen=True)
class SchedulerSettings:
    """settings.yaml scheduler bölümü. Yalnızca zamanlayıcı servisleri okur (load_scheduler_settings)."""

    spark_interval_sec: int
    spark_step_timeout_sec: int
    si_failure_retry_sec: int
    kafka_reconnect_sec: int
    replay_interval_sec: int
    replay_min_age_sec: int
    min_free_disk_gb: float
    log_retention_days: int

    @property
    def min_free_disk_bytes(self) -> int:
        return int(self.min_free_disk_gb * 1024**3)


# --------------------------------------------------------------------------- yardımcılar


def _load_yaml(path: Path) -> dict[str, Any]:
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"Yapılandırma dosyası bulunamadı: {path}")
    try:
        with path.open(encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path.name} geçerli bir YAML değil: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"{path.name}: üst düzey yapı bir sözlük (mapping) olmalı.")
    return data


def _require(mapping: Mapping[str, Any], key: str, where: str) -> Any:
    if not isinstance(mapping, Mapping):
        raise ConfigError(f"{where}: sözlük (mapping) bekleniyordu.")
    if key not in mapping or mapping[key] is None:
        raise ConfigError(f"{where}: zorunlu alan eksik: '{key}'")
    return mapping[key]


def _require_str(mapping: Mapping[str, Any], key: str, where: str) -> str:
    value = _require(mapping, key, where)
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{where}.{key}: boş olmayan bir metin olmalı.")
    return value


def _require_positive_number(mapping: Mapping[str, Any], key: str, where: str, *, integer: bool) -> Any:
    value = _require(mapping, key, where)
    allowed = (int,) if integer else (int, float)
    if isinstance(value, bool) or not isinstance(value, allowed) or value <= 0:
        kind = "pozitif tamsayı" if integer else "pozitif sayı"
        raise ConfigError(f"{where}.{key}: {kind} olmalı (değer: {value!r}).")
    return value


def _validate_url(url: Any, where: str) -> str:
    if not isinstance(url, str):
        raise ConfigError(f"{where}: adres metin olmalı.")
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ConfigError(f"{where}: geçersiz HTTP(S) adresi: {url!r}")
    return url


# --------------------------------------------------------------------------- yükleyiciler


def load_sources(path: Path | str = DEFAULT_SOURCES_PATH) -> SourcesConfig:
    data = _load_yaml(Path(path))
    gbfs_version = _require_str(data, "gbfs_version", "sources.yaml")
    raw_sources = _require(data, "sources", "sources.yaml")
    if not isinstance(raw_sources, list) or not raw_sources:
        raise ConfigError("sources.yaml: 'sources' boş olmayan bir liste olmalı.")

    sources: list[Source] = []
    seen: set[str] = set()
    for index, item in enumerate(raw_sources):
        where = f"sources.yaml: sources[{index}]"
        if not isinstance(item, Mapping):
            raise ConfigError(f"{where}: sözlük (mapping) bekleniyordu.")
        system_id = _require_str(item, "system_id", where)
        where = f"sources.yaml: {system_id}"
        if system_id in seen:
            raise ConfigError(f"{where}: system_id birden fazla kez tanımlı.")
        seen.add(system_id)

        feeds = _require(item, "feeds", where)
        if not isinstance(feeds, Mapping):
            raise ConfigError(f"{where}.feeds: sözlük (mapping) olmalı.")
        for feed_name in COLLECTED_FEEDS:
            _validate_url(_require(feeds, feed_name, f"{where}.feeds"), f"{where}.feeds.{feed_name}")

        enabled = item.get("enabled", True)
        if not isinstance(enabled, bool):
            raise ConfigError(f"{where}.enabled: true veya false olmalı (değer: {enabled!r}).")

        sources.append(
            Source(
                system_id=system_id,
                name=_require_str(item, "name", where),
                timezone=_require_str(item, "timezone", where),
                language=_require_str(item, "language", where),
                feeds=dict(feeds),
                enabled=enabled,
            )
        )
    return SourcesConfig(gbfs_version=gbfs_version, sources=tuple(sources))


def load_settings(path: Path | str = DEFAULT_SETTINGS_PATH, project_root: Path | str = PROJECT_ROOT) -> Settings:
    data = _load_yaml(Path(path))
    root = Path(project_root)

    collection = _require(data, "collection", "settings.yaml")
    ss_interval = _require_positive_number(collection, "station_status_interval_sec", "settings.yaml: collection", integer=True)
    si_interval = _require_positive_number(collection, "station_information_interval_sec", "settings.yaml: collection", integer=True)

    http = _require(data, "http", "settings.yaml")
    http_settings = HttpSettings(
        connect_timeout_sec=_require_positive_number(http, "http_connect_timeout_sec", "settings.yaml: http", integer=False),
        read_timeout_sec=_require_positive_number(http, "http_read_timeout_sec", "settings.yaml: http", integer=False),
        max_attempts=_require_positive_number(http, "http_max_attempts", "settings.yaml: http", integer=True),
        backoff_base_sec=_require_positive_number(http, "http_backoff_base_sec", "settings.yaml: http", integer=False),
    )

    kafka_settings = _load_kafka_settings(_require(data, "kafka", "settings.yaml"))

    quality = _require(data, "quality", "settings.yaml")
    if not isinstance(quality, Mapping):
        raise ConfigError("settings.yaml: quality sözlük (mapping) olmalı.")
    for key in REQUIRED_QUALITY_KEYS:
        _require_positive_number(quality, key, "settings.yaml: quality", integer=True)
    exceptions = quality.get("known_station_exceptions", [])
    if not isinstance(exceptions, list):
        raise ConfigError("settings.yaml: quality.known_station_exceptions liste olmalı.")

    paths_raw = _require(data, "paths", "settings.yaml")
    if not isinstance(paths_raw, Mapping):
        raise ConfigError("settings.yaml: paths sözlük (mapping) olmalı.")
    for key in REQUIRED_PATH_KEYS:
        _require_str(paths_raw, key, "settings.yaml: paths")
    paths = {key: (root / str(value)).resolve() for key, value in paths_raw.items()}

    return Settings(
        station_status_interval_sec=ss_interval,
        station_information_interval_sec=si_interval,
        http=http_settings,
        kafka=kafka_settings,
        quality=dict(quality),
        paths=paths,
    )


SCHEDULER_INT_KEYS = (
    "spark_interval_sec",
    "spark_step_timeout_sec",
    "si_failure_retry_sec",
    "kafka_reconnect_sec",
    "replay_interval_sec",
    "replay_min_age_sec",
    "log_retention_days",
)


def load_scheduler_settings(path: Path | str = DEFAULT_SETTINGS_PATH) -> SchedulerSettings:
    """settings.yaml scheduler bölümünü okur ve doğrular. Bütün anahtarlar zorunludur; kodda varsayılan yoktur.

    load_settings() bu bölümü okumaz: tek seferlik collector ve replay komutları zamanlayıcı ayarlarına
    bağlı değildir. Bölümler arası iki kural da burada doğrulanır:
      - si_failure_retry_sec < collection.station_information_interval_sec
      - replay_min_age_sec > kafka.delivery_timeout_ms (sn): teslim sonucu henüz yazılmamış olabilecek
        pending kayıtlar otomatik replay tarafından ikinci kez gönderilmesin.
    """
    data = _load_yaml(Path(path))
    where = "settings.yaml: scheduler"
    scheduler = _require(data, "scheduler", "settings.yaml")
    if not isinstance(scheduler, Mapping):
        raise ConfigError(f"{where}: sözlük (mapping) olmalı.")
    values: dict[str, Any] = {key: _require_positive_number(scheduler, key, where, integer=True)
                              for key in SCHEDULER_INT_KEYS}
    values["min_free_disk_gb"] = _require_positive_number(scheduler, "min_free_disk_gb", where, integer=False)

    collection = _require(data, "collection", "settings.yaml")
    si_interval = _require_positive_number(collection, "station_information_interval_sec",
                                           "settings.yaml: collection", integer=True)
    if values["si_failure_retry_sec"] >= si_interval:
        raise ConfigError(f"{where}.si_failure_retry_sec ({values['si_failure_retry_sec']}) "
                          f"collection.station_information_interval_sec ({si_interval}) değerinden küçük olmalı.")

    delivery_timeout_ms = _load_kafka_settings(_require(data, "kafka", "settings.yaml")).delivery_timeout_ms
    if values["replay_min_age_sec"] * 1000 <= delivery_timeout_ms:
        raise ConfigError(f"{where}.replay_min_age_sec ({values['replay_min_age_sec']} sn) "
                          f"kafka.delivery_timeout_ms ({delivery_timeout_ms} ms) süresinden uzun olmalı.")
    return SchedulerSettings(**values)


def _load_kafka_settings(kafka: Any) -> KafkaSettings:
    where = "settings.yaml: kafka"
    if not isinstance(kafka, Mapping):
        raise ConfigError(f"{where}: sözlük (mapping) olmalı.")

    topics = _require(kafka, "topics", where)
    if not isinstance(topics, Mapping):
        raise ConfigError(f"{where}.topics: sözlük (mapping) olmalı.")
    for feed_name in COLLECTED_FEEDS:
        name = _require_str(topics, feed_name, f"{where}.topics")
        if not _TOPIC_NAME.match(name):
            raise ConfigError(f"{where}.topics.{feed_name}: geçersiz topic adı: {name!r}")
    if len({topics[f] for f in COLLECTED_FEEDS}) != len(COLLECTED_FEEDS):
        raise ConfigError(f"{where}.topics: her besleme için farklı bir topic olmalı.")

    acks = str(_require(kafka, "acks", where))
    if acks not in KAFKA_ACKS:
        raise ConfigError(f"{where}.acks: {', '.join(KAFKA_ACKS)} değerlerinden biri olmalı (değer: {acks!r}).")
    idempotence = _require(kafka, "enable_idempotence", where)
    if not isinstance(idempotence, bool):
        raise ConfigError(f"{where}.enable_idempotence: true veya false olmalı (değer: {idempotence!r}).")
    if idempotence and acks not in ("all", "-1"):
        raise ConfigError(f"{where}: enable_idempotence: true için acks 'all' olmalı.")
    compression = _require_str(kafka, "compression_type", where)
    if compression not in KAFKA_COMPRESSION_TYPES:
        raise ConfigError(f"{where}.compression_type: {', '.join(KAFKA_COMPRESSION_TYPES)} değerlerinden biri olmalı.")

    return KafkaSettings(
        topics={f: topics[f] for f in COLLECTED_FEEDS},
        topic_partitions=_require_positive_number(kafka, "topic_partitions", where, integer=True),
        topic_replication_factor=_require_positive_number(kafka, "topic_replication_factor", where, integer=True),
        topic_retention_ms=_require_positive_number(kafka, "topic_retention_ms", where, integer=True),
        admin_timeout_sec=_require_positive_number(kafka, "admin_timeout_sec", where, integer=False),
        acks=acks,
        enable_idempotence=idempotence,
        compression_type=compression,
        message_max_bytes=_require_positive_number(kafka, "message_max_bytes", where, integer=True),
        delivery_timeout_ms=_require_positive_number(kafka, "delivery_timeout_ms", where, integer=True),
    )


def load_kafka_connection(env: Mapping[str, str]) -> KafkaConnection:
    """Kafka bağlantı bilgilerini ortam değişkenlerinden okur (.env, collector tarafından yüklenir)."""

    def get(name: str) -> str | None:
        value = env.get(name)
        return value.strip() if isinstance(value, str) and value.strip() else None

    bootstrap = get("KAFKA_BOOTSTRAP_SERVERS")
    if bootstrap is None:
        raise ConfigError(
            "KAFKA_BOOTSTRAP_SERVERS tanımlı değil. Proje kökünde '.env.example' dosyasını '.env' "
            "olarak kopyalayın (README: Kurulum) veya Kafka'sız çalıştırmak için --no-kafka kullanın."
        )
    protocol = get("KAFKA_SECURITY_PROTOCOL") or "PLAINTEXT"
    if protocol not in KAFKA_SECURITY_PROTOCOLS:
        raise ConfigError(f"KAFKA_SECURITY_PROTOCOL: {', '.join(KAFKA_SECURITY_PROTOCOLS)} değerlerinden biri olmalı.")
    return KafkaConnection(
        bootstrap_servers=bootstrap,
        client_id=get("KAFKA_CLIENT_ID") or DEFAULT_KAFKA_CLIENT_ID,
        security_protocol=protocol,
        sasl_mechanism=get("KAFKA_SASL_MECHANISM"),
        sasl_username=get("KAFKA_SASL_USERNAME"),
        sasl_password=get("KAFKA_SASL_PASSWORD"),
    )
