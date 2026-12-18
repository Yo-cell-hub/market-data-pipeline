"""
Centralised configuration helpers for Kafka services.

The goal is to keep every producer/consumer consistent without spreading
environment-variable lookups across dozens of scripts.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any


def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Environment variable '{name}' is required")
    return value


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def _optional_int_env(name: str, default: int | None) -> int | None:
    raw = os.getenv(name)
    if raw is None:
        return default
    raw = raw.strip().lower()
    if raw in {"", "none", "null"}:
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def _bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def bootstrap_servers(default: str = "kafka1:9092") -> str:
    """Return the Kafka bootstrap servers string. Defaulting to Docker service name."""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", default)


def _split_hosts(raw: str | None) -> list[str]:
    """Split comma/semicolon separated host strings into a clean list."""
    if not raw:
        return []
    hosts: list[str] = []
    for token in raw.replace(";", ",").split(","):
        token = token.strip()
        if not token:
            continue
        hosts.append(token)
    return hosts


def _with_fallback_hosts(primary: Iterable[str]) -> list[str]:
    """
    Ensure the bootstrap server list always includes localhost fallbacks.
    """
    hosts = list(primary)
    # If we are inside Docker, we usually want to disable this to avoid noise
    if _bool_env("KAFKA_BOOTSTRAP_DISABLE_LOCALHOST_FALLBACK", False):
        return hosts

    # Only add localhost if it's not already the primary host
    fallback_env = os.getenv("KAFKA_BOOTSTRAP_FALLBACKS", "localhost:9092")
    for host in _split_hosts(fallback_env):
        if host not in hosts:
            hosts.append(host)
    return hosts


@dataclass(slots=True)
class KafkaSettings:
    """
    Shared Kafka connection settings.
    """

    bootstrap_servers: str = field(default_factory=bootstrap_servers)
    client_id: str | None = field(default_factory=lambda: os.getenv("KAFKA_CLIENT_ID"))
    security_protocol: str = field(default_factory=lambda: os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"))
    sasl_mechanism: str | None = field(default_factory=lambda: os.getenv("KAFKA_SASL_MECHANISM"))
    sasl_username: str | None = field(default_factory=lambda: os.getenv("KAFKA_SASL_USERNAME"))
    sasl_password: str | None = field(default_factory=lambda: os.getenv("KAFKA_SASL_PASSWORD"))
    ssl_cafile: str | None = field(default_factory=lambda: os.getenv("KAFKA_SSL_CA"))
    ssl_certfile: str | None = field(default_factory=lambda: os.getenv("KAFKA_SSL_CERT"))
    ssl_keyfile: str | None = field(default_factory=lambda: os.getenv("KAFKA_SSL_KEY"))
    producer_compression_type: str = field(default_factory=lambda: os.getenv("KAFKA_PRODUCER_COMPRESSION", "gzip"))
    producer_acks: str = field(default_factory=lambda: os.getenv("KAFKA_PRODUCER_ACKS", "all"))
    producer_linger_ms: int = field(default_factory=lambda: _int_env("KAFKA_PRODUCER_LINGER_MS", 5))
    producer_max_batch_size: int = field(default_factory=lambda: _int_env("KAFKA_PRODUCER_MAX_BATCH_SIZE", 16384))
    producer_idempotence: bool = field(default_factory=lambda: _bool_env("KAFKA_PRODUCER_IDEMPOTENCE", True))
    producer_metadata_max_age_ms: int | None = field(default_factory=lambda: _optional_int_env("KAFKA_PRODUCER_METADATA_MAX_AGE_MS", None))

    # UPDATED: Defaulting to 'latest' to avoid massive historical data processing
    consumer_auto_offset_reset: str = field(default_factory=lambda: os.getenv("KAFKA_AUTO_OFFSET_RESET", "latest"))

    consumer_isolation_level: str = field(default_factory=lambda: os.getenv("KAFKA_ISOLATION_LEVEL", "read_committed"))
    consumer_max_poll_records: int | None = field(default_factory=lambda: _optional_int_env("KAFKA_MAX_POLL_RECORDS", 100))
    consumer_session_timeout_ms: int = field(default_factory=lambda: _int_env("KAFKA_SESSION_TIMEOUT_MS", 30_000))
    consumer_heartbeat_interval_ms: int | None = field(default_factory=lambda: _optional_int_env("KAFKA_HEARTBEAT_INTERVAL_MS", None))
    consumer_max_poll_interval_ms: int | None = field(default_factory=lambda: _optional_int_env("KAFKA_MAX_POLL_INTERVAL_MS", None))
    request_timeout_ms: int = field(default_factory=lambda: _int_env("KAFKA_REQUEST_TIMEOUT_MS", 90_000))

    def common_kwargs(self) -> dict[str, Any]:
        # Favor the configured bootstrap servers over hardcoded localhost
        primary_str = self.bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092")
        primary = _split_hosts(primary_str)
        cfg: dict[str, Any] = {
            "bootstrap_servers": _with_fallback_hosts(primary),
            "security_protocol": self.security_protocol,
        }
        if self.client_id:
            cfg["client_id"] = self.client_id
        if self.security_protocol.upper().startswith("SASL"):
            if not (self.sasl_mechanism and self.sasl_username and self.sasl_password):
                raise RuntimeError("SASL_* variables must be set when using a SASL security protocol")
            cfg["sasl_mechanism"] = self.sasl_mechanism
            cfg["sasl_plain_username"] = self.sasl_username
            cfg["sasl_plain_password"] = self.sasl_password
        if self.security_protocol.upper().endswith("SSL") or "SSL" in self.security_protocol.upper():
            if self.ssl_cafile:
                cfg["ssl_cafile"] = self.ssl_cafile
            if self.ssl_certfile:
                cfg["ssl_certfile"] = self.ssl_certfile
            if self.ssl_keyfile:
                cfg["ssl_keyfile"] = self.ssl_keyfile
        cfg["request_timeout_ms"] = self.request_timeout_ms
        return cfg

    def producer_kwargs(self) -> dict[str, Any]:
        cfg = self.common_kwargs()
        cfg["compression_type"] = self.producer_compression_type
        if str(self.producer_acks).lower() == "all":
            cfg["acks"] = "all"
        elif str(self.producer_acks) in ("0", "1", "-1"):
            cfg["acks"] = int(self.producer_acks)
        else:
            cfg["acks"] = self.producer_acks
        cfg["linger_ms"] = self.producer_linger_ms
        cfg["max_batch_size"] = self.producer_max_batch_size
        cfg["enable_idempotence"] = self.producer_idempotence
        if self.producer_metadata_max_age_ms is not None:
            cfg["metadata_max_age_ms"] = self.producer_metadata_max_age_ms
        return cfg

    def consumer_kwargs(self) -> dict[str, Any]:
        cfg = self.common_kwargs()
        cfg["auto_offset_reset"] = self.consumer_auto_offset_reset
        cfg["isolation_level"] = self.consumer_isolation_level
        if self.consumer_max_poll_records is not None:
            cfg["max_poll_records"] = self.consumer_max_poll_records
        cfg["session_timeout_ms"] = self.consumer_session_timeout_ms
        if self.consumer_heartbeat_interval_ms is not None:
            cfg["heartbeat_interval_ms"] = self.consumer_heartbeat_interval_ms
        if self.consumer_max_poll_interval_ms is not None:
            cfg["max_poll_interval_ms"] = self.consumer_max_poll_interval_ms
        return cfg


def default_symbol() -> str:
    return os.getenv("SYMBOL", "BTCUSDT").upper()


def default_venue() -> str:
    return os.getenv("VENUE", os.getenv("OB_SEED_VENUE", "binance")).lower()


def topic_name(*parts: str) -> str:
    """Join topic segments while ensuring lowercase and trimming dots."""
    normalised = ".".join(p.strip().lower() for p in parts if p and p.strip())
    if not normalised:
        raise ValueError("Topic name must have at least one non-empty part")
    return normalised
