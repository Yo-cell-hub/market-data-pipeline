"""Redis helpers for OI state persistence (trimmed for signal pipeline)."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from redis.asyncio import Redis


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except (TypeError, ValueError):
        return default


def _bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


@dataclass(slots=True)
class RedisSettings:
    """Connection parameters for Redis-backed state."""

    host: str = field(default_factory=lambda: os.getenv("REDIS_HOST", "redis"))
    port: int = field(default_factory=lambda: _int_env("REDIS_PORT", 6379))
    db: int = field(default_factory=lambda: _int_env("REDIS_DB", 0))
    password: str | None = field(default_factory=lambda: os.getenv("REDIS_PASSWORD") or None)
    socket_timeout: float = field(default_factory=lambda: _float_env("REDIS_SOCKET_TIMEOUT_S", 0.25))
    decode_responses: bool = field(default_factory=lambda: _bool_env("REDIS_DECODE_RESPONSES", True))
    key_prefix: str = field(default_factory=lambda: os.getenv("REDIS_KEY_PREFIX", "aiwhale"))

    def connection_kwargs(self) -> dict[str, Any]:
        cfg: dict[str, Any] = {
            "host": self.host, "port": self.port, "db": self.db,
            "socket_timeout": self.socket_timeout,
            "socket_connect_timeout": self.socket_timeout,
            "decode_responses": self.decode_responses,
        }
        if self.password:
            cfg["password"] = self.password
        return cfg


class RedisStateStore:
    """Async helper for persisting OI state."""

    def __init__(self, settings: RedisSettings | None = None) -> None:
        self.settings = settings or RedisSettings()
        self._redis: Redis | None = None

    @property
    def client(self) -> Redis:
        if self._redis is None:
            self._redis = Redis(**self.settings.connection_kwargs())
        return self._redis

    async def aclose(self) -> None:
        if self._redis is not None:
            await self._redis.close()
            self._redis = None

    def _key(self, *parts: str) -> str:
        cleaned = [p.strip().lower() for p in parts if p and p.strip()]
        return ":".join([self.settings.key_prefix, *cleaned])

    async def ping(self) -> bool:
        try:
            return await self.client.ping()  # type: ignore[no-any-return]
        except Exception:
            return False

    async def _get_json(self, key: str) -> Mapping[str, Any] | None:
        raw = await self.client.get(key)
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None

    async def _set_json(self, key: str, payload: Mapping[str, Any], ttl: int | None = None) -> None:
        data = json.dumps(payload, separators=(",", ":"))
        if ttl and ttl > 0:
            await self.client.setex(key, ttl, data)
        else:
            await self.client.set(key, data)

    async def load_open_interest_state(self, venue: str, symbol: str) -> Mapping[str, Any] | None:
        """Fetch latest persisted OI state for (venue, symbol), if present."""
        key = self._key("oi", "state", venue, symbol)
        return await self._get_json(key)

    async def store_open_interest_state(self, venue: str, symbol: str, payload: Mapping[str, Any]) -> None:
        """Persist latest OI state for (venue, symbol) without TTL."""
        key = self._key("oi", "state", venue, symbol)
        await self._set_json(key, payload)

    async def load_basis_state(self, venue: str, symbol: str) -> Mapping[str, Any] | None:
        """Fetch latest persisted Basis state for (venue, symbol), if present."""
        key = self._key("basis", "state", venue, symbol)
        return await self._get_json(key)

    async def store_basis_state(self, venue: str, symbol: str, payload: Mapping[str, Any]) -> None:
        """Persist latest Basis state for (venue, symbol) without TTL."""
        key = self._key("basis", "state", venue, symbol)
        await self._set_json(key, payload)

    async def get_last_emit_ts(self, service: str, venue: str, symbol: str) -> float:
        """Fetch the last emission timestamp for a specific service and symbol."""
        key = self._key("cooldown", service, venue, symbol)
        raw = await self.client.get(key)
        if raw is None:
            return 0.0
        try:
            return float(raw)
        except ValueError:
            return 0.0

    async def set_last_emit_ts(self, service: str, venue: str, symbol: str, ts: float) -> None:
        """Store the last emission timestamp for a specific service and symbol."""
        key = self._key("cooldown", service, venue, symbol)
        await self.client.set(key, str(ts))

    async def get_active_position(self, venue: str, symbol: str) -> Mapping[str, Any] | None:
        """Fetch the active virtual position for a venue and symbol."""
        key = self._key("position", venue, symbol)
        return await self._get_json(key)

    async def set_active_position(self, venue: str, symbol: str, position_data: Mapping[str, Any]) -> None:
        """Store the active virtual position for a venue and symbol."""
        key = self._key("position", venue, symbol)
        await self._set_json(key, position_data)

    async def clear_active_position(self, venue: str, symbol: str) -> None:
        """Clear the active virtual position."""
        key = self._key("position", venue, symbol)
        await self.client.delete(key)

