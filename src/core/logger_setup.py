#!/usr/bin/env python3
# pyright: reportMissingImports=false
"""
core/logger_setup.py — Quant-grade structured logger (2025 standard, cleaned)

Features
--------
- Stdlib logging with optional structlog pipeline (graceful fallback).
- Heartbeat suppression via QUIET_HEARTBEATS=1 (default on).
- Env-driven drop lists:
    * LOG_DROP_LOGGERS="aiwhale.features,aiwhale.heartbeat"
    * LOG_DROP_KIND="heartbeat"   <-- preferred (structured)
    * HB_LOG_INTERVAL="60"        <-- optional sampling, seconds
- Global hard mute: LOG_SILENT=1
- Level control: LOGLEVEL=DEBUG|INFO|WARNING|ERROR|CRITICAL
- Lint-friendly; safe under auto-reload; no duplicate handlers.
- Supports named loggers (e.g., get_logger("runner"))

Usage
-----
from core.logger_setup import get_logger
log = get_logger("runner")
log.info("hello", kind="event")
# Structured filtering:
#   LOGLEVEL=INFO
#   LOG_DROP_KIND=heartbeat
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

# -----------------------------------------------------------------------------
# Optional structlog import (graceful fallback)
# -----------------------------------------------------------------------------
try:
    import structlog  # type: ignore[import-not-found]

    HAS_STRUCTLOG = True
except (ImportError, ModuleNotFoundError):
    structlog = None  # type: ignore[assignment]
    HAS_STRUCTLOG = False

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
IGNORED_PATTERNS: tuple[str, ...] = (
    "[HB]",  # heartbeat marker
    "heartbeat",
    "ping",
    "pong",
    "ws frame",
    "depth@",
)

DEFAULT_FORMAT = "%(asctime)s %(levelname)-8s [%(name)s] %(message)s"
DEFAULT_DATEFMT = "%Y-%m-%dT%H:%M:%S%z"

DROP_LOGGER_PREFIXES: tuple[str, ...] = tuple(
    s.strip() for s in os.getenv("LOG_DROP_LOGGERS", "").split(",") if s.strip()
)
DROP_KIND: str = os.getenv("LOG_DROP_KIND", "").strip().lower()
LOG_SILENT: bool = os.getenv("LOG_SILENT", "0").lower() in ("1", "true", "yes")

try:
    HB_LOG_INTERVAL: float = float(os.getenv("HB_LOG_INTERVAL", "0"))
except ValueError:
    HB_LOG_INTERVAL = 0.0


@dataclass(frozen=True)
class LoggerConfig:
    """Immutable logger configuration."""

    level_name: str = os.getenv("LOGLEVEL", "INFO").upper()
    quiet_heartbeats: bool = os.getenv("QUIET_HEARTBEATS", "1") == "1"
    fmt: str = DEFAULT_FORMAT
    datefmt: str = DEFAULT_DATEFMT


# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def _record_kind(record: logging.LogRecord) -> str:
    """Extract 'kind' from stdlib record or its extra."""
    k = getattr(record, "kind", None)
    if isinstance(k, str) and k:
        return k.lower()
    extra = getattr(record, "extra", None)
    if isinstance(extra, dict):
        k2 = extra.get("kind")
        if isinstance(k2, str) and k2:
            return k2.lower()
    return ""


def _event_kind(event_dict: dict[str, Any]) -> str:
    """Extract 'kind' from structlog event dict."""
    k = event_dict.get("kind")
    if isinstance(k, str) and k:
        return k.lower()
    extra = event_dict.get("extra")
    if isinstance(extra, dict):
        k2 = extra.get("kind")
        if isinstance(k2, str) and k2:
            return k2.lower()
    return ""


# -----------------------------------------------------------------------------
# Stdlib filter
# -----------------------------------------------------------------------------
class _NoiseFilter(logging.Filter):
    """Filter repetitive/noisy messages and structured kinds in stdlib path."""

    def __init__(self, patterns: Iterable[str]) -> None:
        super().__init__()
        self.patterns = tuple(patterns)
        self._last_hb_ts: float = 0.0

    def _is_heartbeat(self, record: logging.LogRecord, msg: str) -> bool:
        if _record_kind(record) == "heartbeat":
            return True
        if "[HB]" in msg or "heartbeat" in msg.lower():
            return True
        return False

    def filter(self, record: logging.LogRecord) -> bool:
        if LOG_SILENT:
            return False

        if DROP_LOGGER_PREFIXES and any(record.name.startswith(pfx) for pfx in DROP_LOGGER_PREFIXES):
            return False

        try:
            msg = record.getMessage()
        except Exception:
            msg = str(record.msg)

        # Structured drop-by-kind
        if DROP_KIND and _record_kind(record) == DROP_KIND:
            return False

        # Heartbeat suppression
        if self.patterns and any(p in msg or p.lower() in msg.lower() for p in self.patterns):
            if HB_LOG_INTERVAL > 0 and self._is_heartbeat(record, msg):
                now = time.time()
                if now - self._last_hb_ts >= HB_LOG_INTERVAL:
                    self._last_hb_ts = now
                    return True
            return False

        return True


# -----------------------------------------------------------------------------
# structlog processor: drop noise early
# -----------------------------------------------------------------------------
def _drop_noise_processor(_: Any, __: str, event_dict: dict[str, Any]) -> dict[str, Any]:
    """Drop structured noise events early in structlog pipeline."""
    if LOG_SILENT:
        raise structlog.DropEvent  # type: ignore[attr-defined]

    logger_name = str(event_dict.get("logger", ""))
    event = str(event_dict.get("event", ""))
    kind = _event_kind(event_dict)

    if DROP_KIND and kind == DROP_KIND:
        raise structlog.DropEvent  # type: ignore[attr-defined]

    is_hb = False
    if os.getenv("QUIET_HEARTBEATS", "1") == "1":
        if "[HB]" in event or "heartbeat" in event.lower() or kind == "heartbeat":
            is_hb = True
    if is_hb:
        if HB_LOG_INTERVAL > 0:
            ts = _drop_noise_processor.__dict__.setdefault("_last_hb_ts", 0.0)  # type: ignore[attr-defined]
            now = time.time()
            if now - ts >= HB_LOG_INTERVAL:
                _drop_noise_processor.__dict__["_last_hb_ts"] = now  # type: ignore[attr-defined]
            else:
                raise structlog.DropEvent  # type: ignore[attr-defined]
        else:
            raise structlog.DropEvent  # type: ignore[attr-defined]

    if DROP_LOGGER_PREFIXES and any(logger_name.startswith(p) for p in DROP_LOGGER_PREFIXES):
        raise structlog.DropEvent  # type: ignore[attr-defined]

    return event_dict


# -----------------------------------------------------------------------------
# Internal helpers
# -----------------------------------------------------------------------------
def _coerce_level(name: str) -> int:
    level = getattr(logging, name, None)
    return level if isinstance(level, int) else logging.INFO


def _install_stdlib_root(cfg: LoggerConfig) -> logging.Logger:
    """Initialize stdlib root logger once (safe under reload)."""
    root = logging.getLogger()
    level = _coerce_level(cfg.level_name)
    root.setLevel(level)

    if not any(isinstance(h, logging.StreamHandler) for h in root.handlers):
        handler = logging.StreamHandler()
        handler.setLevel(level)
        handler.setFormatter(logging.Formatter(cfg.fmt, cfg.datefmt))
        root.addHandler(handler)

    if not any(isinstance(f, _NoiseFilter) for f in root.filters):
        patterns = IGNORED_PATTERNS if cfg.quiet_heartbeats else ()
        root.addFilter(_NoiseFilter(patterns))

    return root


def _configure_structlog(level: int):
    """Configure structlog with structured filtering."""
    assert structlog is not None

    processors = [
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _drop_noise_processor,
        structlog.processors.EventRenamer("message"),
        structlog.processors.KeyValueRenderer(sort_keys=False),
    ]

    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.make_filtering_bound_logger(level),
        processors=processors,
        cache_logger_on_first_use=True,
    )


# -----------------------------------------------------------------------------
# Public API
# -----------------------------------------------------------------------------
def setup_logger(cfg: LoggerConfig | None = None, name: str | None = None):
    """Initialize logging (stdlib + structlog if available)."""
    cfg = cfg or LoggerConfig()
    _install_stdlib_root(cfg)
    level = _coerce_level(cfg.level_name)

    if HAS_STRUCTLOG:
        _configure_structlog(level)
        return structlog.get_logger(name or __name__)  # type: ignore[no-any-return]

    return logging.getLogger(name or __name__)


def get_logger(name: str | None = None):
    """Convenience wrapper for consistency."""
    return setup_logger(name=name)
