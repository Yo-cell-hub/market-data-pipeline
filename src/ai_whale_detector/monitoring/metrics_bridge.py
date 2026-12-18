"""
Minimal Prometheus metrics bridge (trimmed for signal pipeline).

Only exposes bootstrap_prometheus_if_enabled() used by liquidations_producer.
"""

from __future__ import annotations

import importlib
import logging
import os
import threading
from typing import Any, Callable, cast

logger = logging.getLogger(__name__)


def _noop_start(*_a: Any, **_kw: Any) -> None:
    pass


# Optional Prometheus fallback via dynamic import
try:
    _prom_module = importlib.import_module("prometheus_client")
except Exception:
    _PROM_OK = False
    _PRegistry = object  # type: ignore[assignment]
    _p_start = _noop_start
else:
    _PROM_OK = True
    _PRegistry = _prom_module.CollectorRegistry  # type: ignore[attr-defined]
    _p_start_candidate = getattr(_prom_module, "start_http_server", None)
    if callable(_p_start_candidate):
        _p_start = cast(Callable[..., None], _p_start_candidate)
    else:
        _p_start = _noop_start


_BOOT_LOCK = threading.Lock()
_BOOT_DONE = False
_REGISTRY = _PRegistry() if _PROM_OK else None


def _enabled() -> bool:
    return os.getenv("OB_PROM_ENABLE", "1").strip().lower() in {"1", "true", "yes", "on"}


def bootstrap_prometheus_if_enabled() -> None:
    """Start a metrics endpoint (idempotent, tolerant)."""
    global _BOOT_DONE

    if not _enabled() or not _PROM_OK:
        return

    with _BOOT_LOCK:
        if _BOOT_DONE:
            return
        _BOOT_DONE = True

    port = int(os.getenv("METRICS_PORT", "9109"))
    host = os.getenv("METRICS_HOST", "0.0.0.0")

    try:
        _p_start(port, addr=host, registry=_REGISTRY)
        logger.info("prometheus_exporter_started", extra={"port": port, "host": host})
    except Exception as exc:
        logger.warning("prometheus_start_failed", extra={"err": str(exc)})


def get_prometheus_registry():
    """Return the Prometheus registry, if available."""
    return _REGISTRY
