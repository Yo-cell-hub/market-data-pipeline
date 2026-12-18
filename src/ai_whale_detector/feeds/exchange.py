#!/usr/bin/env python3
"""
Exchange configuration for Binance & Bybit perpetual futures.

Trimmed for the OI-Liq-OU-FR signal pipeline:
- EXCHANGES dict with rest_hosts, symbols, instrument metadata
- get_symbol_meta(), get_stream_plan(), symbols(), venues()
- No orderbook/trade path builders, no REST snapshot hardening,
  no runtime overrides, no preflight logic.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
from typing import Any, overload
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

__all__ = [
    "EXCHANGES",
    "get_symbol_meta",
    "get_stream_plan",
    "venues",
    "symbols",
]

# -----------------------------------------------------------------------------
# Allowed endpoints
# -----------------------------------------------------------------------------
_ALLOWED_BINANCE_WS = {"wss://fstream.binance.com"}
_ALLOWED_BINANCE_REST = {"https://fapi.binance.com"}
_ALLOWED_BINANCE_SPOT_WS = {"wss://stream.binance.com:9443"}
_ALLOWED_BINANCE_SPOT_REST = {"https://api.binance.com"}

# -----------------------------------------------------------------------------
# Defaults
# -----------------------------------------------------------------------------
_DEFAULTS: dict[str, Any] = {
    "tick_size": 0.1,
    "step_size": 0.001,
    "lot_size_step": 0.001,
    "min_step_k": 6.0,
    "min_notional": 5.0,
    "contract_value": 1.0,
    "price_to_usd": True,
    "usd_per_unit": 1.0,
    "quote_currency": "USDT",
    "fx_usd_per_quote_map": {
        "USDT": 1.0, "USDC": 1.0, "BUSD": 1.0,
        "FDUSD": 1.0, "TUSD": 1.0, "USD": 1.0,
    },
    "depth_levels": 20,
    "orderbook_history_size": 256,
}

# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------

def _normalize_symbol(sym: str) -> str:
    s = sym.lower()
    if s.endswith(".p"):
        s = s[:-2]
    return s


def _binance_diff_depth_path(symbol: str, interval_ms: int = 100) -> str:
    s = _normalize_symbol(symbol)
    return f"/ws/{s}@depth@{interval_ms}ms"


def _ua() -> str:
    return "whale-signal/1.0"


def _fetch_json(url: str, *, timeout: float = 8.0) -> dict[str, Any]:
    req = Request(url, headers={"User-Agent": _ua(), "Accept": "application/json"})
    with urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _csv_env(name: str) -> list[str]:
    raw = os.getenv(name, "") or ""
    return [x.strip() for x in raw.split(",") if x.strip()]


def _int_env(name: str, default: int) -> int:
    val = os.getenv(name)
    if val is None:
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


@overload
def _float_env(name: str, default: float) -> float: ...

@overload
def _float_env(name: str, default: None) -> float | None: ...

def _float_env(name: str, default: float | None) -> float | None:
    val = os.getenv(name)
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _fetch_json_retry(
    url: str, *, tries: int = 3, timeout: float = 8.0,
    base_backoff: float = 0.6, jitter: tuple[float, float] = (0.0, 0.25),
) -> dict[str, Any]:
    last_exc: Exception | None = None
    for attempt in range(1, max(1, tries) + 1):
        try:
            return _fetch_json(url, timeout=timeout)
        except (URLError, HTTPError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
            last_exc = exc
            if attempt >= tries:
                break
            sleep_s = base_backoff * (2 ** (attempt - 1)) + random.uniform(*jitter)
            time.sleep(sleep_s)
    assert last_exc is not None
    raise last_exc


_CANCELLED_BY_CALLER = "cancelled_by_caller"

def _is_cancelled_by_caller(exc: Exception) -> bool:
    return isinstance(exc, RuntimeError) and any(
        isinstance(arg, str) and _CANCELLED_BY_CALLER in arg for arg in exc.args
    )

async def _fetch_with_deadline(func, *args, timeout_s: float = 6.0, **kwargs):
    try:
        return await asyncio.wait_for(asyncio.to_thread(func, *args, **kwargs), timeout=timeout_s)
    except TimeoutError as exc:
        raise RuntimeError(f"deadline_exceeded({timeout_s:.1f}s)") from exc
    except asyncio.CancelledError as exc:
        raise RuntimeError(_CANCELLED_BY_CALLER) from exc


# -----------------------------------------------------------------------------
# ENV sanitizers
# -----------------------------------------------------------------------------

def _sanitize_binance_ws(urls: list[str]) -> list[str]:
    out: list[str] = []
    for u in urls:
        u = (u or "").strip().rstrip("/")
        if not u:
            continue
        if u.lower() in _ALLOWED_BINANCE_WS and u not in out:
            out.append(u)
    if "wss://fstream.binance.com" not in out:
        out.append("wss://fstream.binance.com")
    return out


def _sanitize_binance_rest(urls: list[str]) -> list[str]:
    out: list[str] = []
    for u in urls:
        u = (u or "").strip().rstrip("/")
        if not u:
            continue
        if u.lower() in _ALLOWED_BINANCE_REST and u not in out:
            out.append(u)
    if "https://fapi.binance.com" not in out:
        out.insert(0, "https://fapi.binance.com")
    return out


def _sanitize_binance_spot_ws(urls: list[str]) -> list[str]:
    out: list[str] = []
    for u in urls:
        u = (u or "").strip().rstrip("/")
        if not u:
            continue
        if u.lower() in _ALLOWED_BINANCE_SPOT_WS and u not in out:
            out.append(u)
    if "wss://stream.binance.com:9443" not in out:
        out.append("wss://stream.binance.com:9443")
    return out


def _sanitize_binance_spot_rest(urls: list[str]) -> list[str]:
    out: list[str] = []
    for u in urls:
        u = (u or "").strip().rstrip("/")
        if not u:
            continue
        if u.lower() in _ALLOWED_BINANCE_SPOT_REST and u not in out:
            out.append(u)
    if "https://api.binance.com" not in out:
        out.insert(0, "https://api.binance.com")
    return out


# -----------------------------------------------------------------------------
# Top-level configuration
# -----------------------------------------------------------------------------
_raw_ws_urls = _csv_env("BINANCE_WS_URLS")
_raw_ws_base = os.getenv("BINANCE_WS_URL", "")
_default_ws_list = ["wss://fstream.binance.com"]
_sanitized_ws_urls = _sanitize_binance_ws(_raw_ws_urls or ([_raw_ws_base] if _raw_ws_base else _default_ws_list))

_raw_rest_hosts = (os.getenv("BINANCE_REST_HOSTS") or "https://fapi.binance.com").split(",")
_sanitized_rest_hosts = _sanitize_binance_rest([h.strip() for h in _raw_rest_hosts])

_raw_spot_ws_urls = _csv_env("BINANCE_SPOT_WS_URLS")
_raw_spot_ws_base = os.getenv("BINANCE_SPOT_WS_URL", "")
_default_spot_ws_list = ["wss://stream.binance.com:9443"]
_sanitized_spot_ws_urls = _sanitize_binance_spot_ws(_raw_spot_ws_urls or ([_raw_spot_ws_base] if _raw_spot_ws_base else _default_spot_ws_list))

_raw_spot_rest_hosts = (os.getenv("BINANCE_SPOT_REST_HOSTS") or "https://api.binance.com").split(",")
_sanitized_spot_rest_hosts = _sanitize_binance_spot_rest([h.strip() for h in _raw_spot_rest_hosts])
_raw_bybit_rest_hosts = _csv_env("BYBIT_REST_HOSTS")
if not _raw_bybit_rest_hosts:
    _raw_bybit_rest_hosts = ["https://api.bybit.com"]
_BYBIT_REST_HOSTS = tuple(_raw_bybit_rest_hosts)

_INSTRUMENT = {
    "tick_size": 0.1, "step_size": 0.001, "lot_size_step": 0.001,
    "min_step_k": 6.0, "min_notional": 5.0, "contract_value": 1.0,
    "price_to_usd": True, "usd_per_unit": 1.0, "quote_currency": "USDT",
    "fx_usd_per_quote_map": {"USDT": 1.0, "USDC": 1.0, "BUSD": 1.0, "FDUSD": 1.0, "TUSD": 1.0, "USD": 1.0},
    "depth_levels": 50,
}

_SYMBOL_INSTRUMENT_OVERRIDES: dict[str, dict[str, Any]] = {
    "PUMPUSDT": {
        "tick_size": 0.000001,
        "step_size": 1.0,
        "lot_size_step": 1.0,
        "min_notional": 5.0,
    },
    "PUMPUSDT.P": {
        "tick_size": 0.000001,
        "step_size": 1.0,
        "lot_size_step": 1.0,
        "min_notional": 5.0,
    },
}

def _binance_symbol(sym: str) -> dict[str, Any]:
    clean_sym = _normalize_symbol(sym)
    overrides = _SYMBOL_INSTRUMENT_OVERRIDES.get(sym.upper(), _SYMBOL_INSTRUMENT_OVERRIDES.get(clean_sym.upper(), {}))
    return {
        "prefer_split": True,
        "diff_depth_path": _binance_diff_depth_path(clean_sym, 100),
        "orderbook_path": _binance_diff_depth_path(clean_sym, 100),
        "depth_path": _binance_diff_depth_path(clean_sym, 100),
        "trade_path": f"/ws/{clean_sym}@trade",
        "mark_price_path": f"/ws/{clean_sym}@markPrice",
        **_INSTRUMENT,
        **overrides,
    }

def _binance_spot_symbol(sym: str) -> dict[str, Any]:
    clean_sym = _normalize_symbol(sym)
    overrides = _SYMBOL_INSTRUMENT_OVERRIDES.get(sym.upper(), _SYMBOL_INSTRUMENT_OVERRIDES.get(clean_sym.upper(), {}))
    return {
        "prefer_split": True,
        "book_ticker_path": f"/ws/{clean_sym}@bookTicker",
        "trade_path": f"/ws/{clean_sym}@aggTrade",
        **_INSTRUMENT,
        **overrides,
    }

def _bybit_symbol(sym: str) -> dict[str, Any]:
    clean_sym = _normalize_symbol(sym)
    overrides = _SYMBOL_INSTRUMENT_OVERRIDES.get(sym.upper(), _SYMBOL_INSTRUMENT_OVERRIDES.get(clean_sym.upper(), {}))
    return {
        "orderbook": {"level": 50, "snapshot_then_deltas": True, "apply_deltas": True},
        **_INSTRUMENT,
        **overrides,
        "stale_lag_s": 20.0, "clock_drift_ms": None,
        "idle_resnapshot_s": _float_env("BYBIT_IDLE_RESNAPSHOT_S", 1.0),
        "rest_sanity_interval_s": _float_env("BYBIT_REST_SANITY_INTERVAL_S", 60.0),
        "rest_sanity_depth": _int_env("BYBIT_REST_SANITY_DEPTH", 50),
    }

EXCHANGES: dict[str, dict[str, Any]] = {
    "binance": {
        "exchange_type": "perpetual_futures",
        "base_ws": "wss://fstream.binance.com",
        "ws_urls": tuple(_sanitized_ws_urls),
        "reconnect_delay": 2,
        "requires_ping": os.getenv("REQUIRES_PING", "true").lower() not in {"0", "false", "no"},
        "ws_ping_interval": _int_env("WS_PING_INTERVAL", 20),
        "ws_ping_timeout": _int_env("WS_PING_TIMEOUT", 10),
        "ws_max_lag": 1.0,
        "throttle_limit": 10,
        "idle_timeout_s": _float_env("IDLE_TIMEOUT_S", 5.0),
        "max_idle_strikes": _int_env("MAX_IDLE_STRIKES", 3),
        "hysteresis_connects": _int_env("HYSTERESIS_CONNECTS", 4),
        "max_connect_strikes": _int_env("MAX_CONNECT_STRIKES", 2),
        "book_watchdog_timeout_s": _float_env("BOOK_WATCHDOG_TIMEOUT_S", 30.0),
        "trade_watchdog_timeout_s": _float_env("TRADE_WATCHDOG_TIMEOUT_S", 30.0),
        "cadence": {"depth_hz_expected": 10.0, "trade_hz_min": 0.2, "resync_on_gap_ms": _int_env("RESYNC_ON_GAP_MS", 1500)},
        "low_cadence_threshold_hz": _float_env("LOW_CADENCE_THRESHOLD_HZ", 2.0),
        "stale_threshold_s": _float_env("STALE_THRESHOLD_S", 6.0),
        "rest_hosts": tuple(_sanitized_rest_hosts),
        "symbols": {
            **{s: _binance_symbol(s) for s in ("BTCUSDT", "SOLUSDT", "LINKUSDT", "SUIUSDT", "PUMPUSDT")},
            "PUMPUSDT.P": _binance_symbol("PUMPUSDT"),
        },
    },
    "binance_spot": {
        "exchange_type": "spot",
        "base_ws": "wss://stream.binance.com:9443",
        "ws_urls": tuple(_sanitized_spot_ws_urls),
        "reconnect_delay": 2,
        "requires_ping": True,
        "ws_ping_interval": _int_env("WS_PING_INTERVAL", 20),
        "ws_ping_timeout": _int_env("WS_PING_TIMEOUT", 10),
        "ws_max_lag": 1.0,
        "throttle_limit": 10,
        "idle_timeout_s": _float_env("IDLE_TIMEOUT_S", 5.0),
        "max_idle_strikes": _int_env("MAX_IDLE_STRIKES", 3),
        "hysteresis_connects": _int_env("HYSTERESIS_CONNECTS", 4),
        "max_connect_strikes": _int_env("MAX_CONNECT_STRIKES", 2),
        "book_watchdog_timeout_s": _float_env("BOOK_WATCHDOG_TIMEOUT_S", 30.0),
        "trade_watchdog_timeout_s": _float_env("TRADE_WATCHDOG_TIMEOUT_S", 30.0),
        "cadence": {"depth_hz_expected": 10.0, "trade_hz_min": 0.2, "resync_on_gap_ms": _int_env("RESYNC_ON_GAP_MS", 1500)},
        "low_cadence_threshold_hz": _float_env("LOW_CADENCE_THRESHOLD_HZ", 2.0),
        "stale_threshold_s": _float_env("STALE_THRESHOLD_S", 6.0),
        "rest_hosts": tuple(_sanitized_spot_rest_hosts),
        "symbols": {
            **{s: _binance_spot_symbol(s) for s in ("BTCUSDT", "SOLUSDT", "LINKUSDT", "SUIUSDT", "PUMPUSDT")},
            "PUMPUSDT.P": _binance_spot_symbol("PUMPUSDT"),
        },
    },
    "bybit": {
        "exchange_type": "perpetual_futures",
        "base_ws": os.getenv("BYBIT_WS_URL", "wss://stream.bybit.com/v5/public/linear"),
        "reconnect_delay": 2,
        "requires_ping": True,
        "ws_ping_interval": _int_env("BYBIT_WS_PING_INTERVAL", 20),
        "ws_ping_timeout": _int_env("BYBIT_WS_PING_TIMEOUT", 20),
        "ws_max_lag": 1.0,
        "throttle_limit": 20,
        "idle_timeout_s": _float_env("BYBIT_IDLE_TIMEOUT_S", 8.0),
        "max_idle_strikes": _int_env("BYBIT_MAX_IDLE_STRIKES", 3),
        "hysteresis_connects": _int_env("BYBIT_HYSTERESIS_CONNECTS", 6),
        "max_connect_strikes": _int_env("BYBIT_MAX_CONNECT_STRIKES", 2),
        "book_watchdog_timeout_s": _float_env("BYBIT_BOOK_WATCHDOG_TIMEOUT_S", 40.0),
        "trade_watchdog_timeout_s": _float_env("BYBIT_TRADE_WATCHDOG_TIMEOUT_S", 40.0),
        "cadence": {"depth_hz_expected": 5.0, "trade_hz_min": 0.2, "resync_on_gap_ms": 2500},
        "rest_hosts": _BYBIT_REST_HOSTS,
        "symbols": {
            **{s: _bybit_symbol(s) for s in ("BTCUSDT", "SOLUSDT", "LINKUSDT", "SUIUSDT", "PUMPUSDT")},
            "PUMPUSDT.P": _bybit_symbol("PUMPUSDT"),
        },
    },
}

# -----------------------------------------------------------------------------
# Accessors
# -----------------------------------------------------------------------------

def _assert_supported(venue: str, symbol: str | None = None) -> None:
    if venue not in EXCHANGES:
        raise KeyError(f"Unsupported venue '{venue}'. Supported: {list(EXCHANGES)}")
    if symbol is not None:
        symbols_map = EXCHANGES[venue].get("symbols", {})
        clean_sym = symbol.removesuffix(".P").removesuffix(".p")
        if symbol not in symbols_map and clean_sym not in symbols_map:
            sup = list(symbols_map.keys())
            raise KeyError(f"Unsupported symbol '{symbol}' for venue '{venue}'. Supported: {sup}")


def get_symbol_meta(venue: str, symbol: str) -> dict[str, Any]:
    """Return merged instrument/feed metadata for (venue, symbol); validate basics."""
    if symbol == "!forceOrder@arr" and venue == "binance":
        _assert_supported(venue)
        return {**_DEFAULTS, "exchange_type": "perpetual_futures"}

    _assert_supported(venue, symbol)
    v = EXCHANGES[venue]
    clean_sym = symbol.removesuffix(".P").removesuffix(".p")
    s = v["symbols"].get(symbol) or v["symbols"].get(clean_sym)
    meta = {**_DEFAULTS, **s}
    meta["exchange_type"] = v.get("exchange_type", "perpetual_futures")

    if float(meta["tick_size"]) <= 0.0:
        raise ValueError(f"{venue}:{symbol} tick_size must be > 0")
    if float(meta["lot_size_step"]) < 0.0:
        raise ValueError(f"{venue}:{symbol} lot_size_step must be >= 0")
    if float(meta["contract_value"]) <= 0.0:
        raise ValueError(f"{venue}:{symbol} contract_value must be > 0")

    fxmap = meta.get("fx_usd_per_quote_map", _DEFAULTS["fx_usd_per_quote_map"])
    if not isinstance(fxmap, dict):
        fxmap = dict(_DEFAULTS["fx_usd_per_quote_map"])
    qc = str(meta.get("quote_currency") or "USDT").upper()
    if qc not in fxmap:
        fxmap = {**fxmap, qc: 1.0}
    meta["quote_currency"] = qc
    meta["fx_usd_per_quote_map"] = fxmap
    return meta


def get_stream_plan(venue: str, symbol: str) -> dict[str, Any]:
    """Build WS plan (URL/paths/health knobs) for (venue, symbol)."""
    if symbol == "!forceOrder@arr" and venue == "binance":
        _assert_supported(venue)
        v = EXCHANGES[venue]
        s = {"usd_per_unit": 1.0}
    else:
        _assert_supported(venue, symbol)
        v = EXCHANGES[venue]
        clean_sym = symbol.removesuffix(".P").removesuffix(".p")
        s = v["symbols"].get(symbol) or v["symbols"].get(clean_sym)

    def pref(key: str, default: Any) -> Any:
        return s.get(key, v.get(key, default))

    plan: dict[str, Any] = {
        "venue": venue, "symbol": symbol,
        "base_ws": v["base_ws"],
        "cadence": v.get("cadence", {}),
        "requires_ping": pref("requires_ping", False),
        "ws_ping_interval": pref("ws_ping_interval", EXCHANGES[venue].get("ws_ping_interval", 20)),
        "ws_ping_timeout": v.get("ws_ping_timeout", 10),
        "reconnect_delay": v.get("reconnect_delay", 2),
        "throttle_limit": v.get("throttle_limit", 10),
        "usd_per_unit": s.get("usd_per_unit", _DEFAULTS["usd_per_unit"]),
        "depth_levels": s.get("depth_levels", _DEFAULTS["depth_levels"]),
        "clock_drift_ms": pref("clock_drift_ms", _float_env(f"{venue.upper()}_CLOCK_DRIFT_MS", None)),
        "idle_timeout_s": pref("idle_timeout_s", 5.0),
        "max_idle_strikes": pref("max_idle_strikes", 3),
        "hysteresis_connects": pref("hysteresis_connects", 6),
        "max_connect_strikes": pref("max_connect_strikes", 2),
        "book_watchdog_timeout_s": pref("book_watchdog_timeout_s", 30.0),
        "trade_watchdog_timeout_s": pref("trade_watchdog_timeout_s", 30.0),
        "rest_sanity_interval_s": pref("rest_sanity_interval_s", 60.0),
        "rest_sanity_depth": pref("rest_sanity_depth", 50),
        "idle_resnapshot_s": pref("idle_resnapshot_s", 1.0),
        "stale_lag_s": pref("stale_lag_s", 2.0),
    }

    ws_max_lag = pref("ws_max_lag", v.get("ws_max_lag", 1.0))
    env_ws_lag = _float_env(f"{venue.upper()}_WS_MAX_LAG", None)
    if env_ws_lag is not None:
        ws_max_lag = env_ws_lag
    plan["ws_max_lag"] = max(0.2, float(ws_max_lag))

    if plan.get("clock_drift_ms") is None:
        plan["clock_drift_ms"] = _float_env(f"{venue.upper()}_CLOCK_DRIFT_MS", 20.0)

    if venue == "binance":
        ws_urls = list(v.get("ws_urls") or [v["base_ws"]])
        plan["url"] = ws_urls[0]
        plan["ws_urls"] = ws_urls
        if symbol == "!forceOrder@arr":
            plan["mode"] = "liquidation_all"
            plan["liquidation_path"] = "/market/ws/!forceOrder@arr"
        else:
            diff_depth_path = _binance_diff_depth_path(symbol, 100)
            trade_path = s.get("trade_path") or f"/ws/{_normalize_symbol(symbol)}@trade"
            plan["mode"] = "diff_only_trade_dedicated"
            plan["diff_depth_path"] = diff_depth_path
            plan["orderbook_path"] = diff_depth_path
            plan["depth_path"] = diff_depth_path
            plan["trade_path"] = trade_path
            plan["mark_price_path"] = s.get("mark_price_path") or f"/ws/{_normalize_symbol(symbol)}@markPrice"
            plan["orderbook_full_url"] = f"{plan['url']}{plan['diff_depth_path']}"
            plan["trade_full_url"] = f"{plan['url']}{plan['trade_path']}"
            plan["all_orderbook_full_urls"] = [f"{u}{diff_depth_path}" for u in ws_urls]
            plan["all_trade_full_urls"] = [f"{u}{trade_path}" for u in ws_urls]
    elif venue == "binance_spot":
        book_ticker_path = s.get("book_ticker_path") or f"/ws/{_normalize_symbol(symbol)}@bookTicker"
        trade_path = s.get("trade_path") or f"/ws/{_normalize_symbol(symbol)}@aggTrade"
        plan["mode"] = "diff_only_trade_dedicated"
        ws_urls = list(v.get("ws_urls") or [v["base_ws"]])
        plan["url"] = ws_urls[0]
        plan["ws_urls"] = ws_urls
        plan["book_ticker_path"] = book_ticker_path
        plan["trade_path"] = trade_path
        plan["orderbook_full_url"] = f"{plan['url']}{book_ticker_path}"
        plan["trade_full_url"] = f"{plan['url']}{trade_path}"
        plan["all_orderbook_full_urls"] = [f"{u}{book_ticker_path}" for u in ws_urls]
        plan["all_trade_full_urls"] = [f"{u}{trade_path}" for u in ws_urls]
    elif venue == "bybit":
        plan["mode"] = "bybit_v5"
        plan["url"] = v["base_ws"]
        symbol_u = symbol.upper()
        ob_cfg = s.get("orderbook", {}) or {}
        lvl = int(ob_cfg.get("level", 50))
        plan["subscribe_payloads"] = [
            {"op": "subscribe", "args": [f"orderbook.{lvl}.{symbol_u}"]},
            {"op": "subscribe", "args": [f"publicTrade.{symbol_u}"]},
            {"op": "subscribe", "args": [f"tickers.{symbol_u}"]},
        ]
        plan["orderbook"] = {"level": lvl, **ob_cfg}
    else:
        raise KeyError(f"Unsupported venue: {venue}")

    return plan


def venues() -> list[str]:
    return list(EXCHANGES.keys())


def symbols(venue: str) -> list[str]:
    _assert_supported(venue)
    return list(EXCHANGES[venue]["symbols"].keys())
