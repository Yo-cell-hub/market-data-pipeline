#!/usr/bin/env python3
"""
Binance USDⓈ-M Futures liquidation feed (@forceOrder) — async generator.

Yields normalized liquidation events:
{
  "exchange", "symbol",
  "timestamp", "ts_iso", "ts_exchange_ms",
  "price", "size", "side", "liquidated_side",
  "amount_usdt", "notional_usd",
  "status", "is_liquidation",
  "raw"
}
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import random
import socket
import ssl
import time
from collections.abc import AsyncGenerator, Mapping
from typing import Any, TypedDict

import websockets
from websockets import ConnectionClosed
from websockets.exceptions import (
    ConnectionClosedError,
    InvalidHandshake,
    InvalidURI,
    NegotiationError,
    PayloadTooBig,
    WebSocketException,
)

from ai_whale_detector.feeds.exchange import get_stream_plan, get_symbol_meta

logger = logging.getLogger(__name__)


def _utc_iso(ts: float) -> str:
    ms = int((ts % 1) * 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ts)) + f".{ms:03d}Z"


async def _pinger(ws: Any, interval: float, stop_event: asyncio.Event | None) -> None:
    if stop_event is None:
        return
    # Capture for Pyre: 'stopper' is definitely not None provided we don't reassign it
    stopper = stop_event
    try:
        while True:
            if stopper.is_set():
                break
            await asyncio.sleep(interval)
            try:
                pong = await ws.ping()
                await asyncio.wait_for(pong, timeout=max(1.0, interval / 2))
            except (TimeoutError, ConnectionClosed, ConnectionClosedError):
                break
    except asyncio.CancelledError:
        pass


async def _connection_watchdog(
    ws, last_msg_ts: dict[str, float], timeout_s: float, stop_event: asyncio.Event | None
) -> None:
    if stop_event is None:
        return
    stopper = stop_event
    loop = asyncio.get_running_loop()
    try:
        while True:
            if stopper.is_set():
                return
            await asyncio.sleep(1.0)
            if loop.time() - last_msg_ts["value"] > timeout_s:
                await ws.close()
                return
    except asyncio.CancelledError:
        pass


def _fpos(x: Any) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v > 0.0 else None


def _ms_to_s(ts_ms: Any, fallback: float) -> float:
    try:
        v = float(ts_ms)
    except (TypeError, ValueError):
        return fallback
    return v / 1000.0 if v > 1e12 else v


def _endpoint_candidates(plan: Mapping[str, Any], symbol: str) -> list[str]:
    s = symbol.lower()
    base = str(plan.get("base_ws", "") or "").rstrip("/")
    ws_urls = list(plan.get("ws_urls") or ([] if not base else [base]))
    candidates: list[str] = []

    plan_url = str(plan.get("url") or "")
    if plan_url and ("/ws/" in plan_url.lower()) and ("@forceorder" in plan_url.lower()):
        candidates.append(plan_url)

    liq_path = plan.get("liquidation_path")
    for host in ws_urls:
        host = (host or "").rstrip("/")
        if not host:
            continue
        if liq_path:
            candidates.append(f"{host}{liq_path}")
        else:
            candidates.append(f"{host}/ws/{s}@forceOrder")

    uniq: list[str] = []
    seen = set()
    for u in candidates:
        if u and u not in seen:
            uniq.append(u)
            seen.add(u)
    return uniq


def _normalize_binance_liquidation(
    msg: Mapping[str, Any],
    symbol: str,
    usd_per_unit: float,
) -> dict[str, Any] | None:
    try:
        payload = msg.get("data", msg)
        if not isinstance(payload, Mapping):
            return None
        if payload.get("e") != "forceOrder":
            return None
            
        # Filter out Coin-Margined liquidations to stay pure USD-M
        if payload.get("st") == 2:
            return None

        order = payload.get("o")
        if not isinstance(order, Mapping):
            return None

        sym = str(order.get("s") or symbol).upper()
        if symbol != "!forceOrder@arr":
            clean_sym = sym.removesuffix(".P")
            clean_target = symbol.upper().removesuffix(".P")
            if clean_sym != clean_target:
                return None

        size = _fpos(order.get("q"))
        if size is None:
            return None

        price = _fpos(order.get("ap")) or _fpos(order.get("p"))
        side_raw = str(order.get("S") or "").strip().lower()
        side = "buy" if side_raw == "buy" else "sell"
        # Binance: S = ORDER side (not position side like Bybit).
        # BUY order → engine buys to close a SHORT → short liquidated.
        # SELL order → engine sells to close a LONG → long liquidated.
        liquidated_side = "short" if side == "buy" else "long"
        status = str(order.get("X") or "").strip().upper()

        ts_ms = order.get("T", payload.get("E", 0))
        ts = _ms_to_s(ts_ms, time.time())

        notional_quote = price * size if price is not None else None
        notional_usd = None
        if notional_quote is not None:
            notional_usd = notional_quote * (usd_per_unit if usd_per_unit > 0 else 1.0)

        return {
            "exchange": "binance",
            "symbol": sym,
            "timestamp": ts,
            "ts_iso": _utc_iso(ts),
            "ts_exchange_ms": int(float(ts_ms)) if isinstance(ts_ms, (int, float)) else int(ts * 1000),
            "price": price,
            "size": size,
            "side": side,
            "liquidated_side": liquidated_side,
            "amount_usdt": notional_quote,
            "notional_usd": notional_usd,
            "status": status,
            "is_liquidation": True,
            "raw": order,
        }
    except (TypeError, ValueError, KeyError):
        return None


class WSConnectKwargs(TypedDict, total=False):
    open_timeout: float | None
    close_timeout: float | None
    max_queue: int | tuple[int | None, int | None] | None
    max_size: int | None
    compression: str | None
    ping_interval: float | None
    ping_timeout: float | None
    family: int
    ssl: ssl.SSLContext


def _ws_connect_kwargs() -> WSConnectKwargs:
    def _fpos_env_float(key: str) -> float | None:
        v = os.getenv(key)
        if v is None:
            return None
        try:
            v = float(v)
        except ValueError:
            return None
        return v if v > 0.0 else None

    kwargs: WSConnectKwargs = {}
    open_timeout = _fpos_env_float("WS_OPEN_TIMEOUT")
    close_timeout = _fpos_env_float("WS_CLOSE_TIMEOUT")
    ping_interval = _fpos_env_float("WS_PING_INTERVAL")
    ping_timeout = _fpos_env_float("WS_PING_TIMEOUT")
    if open_timeout is not None:
        kwargs["open_timeout"] = open_timeout
    if close_timeout is not None:
        kwargs["close_timeout"] = close_timeout
    if ping_interval is not None:
        kwargs["ping_interval"] = ping_interval
    if ping_timeout is not None:
        kwargs["ping_timeout"] = ping_timeout

    max_queue = os.getenv("WS_MAX_QUEUE")
    if max_queue:
        try:
            kwargs["max_queue"] = int(max_queue)
        except ValueError:
            pass

    max_size = os.getenv("WS_MAX_SIZE")
    if max_size:
        try:
            kwargs["max_size"] = int(max_size)
        except ValueError:
            pass

    if os.getenv("WS_FORCE_IPV4", "") == "1":
        kwargs["family"] = socket.AF_INET
    if os.getenv("WS_FORCE_IPV6", "") == "1":
        kwargs["family"] = socket.AF_INET6

    if os.getenv("WS_DISABLE_COMPRESSION", "") == "1":
        kwargs["compression"] = None

    if os.getenv("WS_TLS_INSECURE", "") == "1":
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        kwargs["ssl"] = ctx

    return kwargs


async def liquidation_feed(
    venue: str,
    symbol: str,
    stop_event: asyncio.Event | None = None,
) -> AsyncGenerator[dict[str, Any]]:
    plan = get_stream_plan(venue, symbol)
    meta = get_symbol_meta(venue, symbol)
    usd_per_unit = float(meta.get("usd_per_unit", 1.0))
    urls = _endpoint_candidates(plan, symbol)
    if not urls:
        raise RuntimeError(f"No liquidation endpoints for {venue}:{symbol}")

    reconnect_delay = float(plan.get("reconnect_delay", 2.0))
    idle_timeout = float(plan.get("trade_watchdog_timeout_s", 30.0))
    requires_ping = bool(plan.get("requires_ping", False))
    ping_interval = float(plan.get("ws_ping_interval", 20.0))

    while True:
        if stop_event is not None and stop_event.is_set():
            return

        url = random.choice(urls)
        last_msg_ts = {"value": asyncio.get_running_loop().time()}

        try:
            async with websockets.connect(url, **_ws_connect_kwargs()) as ws:
                ws_ping_task = None
                watchdog_task = None

                if requires_ping:
                    ws_ping_task = asyncio.create_task(_pinger(ws, ping_interval, stop_event))
                watchdog_task = asyncio.create_task(_connection_watchdog(ws, last_msg_ts, idle_timeout, stop_event))

                try:
                    async for raw in ws:
                        if stop_event is not None and stop_event.is_set():
                            return
                        last_msg_ts["value"] = asyncio.get_running_loop().time()
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        evt = _normalize_binance_liquidation(msg, symbol, usd_per_unit)
                        if evt is not None:
                            yield evt
                finally:
                    # Capture to locals again for safety in finally block
                    pinger = ws_ping_task
                    watchdog = watchdog_task

                    if pinger is not None:
                        pinger.cancel()
                    if watchdog is not None:
                        watchdog.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        if pinger is not None:
                            await pinger
                        if watchdog is not None:
                            await watchdog

        except (
            InvalidURI,
            InvalidHandshake,
            NegotiationError,
            ConnectionClosed,
            ConnectionClosedError,
            PayloadTooBig,
            WebSocketException,
            ConnectionError,
            OSError,
        ) as exc:
            logger.warning("binance_liquidation_ws_error", extra={"err": str(exc), "url": url})

        await asyncio.sleep(reconnect_delay)
