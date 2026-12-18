#!/usr/bin/env python3
"""
Bybit v5 liquidation feed (allLiquidation) — async generator.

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
import socket
import ssl
import time
from collections.abc import AsyncGenerator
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
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ts)) + f".{int((ts % 1) * 1000):03d}Z"


async def _pinger(ws: Any, interval: float) -> None:
    try:
        while True:
            await asyncio.sleep(interval)
            try:
                await asyncio.wait_for(
                    ws.send(json.dumps({"req_id": "ping", "op": "ping"})),
                    timeout=max(1.0, interval / 2)
                )
            except (TimeoutError, ConnectionClosed, ConnectionClosedError):
                break
    except asyncio.CancelledError:
        pass


async def _idle_watchdog(ws, last_msg: dict[str, float], timeout_s: float) -> None:
    loop = asyncio.get_running_loop()
    try:
        while True:
            await asyncio.sleep(1.0)
            if loop.time() - last_msg["value"] > timeout_s:
                await ws.close()
                return
    except asyncio.CancelledError:
        pass


def _fpos(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0.0 else None


def _ms_to_s(ts_ms: Any, fallback: float) -> float:
    try:
        parsed = float(ts_ms)
    except (TypeError, ValueError):
        return fallback
    return parsed / 1000.0 if parsed > 1e12 else parsed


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


def _normalize_bybit_liquidation(
    msg: dict[str, Any],
    symbol_u: str,
    usd_per_unit: float,
) -> list[dict[str, Any]]:
    if not isinstance(msg, dict):
        return []
    topic = str(msg.get("topic", ""))
    if not topic.startswith("allLiquidation"):
        return []

    data = msg.get("data")
    rows: list[dict[str, Any]] = []
    if isinstance(data, list):
        rows = [row for row in data if isinstance(row, dict)]
    elif isinstance(data, dict):
        inner = data.get("list")
        if isinstance(inner, list):
            rows = [row for row in inner if isinstance(row, dict)]
    if not rows:
        return []

    out: list[dict[str, Any]] = []
    for row in rows:
        sym = str(row.get("s") or symbol_u).upper()
        if sym != symbol_u:
            continue
        size = _fpos(row.get("v"))
        if size is None:
            continue
        price = _fpos(row.get("p"))
        side_raw = str(row.get("S") or row.get("side") or "").strip().lower()
        if side_raw not in {"buy", "sell"}:
            logger.warning(
                "bybit_liquidation_side_unexpected",
                extra={"side_raw": side_raw, "symbol": sym, "row": row},
            )
        side = "buy" if side_raw == "buy" else "sell"
        # Bybit V5: Buy update => long position liquidated; Sell update => short liquidated.
        liquidated_side = "long" if side == "buy" else "short"
        ts_ms = row.get("T", msg.get("ts"))
        ts = _ms_to_s(ts_ms, time.time())

        notional_quote = price * size if price is not None else None
        notional_usd = None
        if notional_quote is not None:
            notional_usd = notional_quote * (usd_per_unit if usd_per_unit > 0 else 1.0)

        out.append(
            {
                "exchange": "bybit",
                "symbol": sym,
                "timestamp": ts,
                "ts_iso": _utc_iso(ts),
                "ts_exchange_ms": int(float(ts_ms)) if isinstance(ts_ms, int | float) else int(ts * 1000),
                "price": price,
                "size": size,
                "side": side,
                "liquidated_side": liquidated_side,
                "amount_usdt": notional_quote,
                "notional_usd": notional_usd,
                "status": "FILLED",
                "is_liquidation": True,
                "raw": row,
            }
        )

    return out


async def liquidation_feed(
    venue: str,
    symbol: str,
    stop_event: asyncio.Event | None = None,
) -> AsyncGenerator[dict[str, Any]]:
    plan = get_stream_plan(venue, symbol)
    meta = get_symbol_meta(venue, symbol)
    usd_per_unit = float(meta.get("usd_per_unit", 1.0))
    symbol_u = symbol.upper()
    url = str(plan.get("url") or "")
    if not url:
        raise RuntimeError(f"Missing Bybit WS url for {venue}:{symbol}")

    subscribe_payloads = list(plan.get("subscribe_payloads") or [])
    liq_sub = {"op": "subscribe", "args": [f"allLiquidation.{symbol_u}"]}
    subscribe_payloads.append(liq_sub)

    idle_timeout = float(plan.get("trade_watchdog_timeout_s", 30.0))
    ping_interval = float(plan.get("ws_ping_interval", 20.0))
    reconnect_delay = float(plan.get("reconnect_delay", 2.0))

    while True:
        if stop_event and stop_event.is_set():
            return

        last_msg = {"value": asyncio.get_running_loop().time()}
        try:
            async with websockets.connect(url, **_ws_connect_kwargs()) as ws:
                ping_task = asyncio.create_task(_pinger(ws, ping_interval))
                watchdog_task = asyncio.create_task(_idle_watchdog(ws, last_msg, idle_timeout))

                try:
                    for payload in subscribe_payloads:
                        await ws.send(json.dumps(payload))

                    async for raw in ws:
                        if stop_event and stop_event.is_set():
                            return
                        last_msg["value"] = asyncio.get_running_loop().time()
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        events = _normalize_bybit_liquidation(msg, symbol_u, usd_per_unit)
                        for evt in events:
                            yield evt
                finally:
                    ping_task.cancel()
                    if watchdog_task is not None:
                        watchdog_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await ping_task
                        if watchdog_task is not None:
                            await watchdog_task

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
            logger.warning("bybit_liquidation_ws_error", extra={"err": str(exc), "url": url})

        await asyncio.sleep(reconnect_delay)
