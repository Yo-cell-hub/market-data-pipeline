#!/usr/bin/env python3
"""
Binance USDⓈ-M Futures funding feed (@markPrice) — async generator.

Yields normalized funding events:
{
  "venue": "binance",
  "symbol": "BTCUSDT",
  "funding_rate": 0.0001,
  "next_funding_ts": 123456789,
  "ts": 123456780
}
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
from collections.abc import AsyncGenerator
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed, ConnectionClosedError

from ai_whale_detector.feeds.exchange import get_stream_plan
from ai_whale_detector.feeds.binance.liquidation_feed import (
    _pinger,
    _connection_watchdog,
    _ws_connect_kwargs,
)

logger = logging.getLogger(__name__)


def _normalize_binance_funding(
    msg: dict[str, Any],
    symbol: str,
) -> dict[str, Any] | None:
    try:
        if not isinstance(msg, dict):
            return None
        if msg.get("e") != "markPriceUpdate":
            return None

        sym = str(msg.get("s") or symbol).upper()
        clean_sym = sym.removesuffix(".P")
        clean_target = symbol.upper().removesuffix(".P")
        if clean_sym != clean_target:
            return None

        mark_price = float(msg.get("p", 0))
        index_price = float(msg.get("i", 0))
        
        # Use the official exchange-provided funding rate
        funding_rate = float(msg.get("r", 0))
            
        next_funding_time = int(msg["T"])
        ts_ms = int(msg.get("E", time.time() * 1000))

        return {
            "venue": "binance",
            "symbol": sym,
            "funding_rate": funding_rate,
            "next_funding_ts": next_funding_time,
            "ts": ts_ms,
        }
    except (TypeError, ValueError, KeyError):
        return None


async def funding_feed(
    venue: str,
    symbol: str,
    stop_event: asyncio.Event | None = None,
) -> AsyncGenerator[dict[str, Any]]:
    plan = get_stream_plan(venue, symbol)
    base_urls = list(plan.get("ws_urls") or [])
    if not base_urls:
        raise RuntimeError(f"No websocket endpoints for {venue}:{symbol}")
    
    mark_price_path = plan.get("mark_price_path")
    if not mark_price_path:
        raise RuntimeError(f"Missing mark_price_path for {venue}:{symbol}")

    urls = [f"{base.rstrip('/')}{mark_price_path}" for base in base_urls if base]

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
                        
                        # Binance sometimes sends lists in other streams, but markPrice is usually a dict.
                        # Handle potential list wrapper just in case.
                        if isinstance(msg, list):
                            for item in msg:
                                evt = _normalize_binance_funding(item, symbol)
                                if evt is not None:
                                    yield evt
                        else:
                            evt = _normalize_binance_funding(msg, symbol)
                            if evt is not None:
                                yield evt
                finally:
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

        except Exception as exc:
            logger.warning("binance_funding_ws_error", extra={"err": str(exc), "url": url})

        await asyncio.sleep(reconnect_delay)
