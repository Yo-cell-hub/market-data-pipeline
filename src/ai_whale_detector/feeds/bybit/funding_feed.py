#!/usr/bin/env python3
"""
Bybit v5 funding feed consumer.

Establishes websocket connection, uses BybitFeedManager to dispatch
fast-path data and funding data into separate queues, and yields
from the funding_queue.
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

from ai_whale_detector.feeds.exchange import get_stream_plan
from ai_whale_detector.feeds.bybit.liquidation_feed import (
    _pinger,
    _idle_watchdog,
    _ws_connect_kwargs,
)
from ai_whale_detector.feeds.bybit.feed_manager import BybitFeedManager

logger = logging.getLogger(__name__)


async def funding_feed(
    venue: str,
    symbol: str,
    stop_event: asyncio.Event | None = None,
) -> AsyncGenerator[dict[str, Any]]:
    plan = get_stream_plan(venue, symbol)
    url = str(plan.get("url") or "")
    if not url:
        raise RuntimeError(f"Missing Bybit WS url for {venue}:{symbol}")

    symbol_u = symbol.upper()
    
    # We subscribe to tickers to get funding rate
    subscribe_payloads = [{"op": "subscribe", "args": [f"tickers.{symbol_u}"]}]

    idle_timeout = float(plan.get("trade_watchdog_timeout_s", 30.0))
    ping_interval = float(plan.get("ws_ping_interval", 20.0))
    reconnect_delay = float(plan.get("reconnect_delay", 2.0))

    while True:
        if stop_event and stop_event.is_set():
            return

        last_msg = {"value": asyncio.get_running_loop().time()}
        manager = BybitFeedManager()

        try:
            async with websockets.connect(url, **_ws_connect_kwargs()) as ws:
                ping_task = asyncio.create_task(_pinger(ws, ping_interval))
                watchdog_task = asyncio.create_task(_idle_watchdog(ws, last_msg, idle_timeout))

                try:
                    for payload in subscribe_payloads:
                        await ws.send(json.dumps(payload))

                    # Start the dispatcher in the background
                    dispatcher_task = asyncio.create_task(manager.handle_ticker_stream(ws))

                    # Consume from the funding queue
                    while True:
                        if stop_event and stop_event.is_set():
                            return
                        
                        try:
                            # Wait for funding data with a timeout to allow checking stop_event
                            funding_data = await asyncio.wait_for(manager.funding_queue.get(), timeout=1.0)
                            last_msg["value"] = asyncio.get_running_loop().time()
                            yield funding_data
                        except asyncio.TimeoutError:
                            # Timeout just means no funding data in the last second
                            # Check if the dispatcher task crashed
                            if dispatcher_task.done():
                                exc = dispatcher_task.exception()
                                if exc:
                                    logger.error(f"Bybit dispatcher task failed: {exc}")
                                break # break out to reconnect

                finally:
                    ping_task.cancel()
                    watchdog_task.cancel()
                    if 'dispatcher_task' in locals():
                        dispatcher_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await ping_task
                        await watchdog_task
                        if 'dispatcher_task' in locals():
                            await dispatcher_task

        except Exception as exc:
            logger.warning("bybit_funding_ws_error", extra={"err": str(exc), "url": url})

        await asyncio.sleep(reconnect_delay)
