#!/usr/bin/env python3
"""
Hyperliquid funding feed (@webData2) — async generator.

Yields normalized funding events:
{
  "venue": "hyperliquid",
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
import time
from collections.abc import AsyncGenerator
from typing import Any

import websockets

logger = logging.getLogger(__name__)


def _get_next_hour_ms() -> int:
    """Hyperliquid funding is hourly. Return the timestamp of the next hour mark in ms."""
    current_time = time.time()
    next_hour = (int(current_time) // 3600 + 1) * 3600
    return next_hour * 1000


async def funding_feed(
    venue: str,
    symbol: str,
    stop_event: asyncio.Event | None = None,
) -> AsyncGenerator[dict[str, Any]]:
    # For Hyperliquid, the endpoint is standard
    url = "wss://api.hyperliquid.xyz/ws"
    
    # Strip USDT to get the Hyperliquid base coin
    target_coin = symbol.upper().replace("USDT", "")
    
    reconnect_delay = 2.0

    while True:
        if stop_event is not None and stop_event.is_set():
            return

        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                # Subscribe to webData2 which contains assetCtxs and universe
                sub_msg = {
                    "method": "subscribe",
                    "subscription": {
                        "type": "webData2",
                        "user": "0x0000000000000000000000000000000000000000"
                    }
                }
                await ws.send(json.dumps(sub_msg))

                async for raw in ws:
                    if stop_event is not None and stop_event.is_set():
                        return
                    
                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    
                    if "data" in msg and "assetCtxs" in msg["data"] and "meta" in msg["data"]:
                        universe = msg["data"]["meta"].get("universe", [])
                        ctxs = msg["data"].get("assetCtxs", [])
                        
                        target_idx = -1
                        for idx, coin_meta in enumerate(universe):
                            if coin_meta.get("name") == target_coin:
                                target_idx = idx
                                break
                        
                        if target_idx != -1 and target_idx < len(ctxs):
                            ctx = ctxs[target_idx]
                            funding_rate = float(ctx.get("funding", 0))
                            ts_ms = int(time.time() * 1000)
                            
                            yield {
                                "venue": venue,
                                "symbol": symbol,
                                "funding_rate": funding_rate,
                                "next_funding_ts": _get_next_hour_ms(),
                                "ts": ts_ms,
                            }
                            
        except Exception as exc:
            logger.warning("hyperliquid_funding_ws_error", extra={"err": str(exc), "url": url})

        await asyncio.sleep(reconnect_delay)
