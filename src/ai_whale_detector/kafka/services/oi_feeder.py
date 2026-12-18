#!/usr/bin/env python3
"""
Open Interest feeder (Binance + Bybit) via WebSockets.

Streams real-time open interest and mark price data to Kafka.

Env:
  OI_TOPIC                 (default ref.open_interest)
  OI_SYMBOLS               (comma list; optional global override)
  OI_BINANCE_SYMBOLS       (comma list; optional override)
  OI_BYBIT_SYMBOLS         (comma list; optional override)
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
from typing import Any

import aiohttp
import websockets
from websockets.exceptions import ConnectionClosed

from ai_whale_detector.feeds.exchange import get_symbol_meta, symbols as exchange_symbols
from ai_whale_detector.kafka.config import KafkaSettings, topic_name
from ai_whale_detector.kafka.helpers import encode_json, kafka_producer
from ai_whale_detector.state import RedisStateStore
from core.logger_setup import get_logger

log = get_logger("oi.feeder.ws")

BINANCE_USDM_WS = "wss://fstream.binance.com/ws"
BINANCE_COINM_WS = "wss://dstream.binance.com/ws"

BYBIT_LINEAR_WS = "wss://stream.bybit.com/v5/public/linear"
BYBIT_INVERSE_WS = "wss://stream.bybit.com/v5/public/inverse"


def _csv_env(name: str) -> list[str]:
    raw = os.getenv(name, "") or ""
    return [x.strip().upper() for x in raw.split(",") if x.strip()]


def _float(x: Any) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _binance_symbols() -> list[str]:
    override = _csv_env("OI_BINANCE_SYMBOLS") or _csv_env("OI_SYMBOLS")
    if override:
        return list(dict.fromkeys(s.upper().removesuffix(".P") for s in override))
    return list(dict.fromkeys(s.upper().removesuffix(".P") for s in exchange_symbols("binance")))


def _bybit_symbols() -> list[str]:
    override = _csv_env("OI_BYBIT_SYMBOLS") or _csv_env("OI_SYMBOLS")
    if override:
        return list(dict.fromkeys(s.upper().removesuffix(".P") for s in override))
    return list(dict.fromkeys(s.upper().removesuffix(".P") for s in exchange_symbols("bybit")))


def _hyperliquid_symbols() -> list[str]:
    override = _csv_env("OI_HYPERLIQUID_SYMBOLS") or _csv_env("OI_SYMBOLS")
    if override:
        return override
    return ["BTCUSDT", "ETHUSDT", "SOLUSDT", "SUIUSDT", "LINKUSDT"]


def _bybit_category(symbol: str) -> str:
    meta = get_symbol_meta("bybit", symbol)
    quote = str(meta.get("quote_currency") or "").upper()
    if quote == "USD":
        return "inverse"
    return "linear"


def _binance_market_type(symbol: str) -> str:
    meta = get_symbol_meta("binance", symbol)
    quote = str(meta.get("quote_currency") or "").upper()
    if quote == "USD":
        return "coinm"
    return "usdm"


async def _hydrate_oi_state_from_redis(
    store: RedisStateStore,
    pairs: list[tuple[str, str]],
) -> dict[tuple[str, str], float]:
    state: dict[tuple[str, str], float] = {}
    for venue, symbol in pairs:
        payload = await store.load_open_interest_state(venue, symbol)
        if not isinstance(payload, dict):
            continue
        oi_usd = _float(payload.get("open_interest_usd"))
        if oi_usd is None:
            continue
        state[(venue, symbol)] = oi_usd
    return state


async def binance_rest_polling_task(
    symbols: list[str],
    market_type: str,
    queue: asyncio.Queue,
    store: RedisStateStore,
    oi_state_usd: dict[tuple[str, str], float],
):
    venue = "binance"
    poll_interval_s = 5.0
    
    base_url = "https://fapi.binance.com" if market_type == "usdm" else "https://dapi.binance.com"
    prefix = "fapi" if market_type == "usdm" else "dapi"
    mp_endpoint = f"{base_url}/{prefix}/v1/premiumIndex"
    oi_endpoint = f"{base_url}/{prefix}/v1/openInterest"
    
    mark_prices: dict[str, float] = {}
    
    log.info(f"binance_{market_type}_rest_polling_started", extra={"url": base_url, "symbols": len(symbols)})

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                # 1. Fetch Mark Prices
                async with session.get(mp_endpoint, timeout=5.0) as resp:
                    resp.raise_for_status()
                    mp_data = await resp.json()
                    if isinstance(mp_data, list):
                        for item in mp_data:
                            sym = item.get("symbol", "").upper()
                            mp = _float(item.get("markPrice"))
                            if sym and mp is not None:
                                mark_prices[sym] = mp

                # 2. Fetch Open Interest for each symbol concurrently
                sem = asyncio.Semaphore(20)

                async def fetch_oi(sym: str):
                    async with sem:
                        async with session.get(f"{oi_endpoint}?symbol={sym}", timeout=5.0) as resp:
                            resp.raise_for_status()
                            data = await resp.json()
                            return sym, data

                tasks = [fetch_oi(sym) for sym in symbols]
                results = await asyncio.gather(*tasks, return_exceptions=True)

                for res in results:
                    if isinstance(res, Exception):
                        log.warning(f"binance_{market_type}_rest_symbol_error", extra={"err": str(res)})
                        continue

                    sym, data = res
                    oi_raw = _float(data.get("openInterest"))
                    ts_ms = _float(data.get("time"))
                    
                    if not sym or oi_raw is None:
                        continue
                        
                    mark_price = mark_prices.get(sym)
                    contract_value = float(get_symbol_meta("binance", sym).get("contract_value") or 1.0)
                    
                    oi_usd = None
                    if market_type == "usdm" and mark_price:
                        oi_usd = oi_raw * mark_price
                    elif market_type == "coinm":
                        oi_usd = oi_raw * contract_value

                    state_key = (venue, sym)
                    prev_oi_usd = oi_state_usd.get(state_key)
                    
                    oi_delta_usd = (oi_usd - prev_oi_usd) if (oi_usd is not None and prev_oi_usd is not None) else None
                    oi_delta_pct = None
                    if oi_usd is not None and prev_oi_usd is not None and prev_oi_usd != 0.0:
                        oi_delta_pct = ((oi_usd - prev_oi_usd) / prev_oi_usd) * 100.0

                    # We check if OI actually changed to prevent spamming Kafka with identical records every 5 seconds
                    # Bybit sends deltas so it naturally only pushes changes. We emulate that behavior here.
                    # Always push if prev_oi_usd is None (first time)
                    if prev_oi_usd is not None and prev_oi_usd == oi_usd:
                        continue

                    if oi_usd is not None:
                        oi_state_usd[state_key] = oi_usd
                        
                        # Store in Redis directly (awaiting prevents connection pool exhaustion)
                        await store.store_open_interest_state(
                            venue,
                            sym,
                            {
                                "timestamp": time.time(),
                                "venue": venue,
                                "symbol": sym,
                                "open_interest_usd": oi_usd,
                            },
                        )

                    payload = {
                        "timestamp": time.time(),
                        "venue": venue,
                        "symbol": sym,
                        "market_type": market_type,
                        "open_interest": oi_raw,
                        "open_interest_usd": oi_usd,
                        "oi_delta_usd": oi_delta_usd,
                        "oi_delta_pct": oi_delta_pct,
                        "mark_price": mark_price,
                        "ts_exchange_ms": int(ts_ms) if ts_ms else None,
                        "source": "rest_poll",
                    }
                    
                    await queue.put((f"{venue}:{sym}".encode(), payload))
                        
            except Exception as e:
                log.warning(f"binance_{market_type}_rest_error", extra={"err": str(e)})
                
            await asyncio.sleep(poll_interval_s)



async def bybit_ws_task(
    symbols: list[str],
    category: str,
    queue: asyncio.Queue,
    store: RedisStateStore,
    oi_state_usd: dict[tuple[str, str], float],
):
    ws_url = BYBIT_LINEAR_WS if category == "linear" else BYBIT_INVERSE_WS
    venue = "bybit"

    # ── Snapshot/Delta Cache (Official Bybit V5 Pattern) ─────────
    # The first message per symbol is a full "snapshot" containing all
    # ticker fields.  Subsequent messages are "delta" pushes every
    # 100ms that OMIT any field whose value hasn't changed.  We cache
    # the snapshot and merge deltas so we always have a complete view.
    snapshots: dict[str, dict[str, Any]] = {}

    # All four OI fields from official Bybit docs.  If ANY of these
    # appear in a delta, it means Open Interest changed.
    OI_FIELDS = frozenset({
        "openInterest", "openInterestValue",
        "singleOpenInterest", "singleOpenInterestValue",
    })

    topics = [f"tickers.{s}" for s in symbols]

    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=None) as ws:
                log.info(f"bybit_{category}_ws_connected", extra={"url": ws_url, "symbols": len(symbols)})

                # Clear cache on reconnect to force a fresh snapshot
                snapshots.clear()

                # Subscribe — Bybit v5 max 10 topics per request
                chunk_size = 10
                for i in range(0, len(topics), chunk_size):
                    chunk = topics[i:i + chunk_size]
                    sub_msg = {
                        "op": "subscribe",
                        "args": chunk,
                    }
                    await ws.send(json.dumps(sub_msg))

                async for msg in ws:
                    data = json.loads(msg)
                    if "topic" not in data or not data["topic"].startswith("tickers."):
                        continue

                    payload_data = data.get("data", {})
                    sym = payload_data.get("symbol")
                    if not sym:
                        continue

                    msg_type = data.get("type", "delta")

                    # ── Snapshot / Delta Merge ───────────────────────
                    if msg_type == "snapshot" or sym not in snapshots:
                        # First message or explicit snapshot: store full state
                        snapshots[sym] = dict(payload_data)
                    else:
                        # Delta: merge only the fields that changed
                        snapshots[sym].update(payload_data)

                    # Check if ANY OI field changed in this specific push.
                    # If none changed, this is a markPrice/fundingRate-only
                    # delta and we skip OI processing.
                    if not (OI_FIELDS & payload_data.keys()):
                        continue

                    # Read from the merged snapshot (always complete)
                    cached = snapshots[sym]

                    oi_raw = _float(cached.get("openInterest"))
                    oi_usd = _float(cached.get("openInterestValue"))
                    mark_price = _float(cached.get("markPrice"))
                    ts_ms = _float(data.get("ts"))

                    if oi_raw is None:
                        continue

                    if oi_usd is None:
                        if category == "inverse":
                            oi_usd = oi_raw
                        elif mark_price:
                            oi_usd = oi_raw * mark_price

                    state_key = (venue, sym)
                    prev_oi_usd = oi_state_usd.get(state_key)

                    oi_delta_usd = (oi_usd - prev_oi_usd) if (oi_usd is not None and prev_oi_usd is not None) else None
                    oi_delta_pct = None
                    if oi_usd is not None and prev_oi_usd is not None and prev_oi_usd != 0.0:
                        oi_delta_pct = ((oi_usd - prev_oi_usd) / prev_oi_usd) * 100.0

                    if oi_usd is not None:
                        oi_state_usd[state_key] = oi_usd

                        asyncio.create_task(
                            store.store_open_interest_state(
                                venue,
                                sym,
                                {
                                    "timestamp": time.time(),
                                    "venue": venue,
                                    "symbol": sym,
                                    "open_interest_usd": oi_usd,
                                },
                            )
                        )

                    payload = {
                        "timestamp": time.time(),
                        "venue": venue,
                        "symbol": sym,
                        "market_type": category,
                        "open_interest": oi_raw,
                        "open_interest_usd": oi_usd,
                        "oi_delta_usd": oi_delta_usd,
                        "oi_delta_pct": oi_delta_pct,
                        "mark_price": mark_price,
                        "ts_exchange_ms": int(ts_ms) if ts_ms else None,
                        "source": "websocket",
                    }

                    await queue.put((f"{venue}:{sym}".encode(), payload))

        except (ConnectionClosed, Exception) as e:
            log.warning(f"bybit_{category}_ws_disconnected", extra={"err": str(e)})
            await asyncio.sleep(5)


async def hyperliquid_rest_polling_task(
    symbols: list[str],
    queue: asyncio.Queue,
    store: RedisStateStore,
    oi_state_usd: dict[tuple[str, str], float],
):
    venue = "hyperliquid"
    poll_interval_s = 5.0
    endpoint = "https://api.hyperliquid.xyz/info"
    payload = {"type": "metaAndAssetCtxs"}
    
    # Strip USDT for matching HL coin name (e.g. BTCUSDT -> BTC)
    hl_coins = [s.replace("USDT", "") for s in symbols]
    
    log.info("hyperliquid_rest_polling_started", extra={"url": endpoint, "symbols": len(symbols)})

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with session.post(endpoint, json=payload, timeout=5.0) as resp:
                    resp.raise_for_status()
                    data = await resp.json()
                    
                    universe = data[0].get("universe", [])
                    ctxs = data[1]
                    
                    for idx, uni in enumerate(universe):
                        coin = uni.get("name")
                        if coin not in hl_coins:
                            continue
                            
                        ctx = ctxs[idx]
                        oi_base = _float(ctx.get("openInterest"))
                        mark_px = _float(ctx.get("markPx"))
                        
                        sym = f"{coin}USDT"
                        
                        if oi_base is None or mark_px is None:
                            continue
                            
                        oi_usd = oi_base * mark_px
                        
                        state_key = (venue, sym)
                        prev_oi_usd = oi_state_usd.get(state_key)
                        
                        oi_delta_usd = (oi_usd - prev_oi_usd) if (oi_usd is not None and prev_oi_usd is not None) else None
                        oi_delta_pct = None
                        if oi_usd is not None and prev_oi_usd is not None and prev_oi_usd != 0.0:
                            oi_delta_pct = ((oi_usd - prev_oi_usd) / prev_oi_usd) * 100.0

                        if prev_oi_usd is not None and prev_oi_usd == oi_usd:
                            continue
                            
                        if oi_usd is not None:
                            oi_state_usd[state_key] = oi_usd
                            
                            await store.store_open_interest_state(
                                venue,
                                sym,
                                {
                                    "timestamp": time.time(),
                                    "venue": venue,
                                    "symbol": sym,
                                    "open_interest_usd": oi_usd,
                                }
                            )

                        push_payload = {
                            "timestamp": time.time(),
                            "venue": venue,
                            "symbol": sym,
                            "market_type": "linear",
                            "open_interest": oi_base,
                            "open_interest_usd": oi_usd,
                            "oi_delta_usd": oi_delta_usd,
                            "oi_delta_pct": oi_delta_pct,
                            "mark_price": mark_px,
                            "ts_exchange_ms": int(time.time() * 1000),
                            "source": "rest_poll",
                        }
                        
                        await queue.put((f"{venue}:{sym}".encode(), push_payload))
            except Exception as e:
                log.warning("hyperliquid_rest_error", extra={"err": str(e)})
                
            await asyncio.sleep(poll_interval_s)



async def kafka_publisher_task(queue: asyncio.Queue, producer, topic: str):
    """Pulls payloads from the asyncio queue and pushes to Kafka."""
    log.info("kafka_publisher_started", extra={"topic": topic})
    while True:
        try:
            key, payload = await queue.get()
            await producer.send_and_wait(topic, encode_json(payload), key=key)
            queue.task_done()
        except Exception as e:
            log.error("kafka_publisher_error", extra={"err": str(e)})


async def main() -> None:
    topic = os.getenv("OI_TOPIC", topic_name("ref", "open_interest"))

    binance_syms = _binance_symbols()
    bybit_syms = _bybit_symbols()

    settings = KafkaSettings()
    store = RedisStateStore()
    oi_state_usd: dict[tuple[str, str], float] = {}

    log.info(
        "oi_feeder_start",
        extra={
            "topic": topic,
            "mode": "websocket",
            "binance_symbols": binance_syms,
            "bybit_symbols": bybit_syms,
        },
    )

    try:
        if await store.ping():
            pairs = [("binance", s) for s in binance_syms] + [("bybit", s) for s in bybit_syms] + [("hyperliquid", s) for s in _hyperliquid_symbols()]
            try:
                oi_state_usd = await _hydrate_oi_state_from_redis(store, pairs)
            except Exception as exc:
                log.warning("oi_state_redis_hydrate_failed", extra={"err": str(exc)})
            else:
                if oi_state_usd:
                    log.info("oi_state_redis_hydrated", extra={"count": len(oi_state_usd)})
        else:
            log.warning("oi_state_redis_unavailable_startup")

        # Group symbols by market type
        binance_usdm = [s for s in binance_syms if _binance_market_type(s) == "usdm"]
        binance_coinm = [s for s in binance_syms if _binance_market_type(s) == "coinm"]
        
        bybit_linear = [s for s in bybit_syms if _bybit_category(s) == "linear"]
        bybit_inverse = [s for s in bybit_syms if _bybit_category(s) == "inverse"]

        queue = asyncio.Queue(maxsize=10000)

        async with kafka_producer(settings=settings, logger=log) as producer:
            tasks = [asyncio.create_task(kafka_publisher_task(queue, producer, topic))]
            
            if binance_usdm:
                tasks.append(asyncio.create_task(binance_rest_polling_task(binance_usdm, "usdm", queue, store, oi_state_usd)))
            if binance_coinm:
                tasks.append(asyncio.create_task(binance_rest_polling_task(binance_coinm, "coinm", queue, store, oi_state_usd)))
                
            if bybit_linear:
                tasks.append(asyncio.create_task(bybit_ws_task(bybit_linear, "linear", queue, store, oi_state_usd)))
            if bybit_inverse:
                tasks.append(asyncio.create_task(bybit_ws_task(bybit_inverse, "inverse", queue, store, oi_state_usd)))
            
            hl_syms = _hyperliquid_symbols()
            if hl_syms:
                tasks.append(asyncio.create_task(hyperliquid_rest_polling_task(hl_syms, queue, store, oi_state_usd)))

            await asyncio.gather(*tasks)

    finally:
        with contextlib.suppress(Exception):
            await store.aclose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
