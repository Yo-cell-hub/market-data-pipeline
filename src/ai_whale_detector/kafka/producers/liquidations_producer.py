#!/usr/bin/env python3
"""
WebSocket → Kafka producer for Binance/Bybit liquidation streams.

HARD TIMING CONTRACT:
- `timestamp` is ALWAYS processing-time (seconds float) when THIS producer emits.
- `ts_exchange_ms` is exchange/event-time metadata for diagnostics only.
- `event_ts` (seconds) is optional diagnostic time derived from ts_exchange_ms.
- Ordering is via Kafka partition order using a STABLE key: "{venue}:{symbol}".
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

from ai_whale_detector.feeds.binance.liquidation_feed import liquidation_feed as binance_liquidation_feed
from ai_whale_detector.feeds.bybit.liquidation_feed import liquidation_feed as bybit_liquidation_feed
from ai_whale_detector.feeds.exchange import symbols as exchange_symbols
from ai_whale_detector.monitoring.metrics_bridge import bootstrap_prometheus_if_enabled
from core.logger_setup import get_logger

from ..config import KafkaSettings, default_symbol, default_venue, topic_name
from ..helpers import install_signal_handlers, kafka_producer

JsonDict = dict[str, Any]
log = get_logger("whale.liquidations_producer")


def _json_bytes(payload: JsonDict) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _ensure_ts_exchange_ms(evt: JsonDict) -> None:
    """
    Ensure ts_exchange_ms exists for observability/diagnostics.
    Never use this for ordering.

    Future-proof:
    - Accept either ms (≈1e12+) or seconds (≈1e9+) and normalize to ms.
    - Do NOT fabricate exchange time with wall clock.
    """
    ts_any = evt.get("ts_exchange_ms") or evt.get("ts") or evt.get("timestamp_ms")
    if isinstance(ts_any, int | float):
        v = float(ts_any)
        if v > 0:
            # Heuristic: values < 1e12 are treated as unix seconds -> convert to ms
            evt["ts_exchange_ms"] = int(v * 1000.0) if v < 1e12 else int(v)
            return

    # fall back to receive time if present
    ts_recv_ns = evt.get("ts_recv_ns")
    if isinstance(ts_recv_ns, int | float) and ts_recv_ns > 0:
        evt["ts_exchange_ms"] = int(float(ts_recv_ns) / 1_000_000.0)
        return

    evt.pop("ts_exchange_ms", None)


def _apply_receive_stamps(evt: JsonDict) -> None:
    """Receive stamps for liveness + debugging (not for ordering)."""
    evt["recv_monotonic_ns"] = time.monotonic_ns()
    evt["ts_recv_ns"] = time.time_ns()


def _ensure_common_meta(evt: JsonDict) -> None:
    """
    Enforce the timestamp contract:
    - overwrite `timestamp` with processing-time seconds
    - ensure ts_exchange_ms exists
    - add event_ts for diagnostics
    - add ts_iso (human readable) derived from ts_exchange_ms
    """
    # processing-time (seconds)
    evt["timestamp"] = time.time()

    # exchange/event-time (ms) for diagnostics
    _ensure_ts_exchange_ms(evt)
    ts_ms = evt.get("ts_exchange_ms")

    if "event_ts" not in evt and isinstance(ts_ms, int | float) and ts_ms > 0:
        evt["event_ts"] = float(ts_ms) / 1000.0

    # keep a readable iso time for humans (optional)
    if "ts_iso" not in evt:
        if not isinstance(ts_ms, int | float):
            ts_ms = int(time.time() * 1000)
        sec = float(ts_ms) / 1000.0
        ms = int(float(ts_ms) % 1000)
        evt["ts_iso"] = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec)) + f".{ms:03d}Z"


def _normalize_liquidation(evt: JsonDict, *, venue: str, symbol: str) -> JsonDict:
    """
    Normalize to a minimal, stable schema while preserving any extra feed fields.
    """
    # Symbol
    if isinstance(evt.get("symbol"), str):
        evt["symbol"] = str(evt["symbol"]).upper()
    else:
        evt["symbol"] = symbol.upper()

    # Venue (standardize)
    if "venue" not in evt:
        evt["venue"] = venue
    else:
        evt["venue"] = str(evt["venue"]).lower()

    side = evt.get("side")
    if isinstance(side, str):
        evt["side"] = side.lower()

    liquidated_side = evt.get("liquidated_side")
    if isinstance(liquidated_side, str):
        evt["liquidated_side"] = liquidated_side.lower()

    _apply_receive_stamps(evt)
    _ensure_common_meta(evt)
    return evt


async def _binance_stream(venue: str, symbol: str, stop_event: asyncio.Event) -> AsyncIterator[JsonDict]:
    async for liq in binance_liquidation_feed(venue, symbol, stop_event=stop_event):
        if stop_event.is_set():
            break
        if isinstance(liq, dict):
            yield liq


async def _bybit_stream(venue: str, symbol: str, stop_event: asyncio.Event) -> AsyncIterator[JsonDict]:
    async for liq in bybit_liquidation_feed(venue, symbol, stop_event=stop_event):
        if stop_event.is_set():
            break
        if isinstance(liq, dict):
            yield liq


STREAM_FACTORIES: dict[str, Callable[[str, str, asyncio.Event], AsyncIterator[JsonDict]]] = {
    "binance": _binance_stream,
    "bybit": _bybit_stream,
}


def _symbols_env(venue: str) -> list[str]:
    raw = os.getenv("KAFKA_SYMBOLS", "") or ""
    env_symbols = [s.strip().upper() for s in raw.split(",") if s.strip()]
    if env_symbols:
        return env_symbols
    try:
        # Canonicalize to avoid duplicate per-symbol subscription tasks
        return sorted({s.upper().removesuffix(".P") for s in exchange_symbols(venue)})
    except KeyError:
        return [default_symbol().upper()]


async def _run_global_binance(
    stream_factory: Callable[[str, str, asyncio.Event], AsyncIterator[JsonDict]],
    venue: str,
    allowed_symbols: list[str],
    producer,
    topic_override: str | None,
    stop_event: asyncio.Event,
) -> None:
    global_symbol = "!forceOrder@arr"
    allowed_set = {s.upper().removesuffix(".P") for s in allowed_symbols} | {s.upper() for s in allowed_symbols}
    async for evt in stream_factory(venue, global_symbol, stop_event):
        if stop_event.is_set():
            break
        if not isinstance(evt, dict):
            continue
        evt_sym = str(evt.get("symbol", "")).upper()
        if evt_sym not in allowed_set:
            continue
        evt = _normalize_liquidation(evt, venue=venue, symbol=evt_sym)
        stable_key = f"{venue}:{evt_sym}".encode()
        topic = topic_override or topic_name(venue, evt_sym.lower(), "liquidations")
        await producer.send(topic, _json_bytes(evt), key=stable_key)


async def _run_for_symbol(
    stream_factory: Callable[[str, str, asyncio.Event], AsyncIterator[JsonDict]],
    venue: str,
    symbol: str,
    producer,
    topic: str,
    stop_event: asyncio.Event,
) -> None:
    stable_key = f"{venue}:{symbol}".encode()
    async for evt in stream_factory(venue, symbol, stop_event):
        if stop_event.is_set():
            break
        if not isinstance(evt, dict):
            continue
        evt = _normalize_liquidation(evt, venue=venue, symbol=symbol)
        await producer.send(topic, _json_bytes(evt), key=stable_key)


async def main() -> None:
    bootstrap_prometheus_if_enabled()

    venue = default_venue()
    symbols = _symbols_env(venue)
    topic_override = os.getenv("KAFKA_LIQUIDATIONS_TOPIC", "liquidations.raw")
    settings = KafkaSettings()

    stop_event = asyncio.Event()
    install_signal_handlers(stop_event)

    stream_factory = STREAM_FACTORIES.get(venue)
    if stream_factory is None:
        raise RuntimeError(f"Unsupported venue '{venue}' for liquidations producer")

    async with kafka_producer(settings=settings, logger=log) as producer:
        tasks = []
        if venue == "binance":
            tasks.append(
                asyncio.create_task(_run_global_binance(stream_factory, venue, symbols, producer, topic_override, stop_event))
            )
        else:
            for symbol in symbols:
                topic = topic_override or topic_name(venue, symbol.lower(), "liquidations")
                tasks.append(
                    asyncio.create_task(_run_for_symbol(stream_factory, venue, symbol, producer, topic, stop_event))
                )
        await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
