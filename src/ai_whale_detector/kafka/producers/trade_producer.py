#!/usr/bin/env python3
"""
kafka/producers/trade_producer.py — Publishes raw trade ticks to Kafka.

Subscribes to:
  - Binance: wss://fstream.binance.com/ws/<symbol>@aggTrade
  - Bybit:   wss://stream.bybit.com/v5/public/linear → publicTrade.<symbol>

Publishes to:
  - raw.trades.binance.<symbol_lower>
  - raw.trades.bybit.<symbol_lower>

Each message is a JSON dict with normalized fields:
  {
    "venue":        "binance" | "bybit",
    "symbol":       "BTCUSDT",
    "price":        float,
    "qty":          float,
    "is_taker_buy": bool,
    "trade_id":     str,
    "timestamp":    float   # Unix seconds
  }

The producer runs one asyncio task per (venue, symbol) pair using
websockets for maximum compatibility with your existing WS stack.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any

import websockets
from aiokafka import AIOKafkaProducer

from ai_whale_detector.kafka.config import KafkaSettings, topic_name
from core.logger_setup import get_logger

log = get_logger("trade.producer")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

_SYMBOLS: list[str] = list(dict.fromkeys(
    s.strip().upper()
    for s in os.getenv("TRADE_SYMBOLS", "BTCUSDT,SOLUSDT,LINKUSDT,SUIUSDT,PUMPUSDT").split(",")
    if s.strip()
))

_VENUES: list[str] = [
    v.strip().lower()
    for v in os.getenv("TRADE_VENUES", "binance,bybit").split(",")
    if v.strip()
]

_BINANCE_WS_BASE = os.getenv("BINANCE_WS_URL", "wss://fstream.binance.com")
_BYBIT_WS_BASE = os.getenv("BYBIT_WS_URL", "wss://stream.bybit.com/v5/public/linear")
_RECONNECT_DELAY_S = float(os.getenv("TRADE_PRODUCER_RECONNECT_S", "3"))
_PING_INTERVAL_S = float(os.getenv("TRADE_PRODUCER_PING_S", "20"))


# ---------------------------------------------------------------------------
# Topic builder
# ---------------------------------------------------------------------------

def _trade_topic(venue: str, symbol: str) -> str:
    clean_sym = symbol.lower().removesuffix(".p")
    return topic_name("raw", "trades", venue.lower(), clean_sym)


# ---------------------------------------------------------------------------
# Message normalizers
# ---------------------------------------------------------------------------

def _normalize_binance(raw: dict[str, Any]) -> dict[str, Any] | None:
    """
    Binance aggTrade fields:
      p = price, q = quantity, m = is_buyer_maker,
      T = trade time (ms), a = agg trade id
    """
    if raw.get("e") != "aggTrade":
        return None
    try:
        return {
            "venue": "binance",
            "symbol": str(raw.get("s", "")).upper(),
            "price": float(raw["p"]),
            "qty": float(raw["q"]),
            "is_taker_buy": not bool(raw["m"]),   # m=True → maker was buyer → taker sold
            "trade_id": str(raw.get("a", "")),
            "timestamp": float(raw["T"]) / 1000.0,
        }
    except (KeyError, TypeError, ValueError):
        return None


def _normalize_bybit(raw: dict[str, Any]) -> list[dict[str, Any]]:
    """
    Bybit publicTrade payload (v5):
      data = list of { T, s, S, v, p, i, ... }
      T = timestamp ms, s = symbol, S = side (Buy/Sell), v = size, p = price
    """
    results: list[dict[str, Any]] = []
    if raw.get("topic", "").startswith("publicTrade") and isinstance(raw.get("data"), list):
        for item in raw["data"]:
            try:
                results.append({
                    "venue": "bybit",
                    "symbol": str(item.get("s", "")).upper(),
                    "price": float(item["p"]),
                    "qty": float(item["v"]),
                    "is_taker_buy": str(item.get("S", "")).lower() == "buy",
                    "trade_id": str(item.get("i", "")),
                    "timestamp": float(item["T"]) / 1000.0,
                })
            except (KeyError, TypeError, ValueError):
                continue
    return results


# ---------------------------------------------------------------------------
# Per-stream tasks
# ---------------------------------------------------------------------------


async def _bybit_pinger(ws: websockets.WebSocketClientProtocol) -> None:
    while True:
        try:
            await asyncio.sleep(_PING_INTERVAL_S)
            await ws.send(json.dumps({"op": "ping"}))
        except asyncio.CancelledError:
            break
        except Exception:
            break

async def _run_binance_stream(
    symbol: str,
    producer: AIOKafkaProducer,
    out_topic: str,
) -> None:
    """Long-running task that streams Binance aggTrades to Kafka."""
    clean_sym = symbol.lower().removesuffix(".p")
    url = f"{_BINANCE_WS_BASE}/market/ws/{clean_sym}@aggTrade"
    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=20,
            ) as ws:
                log.info("binance_trade_ws_connected", extra={"symbol": symbol, "url": url})
                while True:
                    try:
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=120.0)
                    except asyncio.TimeoutError:
                        log.warning("binance_trade_ws_timeout", extra={"symbol": symbol, "err": "No data received for 120s"})
                        break
                    
                    try:
                        data = json.loads(raw_msg)
                    except json.JSONDecodeError:
                        continue
                    msg = _normalize_binance(data)
                    if msg is None:
                        continue
                    payload = json.dumps(msg).encode()
                    await producer.send(out_topic, payload, key=clean_sym.upper().encode())
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning(
                "binance_trade_ws_error",
                extra={"symbol": symbol, "err": str(exc)},
            )
        await asyncio.sleep(_RECONNECT_DELAY_S)


async def _run_bybit_stream(
    symbol: str,
    producer: AIOKafkaProducer,
    out_topic: str,
) -> None:
    """Long-running task that streams Bybit publicTrades to Kafka."""
    clean_sym = symbol.upper().removesuffix(".P")
    url = _BYBIT_WS_BASE
    subscribe_payload = json.dumps({
        "op": "subscribe",
        "args": [f"publicTrade.{clean_sym}"],
    }).encode()

    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=20,
            ) as ws:
                await ws.send(subscribe_payload.decode())
                log.info("bybit_trade_ws_connected", extra={"symbol": symbol})
                ping_task = asyncio.create_task(_bybit_pinger(ws))
                try:
                    while True:
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=120.0)
                        except asyncio.TimeoutError:
                            log.warning("bybit_trade_ws_timeout", extra={"symbol": symbol, "err": "No data received for 120s"})
                            break

                        try:
                            data = json.loads(raw_msg)
                        except json.JSONDecodeError:
                            continue

                        msgs = _normalize_bybit(data)
                        for msg in msgs:
                            payload = json.dumps(msg).encode()
                            await producer.send(out_topic, payload, key=symbol.encode())
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning(
                "bybit_trade_ws_error",
                extra={"symbol": symbol, "err": str(exc)},
            )
        await asyncio.sleep(_RECONNECT_DELAY_S)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    settings = KafkaSettings()

    producer = AIOKafkaProducer(**settings.producer_kwargs())
    await producer.start()
    log.info("trade_producer_started", extra={"symbols": _SYMBOLS, "venues": _VENUES})

    tasks: list[asyncio.Task] = []
    try:
        for symbol in _SYMBOLS:
            if "binance" in _VENUES:
                topic = _trade_topic("binance", symbol)
                tasks.append(asyncio.create_task(
                    _run_binance_stream(symbol, producer, topic),
                    name=f"binance-{symbol}",
                ))
            if "bybit" in _VENUES:
                topic = _trade_topic("bybit", symbol)
                tasks.append(asyncio.create_task(
                    _run_bybit_stream(symbol, producer, topic),
                    name=f"bybit-{symbol}",
                ))

        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await producer.stop()
        log.info("trade_producer_stopped")


if __name__ == "__main__":
    asyncio.run(main())
