#!/usr/bin/env python3
"""
kafka/producers/spot_trade_producer.py — Publishes raw spot trade ticks to Kafka.

Subscribes to:
  - Binance Spot: wss://stream.binance.com:9443/ws/<symbol>@aggTrade
  - Bybit Spot:   wss://stream.bybit.com/v5/public/spot → publicTrade.<symbol>

Publishes to:
  - raw.spot_trades.binance.<symbol_lower>
  - raw.spot_trades.bybit.<symbol_lower>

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
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import websockets
from aiokafka import AIOKafkaProducer

from ai_whale_detector.kafka.config import KafkaSettings, topic_name
from core.logger_setup import get_logger

log = get_logger("spot_trade.producer")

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

_BINANCE_WS_BASE = os.getenv("BINANCE_SPOT_WS_URL", "wss://stream.binance.com:9443")
_BYBIT_WS_BASE = os.getenv("BYBIT_SPOT_WS_URL", "wss://stream.bybit.com/v5/public/spot")
_RECONNECT_DELAY_S = float(os.getenv("TRADE_PRODUCER_RECONNECT_S", "3"))
_PING_INTERVAL_S = float(os.getenv("TRADE_PRODUCER_PING_S", "20"))


# ---------------------------------------------------------------------------
# Topic builder
# ---------------------------------------------------------------------------

def _spot_trade_topic(venue: str, symbol: str) -> str:
    clean_sym = symbol.lower().removesuffix(".p")
    return topic_name("raw", "spot_trades", venue.lower(), clean_sym)


# ---------------------------------------------------------------------------
# Message normalizers
# ---------------------------------------------------------------------------

def _normalize_binance(raw: dict[str, Any]) -> dict[str, Any] | None:
    """
    Binance Spot aggTrade fields are identical to futures:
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
    Bybit publicTrade payload (v5) for spot:
      data = list of { T, s, S, v, p, i, ... }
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
    clean_sym = symbol.lower().removesuffix(".p")
    url = f"{_BINANCE_WS_BASE}/ws/{clean_sym}@aggTrade"
    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=20,
            ) as ws:
                log.info("binance_spot_ws_connected", extra={"symbol": symbol, "url": url})
                while True:
                    try:
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=120.0)
                    except asyncio.TimeoutError:
                        log.warning("binance_spot_ws_timeout", extra={"symbol": symbol, "err": "No data received for 120s"})
                        break
                        
                    try:
                        data = json.loads(raw_msg)
                    except json.JSONDecodeError:
                        continue
                    msg = _normalize_binance(data)
                    if msg is None:
                        continue

                    payload = json.dumps(msg).encode("utf-8")
                    key = clean_sym.upper().encode("utf-8")
                    await producer.send_and_wait(out_topic, value=payload, key=key)

        except asyncio.CancelledError:
            log.info("binance_spot_ws_cancelled", extra={"symbol": symbol})
            break
        except Exception as e:
            log.warning("binance_spot_ws_error", exc_info=e, extra={"symbol": symbol})
            await asyncio.sleep(_RECONNECT_DELAY_S)


async def _run_bybit_stream(
    symbol: str,
    producer: AIOKafkaProducer,
    out_topic: str,
) -> None:
    clean_sym = symbol.upper().removesuffix(".P")
    url = _BYBIT_WS_BASE
    req = {
        "op": "subscribe",
        "args": [f"publicTrade.{clean_sym}"]
    }
    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=20,
            ) as ws:
                log.info("bybit_spot_ws_connected", extra={"symbol": symbol, "url": url})
                await ws.send(json.dumps(req))
                ping_task = asyncio.create_task(_bybit_pinger(ws))

                try:
                    while True:
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=120.0)
                        except asyncio.TimeoutError:
                            log.warning("bybit_spot_ws_timeout", extra={"symbol": symbol, "err": "No data received for 120s"})
                            break
                            
                        try:
                            data = json.loads(raw_msg)
                        except json.JSONDecodeError:
                            continue
                        msgs = _normalize_bybit(data)
                        for msg in msgs:
                            payload = json.dumps(msg).encode("utf-8")
                            key = symbol.encode("utf-8")
                            await producer.send_and_wait(out_topic, value=payload, key=key)
                finally:
                    ping_task.cancel()

        except asyncio.CancelledError:
            log.info("bybit_spot_ws_cancelled", extra={"symbol": symbol})
            break
        except Exception as e:
            log.warning("bybit_spot_ws_error", exc_info=e, extra={"symbol": symbol})
            await asyncio.sleep(_RECONNECT_DELAY_S)


# ---------------------------------------------------------------------------
# Main entrypoint
# ---------------------------------------------------------------------------

async def main() -> None:
    log.info("spot_trade_producer_starting", extra={"venues": _VENUES, "symbols": _SYMBOLS})

    # Initialize producer
    kafka_settings = KafkaSettings(client_id="spot-trade-producer")
    producer = AIOKafkaProducer(**kafka_settings.producer_kwargs())
    await producer.start()

    tasks: list[asyncio.Task[Any]] = []

    try:
        for venue in _VENUES:
            for symbol in _SYMBOLS:
                out_topic = _spot_trade_topic(venue, symbol)
                if venue == "binance":
                    t = asyncio.create_task(_run_binance_stream(symbol, producer, out_topic))
                    tasks.append(t)
                elif venue == "bybit":
                    t = asyncio.create_task(_run_bybit_stream(symbol, producer, out_topic))
                    tasks.append(t)

        await asyncio.gather(*tasks)

    except asyncio.CancelledError:
        log.info("spot_trade_producer_shutting_down")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await producer.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
