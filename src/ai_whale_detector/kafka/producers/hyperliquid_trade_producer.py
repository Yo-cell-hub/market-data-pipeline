#!/usr/bin/env python3
"""
kafka/producers/hyperliquid_trade_producer.py — Publishes raw trade ticks and liquidations to Kafka.

Subscribes to:
  - Hyperliquid: wss://api.hyperliquid.xyz/ws -> trades

Publishes to:
  - raw.trades.hyperliquid.<symbol_lower>
  - liquidations.raw (if liquidator vault detected)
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
from ai_whale_detector.kafka.producers.liquidations_producer import _json_bytes, _normalize_liquidation

log = get_logger("hyperliquid.trade_producer")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

_SYMBOLS: list[str] = [
    s.strip().upper()
    for s in os.getenv("TRADE_SYMBOLS", "BTCUSDT,SOLUSDT,LINKUSDT,SUIUSDT").split(",")
    if s.strip()
]

_HYPERLIQUID_WS_BASE = os.getenv("HYPERLIQUID_WS_URL", "wss://api.hyperliquid.xyz/ws")
_RECONNECT_DELAY_S = float(os.getenv("TRADE_PRODUCER_RECONNECT_S", "3"))
_PING_INTERVAL_S = float(os.getenv("TRADE_PRODUCER_PING_S", "20"))
_LIQUIDATOR_VAULT = os.getenv("HYPERLIQUID_LIQUIDATOR_ADDRESS", "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303").lower()


# ---------------------------------------------------------------------------
# Topic builder
# ---------------------------------------------------------------------------

def _trade_topic(venue: str, symbol: str) -> str:
    return topic_name("raw", "trades", venue.lower(), symbol.lower())

def _liquidation_topic() -> str:
    return os.getenv("KAFKA_LIQUIDATIONS_TOPIC", "liquidations.raw")


# ---------------------------------------------------------------------------
# Message normalizers
# ---------------------------------------------------------------------------

def _normalize_hl_symbol(symbol: str) -> str:
    """Map standard symbol to HL coin (e.g. BTCUSDT -> BTC)."""
    return symbol.replace("USDT", "")

def _standardize_hl_symbol(coin: str) -> str:
    """Map HL coin to standard symbol (e.g. BTC -> BTCUSDT)."""
    return f"{coin}USDT"


def _normalize_hyperliquid_trade(raw: dict[str, Any]) -> dict[str, Any] | None:
    """
    Hyperliquid trades payload:
    {
      "channel": "trades",
      "data": [
        {
          "coin": "BTC",
          "side": "B" or "A",
          "px": "60000.0",
          "sz": "1.5",
          "hash": "0x...",
          "time": 1720000000000,
          "tid": 1234567,
          "users": ["0xBuyer...", "0xSeller..."]
        }
      ]
    }
    """
    if raw.get("channel") != "trades":
        return None
    
    trades_data = raw.get("data")
    if not isinstance(trades_data, list):
        return None

    results = []
    for item in trades_data:
        try:
            coin = item["coin"]
            std_symbol = _standardize_hl_symbol(coin)
            side = item["side"]
            px = float(item["px"])
            sz = float(item["sz"])
            ts_ms = item["time"]
            tid = str(item["tid"])
            users = item.get("users", [])
            
            # side B means Taker Buy
            is_taker_buy = (side == "B")
            
            msg = {
                "venue": "hyperliquid",
                "symbol": std_symbol,
                "price": px,
                "qty": sz,
                "is_taker_buy": is_taker_buy,
                "trade_id": tid,
                "timestamp": ts_ms / 1000.0,
                "_hl_users": users, # preserve for liquidation check
                "_hl_ts_ms": ts_ms
            }
            results.append(msg)
        except (KeyError, TypeError, ValueError):
            continue
            
    return results

def _is_liquidation(msg: dict[str, Any]) -> bool:
    users = msg.get("_hl_users", [])
    if not isinstance(users, list) or len(users) != 2:
        return False
    return any(str(u).lower() == _LIQUIDATOR_VAULT for u in users)

def _build_liquidation_event(msg: dict[str, Any]) -> dict[str, Any]:
    users = msg.get("_hl_users", [])
    # For a taker buy (side="B"), the vault is either the buyer or seller.
    liquidated_side = "unknown"
    if len(users) == 2:
        buyer = str(users[0]).lower()
        seller = str(users[1]).lower()
        if buyer == _LIQUIDATOR_VAULT:
            liquidated_side = "short" # Vault is buying to cover someone's short
        elif seller == _LIQUIDATOR_VAULT:
            liquidated_side = "long" # Vault is selling to close someone's long
            
    liq_evt = {
        "symbol": msg["symbol"],
        "venue": "hyperliquid",
        "price": msg["price"],
        "qty": msg["qty"],
        "side": "buy" if liquidated_side == "short" else "sell",
        "liquidated_side": liquidated_side,
        "ts_exchange_ms": msg.get("_hl_ts_ms", int(msg["timestamp"] * 1000.0)),
        "trade_id": msg["trade_id"]
    }
    
    return _normalize_liquidation(liq_evt, venue="hyperliquid", symbol=msg["symbol"])


# ---------------------------------------------------------------------------
# Per-stream tasks
# ---------------------------------------------------------------------------

async def _hl_pinger(ws: websockets.WebSocketClientProtocol) -> None:
    while True:
        try:
            await asyncio.sleep(_PING_INTERVAL_S)
            await ws.send(json.dumps({"method": "ping"}))
        except asyncio.CancelledError:
            break
        except Exception:
            break

async def _run_hyperliquid_stream(
    symbols: list[str],
    producer: AIOKafkaProducer,
) -> None:
    """Long-running task that streams Hyperliquid trades to Kafka."""
    url = _HYPERLIQUID_WS_BASE
    
    subscribe_payloads = []
    for sym in symbols:
        coin = _normalize_hl_symbol(sym)
        subscribe_payloads.append({
            "method": "subscribe",
            "subscription": {
                "type": "trades",
                "coin": coin
            }
        })

    liq_topic = _liquidation_topic()

    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=None, # HL ping handled manually
            ) as ws:
                log.info("hyperliquid_trade_ws_connected", extra={"symbols": symbols})
                
                for payload in subscribe_payloads:
                    await ws.send(json.dumps(payload))
                
                ping_task = asyncio.create_task(_hl_pinger(ws))
                
                try:
                    while True:
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=120.0)
                        except asyncio.TimeoutError:
                            log.warning("hyperliquid_trade_ws_timeout", extra={"err": "No data received for 120s"})
                            break
                        
                        try:
                            data = json.loads(raw_msg)
                        except json.JSONDecodeError:
                            continue
                        
                        if data.get("channel") == "subscriptionResponse":
                            log.info("hyperliquid_subscribed", extra={"data": data})
                            continue
                        
                        if data.get("channel") == "pong":
                            continue
                            
                        msgs = _normalize_hyperliquid_trade(data)
                        if not msgs:
                            continue
                            
                        for msg in msgs:
                            sym = msg["symbol"]
                            
                            # 1. Check liquidation
                            if _is_liquidation(msg):
                                liq_evt = _build_liquidation_event(msg)
                                stable_key = f"hyperliquid:{sym}".encode()
                                await producer.send(liq_topic, _json_bytes(liq_evt), key=stable_key)
                                log.info("hyperliquid_liquidation_emitted", extra={"sym": sym, "trade_id": msg["trade_id"]})
                                
                            # 2. Clean up HL internal keys before emitting trade
                            msg.pop("_hl_users", None)
                            msg.pop("_hl_ts_ms", None)
                            
                            trade_topic = _trade_topic("hyperliquid", sym)
                            payload = json.dumps(msg).encode()
                            await producer.send(trade_topic, payload, key=sym.encode())
                            
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning(
                "hyperliquid_trade_ws_error",
                extra={"err": str(exc)},
            )
        await asyncio.sleep(_RECONNECT_DELAY_S)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    settings = KafkaSettings()

    producer = AIOKafkaProducer(**settings.producer_kwargs())
    await producer.start()
    log.info("hyperliquid_producer_started", extra={"symbols": _SYMBOLS})

    tasks: list[asyncio.Task] = []
    try:
        tasks.append(asyncio.create_task(
            _run_hyperliquid_stream(_SYMBOLS, producer),
            name="hyperliquid-trades"
        ))

        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await producer.stop()
        log.info("hyperliquid_producer_stopped")


if __name__ == "__main__":
    asyncio.run(main())
