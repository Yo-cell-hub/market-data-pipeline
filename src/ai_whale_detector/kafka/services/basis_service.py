#!/usr/bin/env python3
import asyncio
import heapq
import json
import os
from collections import defaultdict
from dataclasses import dataclass, field

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from ai_whale_detector.kafka.config import KafkaSettings
from ai_whale_detector.quant.basis_engine import BasisEngine
from core.logger_setup import get_logger

log = get_logger("basis_service")

@dataclass(order=True)
class BufferedTrade:
    ts: float
    is_spot: bool = field(compare=False)
    data: dict = field(compare=False)

async def main():
    settings = KafkaSettings()
    
    # Sample volume thresholds per bucket (tune per symbol liquidity)
    VOLUME_THRESHOLDS = {
        # Tier 1: Mega-Cap Majors ($1M+ per bucket)
        "BTCUSDT": 1_000_000,
        "ETHUSDT": 1_000_000,
        "BTC-PERP": 1_000_000,
        "ETH-PERP": 1_000_000,
        
        # Tier 2: Mid-Caps & High-Velocity L1s ($250k per bucket)
        "SOLUSDT": 250_000,
        "SUIUSDT": 250_000,
        "LINKUSDT": 250_000,
        "SOL-PERP": 250_000,
        
        # Tier 3: Default Fallback for New or Illiquid Alts
        "PUMPUSDT": 50_000,
        "PUMPUSDT.P": 50_000,
        "DEFAULT": 100_000
    }
    
    venues = ["binance", "bybit"]
    ref_symbols_raw = os.getenv("TRADE_SYMBOLS") or os.getenv("REF_SYMBOLS")
    if ref_symbols_raw:
        symbols = [s.strip().upper() for s in ref_symbols_raw.split(",") if s.strip()]
    else:
        symbols = ["BTCUSDT", "SOLUSDT", "LINKUSDT", "SUIUSDT", "PUMPUSDT"]

    clean_symbols = list(dict.fromkeys(s.removesuffix(".P").lower() for s in symbols))
    perp_topics = [f"raw.trades.{v}.{s}" for v in venues for s in clean_symbols]
    spot_topics = [f"raw.spot_trades.{v}.{s}" for v in venues for s in clean_symbols]

    consumer_kwargs = settings.consumer_kwargs()
    consumer_kwargs["group_id"] = "basis-engine-group"
    consumer = AIOKafkaConsumer(
        *perp_topics, *spot_topics,
        **consumer_kwargs
    )
    
    producer = AIOKafkaProducer(**settings.producer_kwargs())
    
    await consumer.start()
    await producer.start()
    log.info("Basis service started with Market-Time Watermark Buffer")

    engines: dict[str, BasisEngine] = {}
    
    # Priority queues for Time-Sync Buffering
    buffers: dict[str, list[BufferedTrade]] = defaultdict(list)
    watermarks: dict[str, dict] = {}
    MARKET_TIMEOUT_S = 15.0

    try:
        async for msg in consumer:
            topic = msg.topic
            is_spot = "spot_trades" in topic
            
            try:
                data = json.loads(msg.value)
                venue = data["venue"]
                symbol = data["symbol"]
                ts = data["timestamp"]
                for required_key in ("price", "qty", "is_taker_buy"):
                    if required_key not in data:
                        raise KeyError(required_key)
                
                key = f"{venue}:{symbol}"
                
                # Initialize state for new key
                if key not in engines:
                    threshold = VOLUME_THRESHOLDS.get(symbol, VOLUME_THRESHOLDS["DEFAULT"])
                    engines[key] = BasisEngine(bucket_vol_usd=threshold, history_maxlen=3000)
                    
                if key not in watermarks:
                    watermarks[key] = {
                        "spot": ts if is_spot else 0.0,
                        "perp": ts if not is_spot else 0.0,
                    }
                
                # Buffer the trade
                heapq.heappush(buffers[key], BufferedTrade(ts=ts, is_spot=is_spot, data=data))
                
                # Update watermarks (using strict Market Time)
                if is_spot:
                    watermarks[key]["spot"] = ts
                else:
                    watermarks[key]["perp"] = ts
                
                spot_ts = watermarks[key]["spot"]
                perp_ts = watermarks[key]["perp"]
                
                # Calculate safe timestamp to process up to
                if spot_ts > 0 and perp_ts > 0:
                    # Both feeds active: perfectly interleave up to the lagging feed
                    if abs(perp_ts - spot_ts) > MARKET_TIMEOUT_S:
                        # One feed died (>15s Market Time divergence), flush to prevent freezing
                        safe_ts = float('inf')
                    else:
                        safe_ts = min(spot_ts, perp_ts)
                else:
                    # Only one feed has arrived so far — process immediately using
                    # the active feed's timestamp. Do NOT block on the missing feed.
                    safe_ts = max(spot_ts, perp_ts)
                
                engine = engines[key]
                emitted_signals_total = []
                
                # Process buffered trades strictly chronologically
                while buffers[key] and buffers[key][0].ts <= safe_ts:
                    trade = heapq.heappop(buffers[key])
                    emitted = engine.ingest_trade(
                        trade.is_spot, 
                        trade.data["price"], 
                        trade.data["qty"], 
                        trade.data["is_taker_buy"], 
                        trade.data["timestamp"]
                    )
                    if emitted:
                        emitted_signals_total.extend(emitted)
                
                if emitted_signals_total:
                    for sig in emitted_signals_total:
                        elapsed = sig.get("elapsed_sec", 0.0)
                        log.info(f"Basis engine emitted {key} bucket. Time since last bucket: {elapsed:.3f} seconds.")
                        
                        sig["venue"] = venue
                        sig["symbol"] = symbol
                        
                        out_topic = "signals.basis_enriched"
                        out_payload = json.dumps(sig).encode("utf-8")
                        await producer.send_and_wait(out_topic, out_payload, key=key.encode("utf-8"))

            except Exception as e:
                log.error("Error processing message", exc_info=e)

    finally:
        await consumer.stop()
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(main())
