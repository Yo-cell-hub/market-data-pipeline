import asyncio
import logging
import os
import signal
import sys

import json
from aiohttp import web
from redis.asyncio import Redis
from aiokafka import AIOKafkaProducer

from ai_whale_detector.feeds.binance.funding_feed import funding_feed as binance_funding_feed
from ai_whale_detector.feeds.bybit.funding_feed import funding_feed as bybit_funding_feed
from ai_whale_detector.feeds.hyperliquid.funding_feed import funding_feed as hyperliquid_funding_feed
from ai_whale_detector.state.funding_state import FundingStateManager

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("funding_feeder_ws")

async def handle_snapshot(request):
    redis_client = request.app['redis_client']
    keys = await redis_client.keys("state:funding:stats:*:*")
    
    results = {"binance": {}, "bybit": {}, "hyperliquid": {}}
    if keys:
        values = await redis_client.mget(keys)
        for k, v in zip(keys, values):
            if v:
                parts = k.split(":")
                venue = parts[3]
                symbol = parts[4]
                if venue not in results:
                    results[venue] = {}
                results[venue][symbol] = json.loads(v)
    
    return web.json_response(results)

async def run_feed(venue: str, symbol: str, feed_generator, state_manager: FundingStateManager, stop_event: asyncio.Event):
    logger.info(f"Starting {venue} funding feed for {symbol}")
    try:
        async for event in feed_generator(venue, symbol, stop_event):
            if stop_event.is_set():
                break
            await state_manager.process_funding_event(event)
    except Exception as e:
        logger.error(f"Feed error in {venue}:{symbol}: {e}")
    finally:
        logger.info(f"Stopped {venue} funding feed for {symbol}")

async def main():
    logger.info("Initializing WebSocket Funding Feeder...")
    
    redis_url = os.getenv("REDIS_URL", "redis://redis:6379/0")
    redis_client = Redis.from_url(redis_url, decode_responses=True)
    
    app = web.Application()
    app['redis_client'] = redis_client
    app.add_routes([web.get('/snapshot', handle_snapshot)])
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '0.0.0.0', 8080)
    await site.start()
    logger.info("Snapshot API started on port 8080")
    
    kafka_url = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092")
    producer = AIOKafkaProducer(bootstrap_servers=kafka_url)
    await producer.start()
    
    state_manager = FundingStateManager(redis_client=redis_client, kafka_producer=producer)

    stop_event = asyncio.Event()

    def handle_shutdown(sig, frame):
        logger.info(f"Received signal {sig}. Shutting down feeds...")
        stop_event.set()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    ref_symbols_raw = os.getenv("REF_SYMBOLS") or os.getenv("TRADE_SYMBOLS")
    if ref_symbols_raw:
        symbols = list(dict.fromkeys(s.strip().upper() for s in ref_symbols_raw.split(",") if s.strip()))
    else:
        symbols = ["BTCUSDT", "SOLUSDT", "LINKUSDT", "SUIUSDT", "PUMPUSDT"]
    tasks = []

    for sym in symbols:
        tasks.append(asyncio.create_task(run_feed("binance", sym, binance_funding_feed, state_manager, stop_event)))
        tasks.append(asyncio.create_task(run_feed("bybit", sym, bybit_funding_feed, state_manager, stop_event)))
        tasks.append(asyncio.create_task(run_feed("hyperliquid", sym, hyperliquid_funding_feed, state_manager, stop_event)))

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        logger.info("Main loop cancelled.")
    finally:
        await redis_client.aclose()
        await producer.stop()
        logger.info("Shutdown complete.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
