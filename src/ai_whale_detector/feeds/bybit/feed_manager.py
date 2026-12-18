import asyncio
import json
import logging

logger = logging.getLogger(__name__)

class BybitFeedManager:
    def __init__(self):
        self.fast_path_queue = asyncio.Queue()
        self.funding_queue = asyncio.Queue()

    async def handle_ticker_stream(self, websocket_connection):
        """
        Listens to the single tickers.{symbol} websocket stream and
        logically splits the payload to prevent fast-path blocking.
        """
        async for raw_message in websocket_connection:
            try:
                payload = json.loads(raw_message)
                data = payload.get("data", {})
                
                # 1. Fast-Path Extraction (Orderbook metrics, price ticks)
                if any(k in data for k in ["bid1Price", "ask1Price", "lastPrice", "volume24h"]):
                    fast_path_data = {
                        "symbol": payload.get("topic", "").split(".")[-1],
                        "bid": data.get("bid1Price"),
                        "ask": data.get("ask1Price"),
                        "last_price": data.get("lastPrice"),
                        "ts": payload.get("ts")
                    }
                    await self.fast_path_queue.put(fast_path_data)

                # 2. Slow-Path / Funding Extraction
                if "fundingRate" in data:
                    funding_data = {
                        "venue": "bybit",
                        "symbol": payload.get("topic", "").split(".")[-1],
                        "funding_rate": float(data["fundingRate"]),
                        "next_funding_ts": int(data.get("nextFundingTime", 0)),
                        "ts": payload.get("ts")
                    }
                    # Non-blocking insertion into the slow-path consumer queue
                    await self.funding_queue.put(funding_data)

            except (json.JSONDecodeError, KeyError, ValueError) as e:
                logger.error(f"Error parsing Bybit ticker payload: {e}")
