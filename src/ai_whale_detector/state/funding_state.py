import asyncio
import json
import logging
import numpy as np
from redis.asyncio import Redis
from aiokafka import AIOKafkaProducer

from ai_whale_detector.quant.funding_stats import FundingEdgeEstimator

logger = logging.getLogger(__name__)

class FundingStateManager:
    def __init__(self, redis_client: Redis, kafka_producer: AIOKafkaProducer, z_threshold: float = 2.0, max_window: int = 1000):
        self.redis = redis_client
        self.producer = kafka_producer
        self.z_threshold = z_threshold
        self.max_window = max_window  # 1000 hours (~41 days) for smooth EWM decay

    async def process_funding_event(self, event: dict):
        """
        Appends new rate to Redis, manages the bounded history window,
        and runs live statistical exhaustion calculations using EMA smoothing.
        """
        venue = event["venue"]
        symbol = event["symbol"]
        current_rate = event["funding_rate"]
        ts = float(event.get("ts", 0))
        
        redis_key = f"state:funding:{venue}:{symbol}"
        hour_key = f"state:funding:hour:{venue}:{symbol}"
        ema_key = f"state:funding:ema:{venue}:{symbol}"
        state_key = f"state:funding:severity:{venue}:{symbol}"
        
        current_hour = int(ts) // (1000 * 3600)

        try:
            # 1. Compute 5-minute Time-Weighted EMA (tau = 300,000 ms)
            tau = 300_000.0
            ema_data = await self.redis.get(ema_key)
            if ema_data:
                ema_dict = json.loads(ema_data)
                prev_ema = ema_dict["ema"]
                prev_ts = ema_dict["ts"]
                delta_t = max(0, ts - prev_ts)
                alpha = 1.0 - np.exp(-delta_t / tau)
                ema_rate = alpha * current_rate + (1.0 - alpha) * prev_ema
            else:
                ema_rate = current_rate

            # Store the updated EMA
            await self.redis.set(ema_key, json.dumps({"ema": ema_rate, "ts": ts}))

            # 2. Time-bucketed atomic updates
            last_hour = await self.redis.get(hour_key)
            async with self.redis.pipeline(transaction=True) as pipe:
                if last_hour is not None and int(last_hour) == current_hour:
                    # Same hour: update the newest live rate (index 0)
                    pipe.lset(redis_key, 0, current_rate)
                else:
                    # New hour: push a new entry and trim the window
                    pipe.lpush(redis_key, current_rate)
                    pipe.ltrim(redis_key, 0, self.max_window - 1)
                    pipe.set(hour_key, current_hour)
                await pipe.execute()

            # 3. Fetch the historical window (Exclude index 0 to avoid polluting the baseline)
            raw_history = await self.redis.lrange(redis_key, 0, -1)
            history = [float(val) for val in raw_history]
            
            baseline = history[1:] if len(history) > 1 else []

            if len(baseline) < 24:
                # Insufficient statistical sample size (require at least 24 completed hours)
                return

            # 4. Calculate Z-Score using EWMA
            # Reverse the baseline so the oldest data is processed first
            baseline.reverse()
            
            est = FundingEdgeEstimator(mode="ewm")
            for r in baseline:
                est.update(r)
                
            mean, std_dev = est.mean_std()

            # Avoid division by zero on flat historical rates
            if std_dev == 0:
                z_score = 0.0
            else:
                # Get the standardized, clipped EWM z-score
                z_score = est.zscore(ema_rate)

            # Save real-time stats for the n8n API endpoints
            stats_key = f"state:funding:stats:{venue}:{symbol}"
            await self.redis.set(stats_key, json.dumps({
                "z_score": round(z_score, 2),
                "mean": mean,
                "ema_rate": ema_rate,
                "ts": ts
            }))

            # 5. Dynamic Escalating State Machine
            abs_z = abs(z_score)
            current_severity = int(abs_z)
            
            if abs_z < 1.0:
                # Market has normalized. Clear the severity state.
                await self.redis.delete(state_key)
            elif abs_z >= self.z_threshold:
                # Get the last alerted severity
                stored_severity_raw = await self.redis.get(state_key)
                stored_severity = int(stored_severity_raw) if stored_severity_raw else 0
                
                # Escalation check
                if current_severity > stored_severity:
                    # Update state with a 2-hour safety TTL
                    await self.redis.set(state_key, str(current_severity), ex=7200)
                    
                    alert_event = dict(event)
                    alert_event["funding_rate"] = ema_rate  # Pass the smoothed rate
                    # Run the HTTP call concurrently to avoid blocking
                    asyncio.create_task(self.trigger_anomaly_alert(alert_event, z_score, mean))

        except Exception as e:
            logger.error(f"Failed processing funding state for {venue}:{symbol}: {e}")

    async def trigger_anomaly_alert(self, event: dict, z_score: float, structural_mean: float):
        payload = {
            "venue": event["venue"],
            "symbol": event["symbol"],
            "current_funding_rate": event["funding_rate"],
            "historical_mean": structural_mean,
            "z_score": round(z_score, 2),
            "next_funding_ts": event["next_funding_ts"]
        }
        
        try:
            message_bytes = json.dumps(payload).encode('utf-8')
            # Publish non-blocking to the Kafka broker
            await self.producer.send_and_wait("funding.anomalies", message_bytes)
        except Exception as e:
            logger.error(f"Failed to publish funding anomaly to Kafka: {e}")
