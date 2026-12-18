#!/usr/bin/env python3
"""
OI delta z-score service.

Consumes:
  - ref.open_interest

Publishes:
  - signals.oi_zscore

Design:
  - Continuous feature publisher (not threshold-gated).
  - Per (venue, symbol) rolling mean/std over oi_delta_usd.
  - Optional parallel z-score for oi_delta_pct when present.
"""

from __future__ import annotations

import asyncio
import math
import os
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any

from aiokafka.errors import ConsumerStoppedError

from ai_whale_detector.kafka.config import KafkaSettings, default_symbol, default_venue, topic_name
from ai_whale_detector.kafka.helpers import decode_json, encode_json, kafka_consumer, kafka_producer
from core.logger_setup import get_logger

log = get_logger("oi.zscore")


def _float(x: Any) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _ts(payload: dict[str, Any], auto_convert_ms: bool = True) -> float:
    for key in ("timestamp", "event_ts", "ts"):
        v = _float(payload.get(key))
        if v:
            if auto_convert_ms and v > 2e9:
                return v / 1000.0
            return v
    return time.time()


@dataclass
class TimeWeightedEMAStats:
    window_s: float
    last_ts: float = 0.0
    ema_x: float = 0.0
    ema_var: float = 0.0
    count: int = 0

    def add(self, ts: float, value: float) -> None:
        if self.count == 0:
            self.ema_x = value
            self.ema_var = 0.0
            self.last_ts = ts
            self.count = 1
            return
            
        dt = max(0.0, ts - self.last_ts)
        alpha = 1.0 - math.exp(-dt / self.window_s) if self.window_s > 0 else 1.0
        
        diff = value - self.ema_x
        self.ema_x += alpha * diff
        self.ema_var = (1.0 - alpha) * (self.ema_var + alpha * diff * diff)
        
        self.last_ts = ts
        self.count += 1

    def stats(self, now_ts: float) -> tuple[int, float, float]:
        if self.count < 2:
            return self.count, 0.0, 0.0
        return self.count, self.ema_x, math.sqrt(max(0.0, self.ema_var))


async def main() -> None:
    settings = KafkaSettings()
    in_topic = os.getenv("OI_TOPIC", topic_name("ref", "open_interest"))
    out_topic = os.getenv("OI_Z_TOPIC", topic_name("signals", "oi_zscore"))
    group_id = os.getenv("OI_Z_GROUP", "oi-zscore")
    window_s = float(os.getenv("OI_Z_WINDOW_S", "3600"))
    min_samples = int(os.getenv("OI_Z_MIN_SAMPLES", "30"))
    emit_warmup = os.getenv("OI_Z_EMIT_WARMUP", "1").strip().lower() in {"1", "true", "yes", "on"}
    lag_warn_s = float(os.getenv("OI_Z_LAG_WARN_S", "5.0"))
    lag_skip_s = float(os.getenv("OI_Z_LAG_SKIP_S", "120"))
    _seeked = False

    states_usd: dict[str, TimeWeightedEMAStats] = defaultdict(lambda: TimeWeightedEMAStats(window_s=window_s))
    states_pct: dict[str, TimeWeightedEMAStats] = defaultdict(lambda: TimeWeightedEMAStats(window_s=window_s))

    log.info(
        "oi_zscore_start",
        extra={
            "in_topic": in_topic,
            "out_topic": out_topic,
            "group_id": group_id,
            "window_s": window_s,
            "min_samples": min_samples,
            "emit_warmup": emit_warmup,
        },
    )

    async with kafka_consumer(
        [in_topic],
        group_id=group_id,
        settings=settings,
        value_deserializer=None,
        logger=log,
    ) as consumer, kafka_producer(settings=settings, value_serializer=encode_json, logger=log) as producer:
        while True:
            try:
                msg = await consumer.getone()
                if not msg:
                    continue
                assert msg is not None

                payload: dict[str, Any] | None = None
                if isinstance(msg.value, dict):
                    payload = msg.value
                elif isinstance(msg.value, bytes | bytearray) and msg.value:
                    try:
                        payload = decode_json(msg.value)
                    except Exception as exc:  # noqa: BLE001
                        log.warning("oi_zscore_decode_failed", extra={"err": str(exc)})
                        continue
                else:
                    continue

                if not isinstance(payload, dict):
                    continue

                ts = _ts(payload)
                lag = time.time() - ts
                if lag > lag_skip_s and not _seeked:
                    log.warning("oi_zscore_lag_seek_to_end", extra={"lag_s": round(lag, 1)})
                    await consumer.seek_to_end()
                    _seeked = True
                    continue
                _seeked = True
                if lag > lag_warn_s:
                    log.warning("oi_zscore_lag_warn", extra={"lag_s": float(f"{lag:.3f}")})

                venue = str(payload.get("venue") or default_venue()).lower()
                symbol = str(payload.get("symbol") or default_symbol()).upper()
                key = f"{venue}:{symbol}"

                oi_delta_usd = _float(payload.get("oi_delta_usd"))
                if oi_delta_usd is None:
                    # Cold-start events from feeder can carry null delta.
                    if not emit_warmup:
                        continue
                    out = {
                        "timestamp": time.time(),
                        "event_ts": ts,
                        "venue": venue,
                        "symbol": symbol,
                        "window_s": window_s,
                        "min_samples": min_samples,
                        "samples_usd": states_usd[key].count,
                        "samples_pct": states_pct[key].count,
                        "open_interest_usd": payload.get("open_interest_usd"),
                        "oi_delta_usd": None,
                        "oi_delta_pct": payload.get("oi_delta_pct"),
                        "oi_delta_usd_mean": None,
                        "oi_delta_usd_std": None,
                        "oi_delta_usd_z": None,
                        "oi_delta_pct_mean": None,
                        "oi_delta_pct_std": None,
                        "oi_delta_pct_z": None,
                        "warmup_complete": False,
                        "source": "oi_zscore_service",
                        "raw": payload,
                    }
                    await producer.send_and_wait(out_topic, out, key=key.encode())
                    continue

                states_usd[key].add(ts, oi_delta_usd)
                n_usd, m_usd, s_usd = states_usd[key].stats(ts)
                z_usd = (oi_delta_usd - m_usd) / s_usd if (n_usd >= min_samples and s_usd > 1e-9) else None

                oi_delta_pct = _float(payload.get("oi_delta_pct"))
                z_pct: float | None = None
                n_pct = states_pct[key].count
                m_pct = 0.0
                s_pct = 0.0
                if oi_delta_pct is not None:
                    states_pct[key].add(ts, oi_delta_pct)
                    n_pct, m_pct, s_pct = states_pct[key].stats(ts)
                    if n_pct >= min_samples and s_pct > 1e-12:
                        z_pct = (oi_delta_pct - m_pct) / s_pct

                warmup_complete = (n_usd >= min_samples and s_usd > 1e-9)
                if not emit_warmup and not warmup_complete:
                    continue

                out = {
                    "timestamp": time.time(),
                    "event_ts": ts,
                    "venue": venue,
                    "symbol": symbol,
                    "window_s": window_s,
                    "min_samples": min_samples,
                    "samples_usd": n_usd,
                    "samples_pct": n_pct,
                    "open_interest_usd": payload.get("open_interest_usd"),
                    "oi_delta_usd": oi_delta_usd,
                    "oi_delta_pct": oi_delta_pct,
                    "oi_delta_usd_mean": m_usd,
                    "oi_delta_usd_std": s_usd,
                    "oi_delta_usd_z": z_usd,
                    "oi_delta_pct_mean": (m_pct if n_pct >= 2 else None),
                    "oi_delta_pct_std": (s_pct if n_pct >= 2 else None),
                    "oi_delta_pct_z": z_pct,
                    "warmup_complete": warmup_complete,
                    "source": "oi_zscore_service",
                    "raw": payload,
                }
                await producer.send_and_wait(out_topic, out, key=key.encode())

            except (ConsumerStoppedError, asyncio.CancelledError):
                break
            except Exception as exc:  # noqa: BLE001
                log.error("oi_zscore_loop_error", extra={"err": str(exc)})


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
