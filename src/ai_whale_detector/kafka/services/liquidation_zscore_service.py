#!/usr/bin/env python3
import asyncio
import math
import os
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

from aiokafka.errors import ConsumerStoppedError

from ai_whale_detector.kafka.config import KafkaSettings, default_symbol, default_venue, topic_name
from ai_whale_detector.kafka.helpers import decode_json, encode_json, kafka_consumer, kafka_producer
from core.logger_setup import get_logger

log = get_logger("liq.zscore.production")


def _float(x: Any) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _ts(payload: dict[str, Any], auto_convert_ms: bool = False) -> float:
    """Extracts timestamp from payload with optional ms->s normalization."""
    for key in ("timestamp", "event_ts", "ts"):
        v = _float(payload.get(key))
        if v:
            if auto_convert_ms and v > 2e9:
                return v / 1000.0
            return v
    return time.time()


class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path != "/healthz":
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"ok\n")

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A003
        return


def _start_health_server(port: int) -> None:
    server = HTTPServer(("0.0.0.0", port), _HealthHandler)
    thread = threading.Thread(target=server.serve_forever, name="liq-zscore-health", daemon=True)
    thread.start()


class RollingVolumeStats:
    def __init__(self, long_window=43200.0, short_window=60.0, sample_interval=10.0):
        self.long_window = long_window
        self.short_window = short_window
        self.sample_interval = sample_interval
        self.events = deque()
        self.samples = deque() # stores (ts, vol_60s)
        self.sum_x = 0.0
        self.sum_x2 = 0.0

    def add(self, ts: float, amount: float):
        self.events.append((ts, amount))

        cutoff_events = ts - self.long_window - self.short_window
        while self.events and self.events[0][0] < cutoff_events:
            self.events.popleft()

        if not self.samples:
            last_sample_ts = ts - (ts % self.sample_interval)
            self._add_sample(last_sample_ts, self._calc_60s_vol(last_sample_ts))

        last_sample_ts = self.samples[-1][0]
        while ts >= last_sample_ts + self.sample_interval:
            next_sample_ts = last_sample_ts + self.sample_interval
            vol = self._calc_60s_vol(next_sample_ts)
            self._add_sample(next_sample_ts, vol)
            last_sample_ts = next_sample_ts

        while self.samples and self.samples[0][0] < ts - self.long_window:
            old_ts, old_vol = self.samples.popleft()
            self.sum_x -= old_vol
            self.sum_x2 -= old_vol * old_vol

        current_vol = self._calc_60s_vol(ts)
        n = len(self.samples)
        if n < 2:
            return current_vol, 0.0, 0.0, 0.0

        mean = self.sum_x / n
        var = max((self.sum_x2 / n) - (mean * mean), 0.0)
        std = math.sqrt(var)

        safe_std = max(std, 1.0)
        z_score = (current_vol - mean) / safe_std
        return current_vol, z_score, mean, std

    def _calc_60s_vol(self, at_ts: float) -> float:
        total = 0.0
        for i in range(len(self.events)-1, -1, -1):
            ev_ts, amount = self.events[i]
            if ev_ts > at_ts:
                continue
            if ev_ts <= at_ts - self.short_window:
                break
            total += amount
        return total

    def _add_sample(self, ts: float, vol: float):
        self.samples.append((ts, vol))
        self.sum_x += vol
        self.sum_x2 += vol * vol


async def main() -> None:
    settings = KafkaSettings()
    in_topic = os.getenv("KAFKA_LIQUIDATIONS_TOPIC", "liquidations.raw")
    out_topic = os.getenv("LIQ_Z_TOPIC", topic_name("signals", "liquidation_z"))

    group_id = os.getenv("LIQ_Z_GROUP", "liquidation-zscore")
    window_s = float(os.getenv("LIQ_Z_WINDOW_S", "7200"))
    min_samples = int(os.getenv("LIQ_Z_MIN_SAMPLES", "50"))
    threshold = float(os.getenv("LIQ_Z_THRESHOLD", "3.5"))
    cooldown_s = float(os.getenv("LIQ_Z_COOLDOWN_S", "5"))
    use_log = os.getenv("LIQ_Z_LOG_SPACE", "0") == "1"
    min_std = float(os.getenv("LIQ_Z_MIN_STD", "1.0" if use_log else "50000.0"))
    lag_warn_s = float(os.getenv("LIQ_Z_LAG_WARN_S", "5.0"))
    lag_skip_s = float(os.getenv("LIQ_Z_LAG_SKIP_S", "120"))
    _seeked = False
    auto_ms = os.getenv("LIQ_Z_MS_TS", "0") == "1"
    strict_check = os.getenv("LIQ_Z_STRICT_CHECK", "0") == "1"
    health_port = int(os.getenv("LIQ_Z_HEALTH_PORT", "9109"))

    states: dict[str, RollingVolumeStats] = defaultdict(lambda: RollingVolumeStats(long_window=window_s, short_window=60.0))
    last_emit: dict[str, float] = {}

    _start_health_server(health_port)

    async with kafka_consumer(
        [in_topic],
        group_id=group_id,
        settings=settings,
        value_deserializer=None,
        logger=log,
    ) as consumer, kafka_producer(settings=settings, value_serializer=encode_json, logger=log) as producer:
        log.info("zscore_service_start", extra={"group_id": group_id, "log_mode": use_log, "window_s": window_s})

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
                        log.warning("zscore_decode_failed", extra={"err": str(exc)})
                        continue
                else:
                    continue

                if not payload or not isinstance(payload, dict):
                    continue
                ts = _ts(payload, auto_convert_ms=auto_ms)

                if not _seeked:
                    # Precision hydration: Seek all assigned partitions to exactly 'now - window_s'
                    target_ts_ms = int((time.time() - window_s) * 1000)
                    partitions = consumer.assignment()
                    timestamps = {tp: target_ts_ms for tp in partitions}
                    
                    offsets = await consumer.offsets_for_times(timestamps)
                    for tp, oat in offsets.items():
                        if oat is not None:
                            consumer.seek(tp, oat.offset)
                        else:
                            await consumer.seek_to_end(tp)
                            
                    _seeked = True
                    log.info("zscore_precision_hydration", extra={"target_ts_ms": target_ts_ms})
                    continue

                lag = time.time() - ts
                is_historical = lag > lag_skip_s
                if lag > lag_warn_s and not is_historical:
                    log.warning("zscore_lag_warn", extra={"lag_s": float(f"{lag:.3f}")})

                notional = _float(payload.get("notional_usd") or payload.get("amount_usdt") or payload.get("liq_usd"))

                if strict_check:
                    amount_quote = _float(payload.get("amount_usdt"))
                    if amount_quote is not None and amount_quote <= 0:
                        log.warning(
                            "zscore_amount_usdt_invalid",
                            extra={"symbol": payload.get("symbol"), "amount_usdt": amount_quote},
                        )

                if notional is None or notional <= 0:
                    continue

                # Pyre-safe assertion
                assert notional is not None

                venue = str(payload.get("venue") or default_venue()).lower()
                symbol = str(payload.get("symbol") or default_symbol()).upper()
                key = f"{venue}:{symbol}"

                state = states[key]
                current_vol, z, m_raw, s_raw = state.add(ts, notional)
                n = len(state.samples)

                if n >= min_samples:
                    if not is_historical and z >= threshold and (ts - last_emit.get(key, 0) >= cooldown_s):
                        out = {
                            "timestamp": time.time(),
                            "event_ts": ts,
                            "venue": venue,
                            "symbol": symbol,
                            "notional_usd": notional,
                            "amount_usdt": payload.get("amount_usdt"),
                            "mean_usd": m_raw,
                            "std_usd": s_raw,
                            "z_score": z,
                            "window_s": window_s,
                            "samples": n,
                            "threshold": threshold,
                            "cooldown_s": cooldown_s,
                            "side": payload.get("side"),
                            "liquidated_side": payload.get("liquidated_side"),
                            "price": payload.get("price"),
                            "ts_exchange_ms": payload.get("ts_exchange_ms"),
                            "is_log_space": use_log,
                            "raw": payload,
                        }

                        await producer.send_and_wait(out_topic, out, key=key.encode())
                        last_emit[key] = ts

            except (ConsumerStoppedError, asyncio.CancelledError):
                break
            except Exception as e:  # noqa: BLE001
                log.error("zscore_loop_error", extra={"err": str(e)})


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
