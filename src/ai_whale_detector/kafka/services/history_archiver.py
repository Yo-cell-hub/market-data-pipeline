#!/usr/bin/env python3
"""
TimescaleDB History Archiver.

Consumes real-time events from Kafka:
  - ref.open_interest (Open Interest changes)
  - liquidations.raw (Raw exchange liquidation ticks)

Batches and persists them in TimescaleDB for AI model training.
"""

from __future__ import annotations

import asyncio
import os
import signal
import time
from typing import Any

from aiokafka.errors import ConsumerStoppedError

from ai_whale_detector.kafka.config import KafkaSettings, topic_name
from ai_whale_detector.kafka.helpers import decode_json, kafka_consumer
from ai_whale_detector.state.postgres_state import PostgresStateStore
from core.logger_setup import get_logger

log = get_logger("history.archiver")


class HistoryArchiver:
    """Consumes Kafka topics and flushes them to TimescaleDB in batches."""

    def __init__(self, db_store: PostgresStateStore, batch_size: int = 100, flush_interval_s: float = 5.0) -> None:
        self.db = db_store
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.oi_buffer: list[dict[str, Any]] = []
        self.liq_buffer: list[dict[str, Any]] = []
        self.cvd_buffer: list[dict[str, Any]] = []
        self.last_flush_time = time.time()
        self.is_running = True

    async def flush(self) -> None:
        """Flush memory buffers to the database."""
        now = time.time()
        oi_count = len(self.oi_buffer)
        liq_count = len(self.liq_buffer)
        cvd_count = len(self.cvd_buffer)

        if oi_count == 0 and liq_count == 0 and cvd_count == 0:
            self.last_flush_time = now
            return

        log.info("archiver_flushing_buffers", extra={"oi_count": oi_count, "liq_count": liq_count, "cvd_count": cvd_count})

        # Process flushing concurrently to minimize consumption pause
        tasks = []
        if oi_count > 0:
            oi_records = list(self.oi_buffer)
            self.oi_buffer.clear()
            tasks.append(self.db.insert_open_interest_batch(oi_records))

        if liq_count > 0:
            liq_records = list(self.liq_buffer)
            self.liq_buffer.clear()
            tasks.append(self.db.insert_liquidations_batch(liq_records))

        if cvd_count > 0:
            cvd_records = list(self.cvd_buffer)
            self.cvd_buffer.clear()
            tasks.append(self.db.insert_cvd_batch(cvd_records))

        if tasks:
            try:
                await asyncio.gather(*tasks)
                log.info("archiver_flush_complete", extra={"oi_flushed": oi_count, "liq_flushed": liq_count, "cvd_flushed": cvd_count})
            except Exception as exc:
                log.error("archiver_flush_failed", extra={"err": str(exc)})
                # Put records back in buffer so we don't lose them on failure
                if oi_count > 0:
                    self.oi_buffer.extend(oi_records)
                if liq_count > 0:
                    self.liq_buffer.extend(liq_records)
                if cvd_count > 0:
                    self.cvd_buffer.extend(cvd_records)

        self.last_flush_time = now

    def add_message(self, topic: str, payload: dict[str, Any]) -> None:
        """Add record to appropriate buffer based on Kafka topic."""
        if "open_interest" in topic:
            self.oi_buffer.append(payload)
        elif "basis" in topic:
            self.cvd_buffer.append(payload)
        else:
            self.liq_buffer.append(payload)

    def should_flush(self) -> bool:
        """Check if buffers have hit the size threshold or if flush interval elapsed."""
        total_buffered = len(self.oi_buffer) + len(self.liq_buffer) + len(self.cvd_buffer)
        if total_buffered >= self.batch_size:
            return True
        if time.time() - self.last_flush_time >= self.flush_interval_s:
            return True
        return False

    async def shutdown(self) -> None:
        """Gracefully shut down the archiver and flush final buffers."""
        log.info("archiver_shutting_down")
        self.is_running = False
        await self.flush()
        await self.db.aclose()
        log.info("archiver_graceful_shutdown_complete")


async def main() -> None:
    settings = KafkaSettings()
    oi_topic = os.getenv("OI_TOPIC", topic_name("ref", "open_interest"))
    liq_topic = os.getenv("KAFKA_LIQUIDATIONS_TOPIC", "liquidations.raw")
    basis_topic = os.getenv("BASIS_TOPIC", "signals.basis_enriched")
    group_id = os.getenv("ARCHIVER_GROUP", "history-archiver")
    batch_size = int(os.getenv("ARCHIVER_BATCH_SIZE", "100"))
    flush_interval_s = float(os.getenv("ARCHIVER_FLUSH_INTERVAL_S", "5.0"))

    db_store = PostgresStateStore()
    
    # Initialize schemas and hypertables
    try:
        await db_store.initialize_schemas()
    except Exception as exc:
        log.error("archiver_schema_init_failed", extra={"err": str(exc)})
        raise

    archiver = HistoryArchiver(db_store, batch_size=batch_size, flush_interval_s=flush_interval_s)

    # Set up OS signal handlers for graceful shutdown
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(
            sig, 
            lambda: asyncio.create_task(archiver.shutdown())
        )

    log.info(
        "archiver_started",
        extra={
            "topics": [oi_topic, liq_topic, basis_topic],
            "group_id": group_id,
            "batch_size": batch_size,
            "flush_interval_s": flush_interval_s,
        },
    )

    async with kafka_consumer(
        [oi_topic, liq_topic, basis_topic],
        group_id=group_id,
        settings=settings,
        value_deserializer=None,
        logger=log,
    ) as consumer:
        while archiver.is_running:
            try:
                # Poll with short timeout to allow periodic time-based flushing
                # even if there are no new Kafka messages
                try:
                    msg = await asyncio.wait_for(consumer.getone(), timeout=1.0)
                except asyncio.TimeoutError:
                    if archiver.should_flush():
                        await archiver.flush()
                    continue

                if not msg:
                    continue

                payload: dict[str, Any] | None = None
                if isinstance(msg.value, dict):
                    payload = msg.value
                elif isinstance(msg.value, bytes | bytearray) and msg.value:
                    try:
                        payload = decode_json(msg.value)
                    except Exception as exc:  # noqa: BLE001
                        log.warning("archiver_decode_failed", extra={"err": str(exc), "topic": msg.topic})
                        continue

                if payload and isinstance(payload, dict):
                    archiver.add_message(msg.topic, payload)

                if archiver.should_flush():
                    await archiver.flush()

            except ConsumerStoppedError:
                break
            except Exception as exc:  # noqa: BLE001
                log.error("archiver_loop_error", extra={"err": str(exc)})
                await asyncio.sleep(2)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
