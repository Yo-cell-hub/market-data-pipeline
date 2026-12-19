#!/usr/bin/env python3
"""
TimescaleDB History Archiver.

Consumes real-time events from Kafka:
  - ref.open_interest (Open Interest changes)
  - liquidations.raw (Raw exchange liquidation ticks)
  - signals.basis_enriched (CVD / basis / slippage snapshots)

Batches and persists them in TimescaleDB with at-least-once Kafka commits
and idempotent per-stream writes for AI model training.
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

from aiokafka import TopicPartition
from aiokafka.errors import ConsumerStoppedError

from ai_whale_detector.kafka.config import KafkaSettings, topic_name
from ai_whale_detector.kafka.helpers import (
    decode_json,
    encode_json,
    install_signal_handlers,
    kafka_consumer,
    kafka_producer,
)
from ai_whale_detector.kafka.schemas import (
    DLQEnvelope,
    SchemaValidationError,
    validate_archiver_payload,
)
from ai_whale_detector.state.postgres_state import PostgresStateStore
from core.logger_setup import get_logger

log = get_logger("history.archiver")


def _merge_offsets(dst: dict[TopicPartition, int], src: dict[TopicPartition, int]) -> None:
    """Merge offset maps keeping the highest next-offset per TopicPartition."""
    for tp, next_offset in src.items():
        if next_offset > dst.get(tp, 0):
            dst[tp] = next_offset


class HistoryArchiver:
    """Consumes Kafka topics and flushes them to TimescaleDB with per-stream commit isolation."""

    def __init__(
        self,
        db_store: PostgresStateStore,
        batch_size: int = 100,
        flush_interval_s: float = 5.0,
        *,
        oi_topic: str = "ref.open_interest",
        liq_topic: str = "liquidations.raw",
        basis_topic: str = "signals.basis_enriched",
        dlq_topic: str = "dlq.archiver",
        max_buffer_size: int | None = None,
    ) -> None:
        self.db = db_store
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.oi_topic = oi_topic
        self.liq_topic = liq_topic
        self.basis_topic = basis_topic
        self.dlq_topic = dlq_topic
        self.max_buffer_size = max_buffer_size if max_buffer_size is not None else max(batch_size * 20, 2000)

        self.oi_buffer: list[dict[str, Any]] = []
        self.liq_buffer: list[dict[str, Any]] = []
        self.cvd_buffer: list[dict[str, Any]] = []

        self.oi_offsets: dict[TopicPartition, int] = {}
        self.liq_offsets: dict[TopicPartition, int] = {}
        self.cvd_offsets: dict[TopicPartition, int] = {}

        self.skipped_offsets: dict[str, dict[TopicPartition, int]] = {
            "oi": {},
            "liq": {},
            "cvd": {},
        }

        self.last_flush_time = time.time()

    def _stream_for_topic(self, topic: str) -> str:
        if topic == self.oi_topic:
            return "oi"
        if topic == self.basis_topic:
            return "cvd"
        if topic == self.liq_topic:
            return "liq"
        if "open_interest" in topic:
            return "oi"
        if "basis" in topic:
            return "cvd"
        return "liq"

    def _buffer_for_stream(self, stream: str) -> list[dict[str, Any]]:
        if stream == "oi":
            return self.oi_buffer
        if stream == "cvd":
            return self.cvd_buffer
        return self.liq_buffer

    def _offsets_for_stream(self, stream: str) -> dict[TopicPartition, int]:
        if stream == "oi":
            return self.oi_offsets
        if stream == "cvd":
            return self.cvd_offsets
        return self.liq_offsets

    def _insert_fn_for_stream(self, stream: str):
        if stream == "oi":
            return self.db.insert_open_interest_batch
        if stream == "cvd":
            return self.db.insert_cvd_batch
        return self.db.insert_liquidations_batch

    def total_buffered(self) -> int:
        return len(self.oi_buffer) + len(self.liq_buffer) + len(self.cvd_buffer)

    def is_backpressured(self) -> bool:
        return self.total_buffered() >= self.max_buffer_size

    def _has_skipped_offsets(self) -> bool:
        return any(self.skipped_offsets[stream] for stream in ("oi", "liq", "cvd"))

    def add_message(
        self,
        topic: str,
        payload: dict[str, Any],
        *,
        partition: int | None = None,
        offset: int | None = None,
        kafka_timestamp_ms: int | None = None,
    ) -> None:
        """Validate and add record to the appropriate stream buffer with deterministic timestamp & Kafka coords."""
        stream = self._stream_for_topic(topic)

        fallback_ts = (
            float(kafka_timestamp_ms) / 1000.0
            if kafka_timestamp_ms is not None and kafka_timestamp_ms > 0
            else time.time()
        )
        record = validate_archiver_payload(
            stream,
            payload,
            partition=partition,
            offset=offset,
            fallback_ts=fallback_ts,
        )

        if partition is not None and offset is not None:
            tp = TopicPartition(topic, partition)
            offsets = self._offsets_for_stream(stream)
            offsets[tp] = max(offsets.get(tp, 0), offset + 1)

        self._buffer_for_stream(stream).append(record)

    async def _publish_dlq(
        self,
        dlq_producer: Any | None,
        topic: str,
        raw_value: Any,
        exc: BaseException,
        *,
        partition: int | None = None,
        offset: int | None = None,
    ) -> None:
        if dlq_producer is None:
            return
        envelope = DLQEnvelope.from_raw(topic, raw_value, exc, partition=partition, offset=offset)
        key = f"{topic}:{partition}:{offset}".encode() if partition is not None and offset is not None else topic.encode()
        try:
            await dlq_producer.send_and_wait(self.dlq_topic, envelope.to_dict(), key=key)
        except Exception as dlq_exc:  # noqa: BLE001
            log.error(
                "archiver_dlq_publish_failed",
                extra={"dlq_topic": self.dlq_topic, "source_topic": topic, "err": str(dlq_exc)},
            )

    async def process_message(
        self,
        topic: str,
        raw_value: Any,
        *,
        partition: int | None = None,
        offset: int | None = None,
        kafka_timestamp_ms: int | None = None,
        dlq_producer: Any | None = None,
    ) -> bool:
        """Decode, validate, and buffer a raw Kafka message; route invalid records to the DLQ."""
        payload: dict[str, Any] | None = None
        try:
            if isinstance(raw_value, dict):
                payload = raw_value
            elif isinstance(raw_value, (bytes, bytearray)) and raw_value:
                decoded = decode_json(bytes(raw_value))
                if not isinstance(decoded, dict):
                    raise SchemaValidationError("decoded JSON payload must be an object")
                payload = decoded
            else:
                raise SchemaValidationError("payload must be a non-empty JSON object or bytes")

            self.add_message(
                topic,
                payload,
                partition=partition,
                offset=offset,
                kafka_timestamp_ms=kafka_timestamp_ms,
            )
            return True
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "archiver_record_dlq",
                extra={
                    "topic": topic,
                    "partition": partition,
                    "offset": offset,
                    "error_type": type(exc).__name__,
                    "err": str(exc),
                },
            )
            await self._publish_dlq(
                dlq_producer,
                topic,
                raw_value,
                exc,
                partition=partition,
                offset=offset,
            )
            if partition is not None and offset is not None:
                self.record_skipped(topic, partition, offset)
            return False

    def record_skipped(self, topic: str, partition: int, offset: int) -> None:
        """Track unparseable/non-dict message offset so it can be committed once prior records flush."""
        stream = self._stream_for_topic(topic)
        tp = TopicPartition(topic, partition)
        skipped = self.skipped_offsets[stream]
        skipped[tp] = max(skipped.get(tp, 0), offset + 1)

    def should_flush(self) -> bool:
        """Check if buffers hit the size threshold or if flush interval elapsed with pending work."""
        total = self.total_buffered()
        if total >= self.batch_size:
            return True
        if (total > 0 or self._has_skipped_offsets()) and (time.time() - self.last_flush_time >= self.flush_interval_s):
            return True
        return False

    async def flush(self, consumer: Any | None = None) -> bool:
        """Flush buffered streams independently and commit Kafka offsets only for succeeded streams."""
        now = time.time()
        streams = ("oi", "liq", "cvd")

        snapshots: list[tuple[str, list[dict[str, Any]], dict[TopicPartition, int], dict[TopicPartition, int]]] = []
        skipped_only: dict[TopicPartition, int] = {}

        for stream in streams:
            buf = self._buffer_for_stream(stream)
            offs = self._offsets_for_stream(stream)
            skipped = self.skipped_offsets[stream]

            if buf:
                records = list(buf)
                buf.clear()
                pending_offs = dict(offs)
                offs.clear()
                pending_skipped = dict(skipped)
                skipped.clear()
                snapshots.append((stream, records, pending_offs, pending_skipped))
            elif skipped:
                _merge_offsets(skipped_only, skipped)
                skipped.clear()

        if not snapshots and not skipped_only:
            self.last_flush_time = now
            return True

        counts = {s: len(r) for s, r, _, _ in snapshots}
        log.info(
            "archiver_flushing_buffers",
            extra={
                "oi_count": counts.get("oi", 0),
                "liq_count": counts.get("liq", 0),
                "cvd_count": counts.get("cvd", 0),
            },
        )

        tasks = [self._insert_fn_for_stream(stream)(records) for stream, records, _, _ in snapshots]
        results = await asyncio.gather(*tasks, return_exceptions=True) if tasks else []

        offsets_to_commit: dict[TopicPartition, int] = dict(skipped_only)
        flushed_counts: dict[str, int] = {}
        all_succeeded = True

        for (stream, records, pending_offs, pending_skipped), result in zip(snapshots, results):
            if isinstance(result, BaseException):
                all_succeeded = False
                log.error(
                    "archiver_stream_flush_failed",
                    extra={"stream": stream, "count": len(records), "err": str(result)},
                )
                buf = self._buffer_for_stream(stream)
                buf[:0] = records
                _merge_offsets(self._offsets_for_stream(stream), pending_offs)
                _merge_offsets(self.skipped_offsets[stream], pending_skipped)
            else:
                flushed_counts[stream] = len(records)
                _merge_offsets(offsets_to_commit, pending_offs)
                _merge_offsets(offsets_to_commit, pending_skipped)

        if flushed_counts:
            log.info(
                "archiver_flush_complete",
                extra={
                    "oi_flushed": flushed_counts.get("oi", 0),
                    "liq_flushed": flushed_counts.get("liq", 0),
                    "cvd_flushed": flushed_counts.get("cvd", 0),
                },
            )

        if offsets_to_commit and consumer is not None:
            try:
                await consumer.commit(offsets_to_commit)
            except Exception as exc:  # noqa: BLE001
                # Do NOT re-queue already persisted records; any redelivery after rebalance
                # is deduplicated by TimescaleDB ON CONFLICT (timestamp, kafka_partition, kafka_offset).
                log.error(
                    "archiver_offset_commit_failed",
                    extra={"err": str(exc), "partitions": len(offsets_to_commit)},
                )

        self.last_flush_time = time.time()
        return all_succeeded


async def main() -> None:
    settings = KafkaSettings()
    oi_topic = os.getenv("OI_TOPIC", topic_name("ref", "open_interest"))
    liq_topic = os.getenv("KAFKA_LIQUIDATIONS_TOPIC", "liquidations.raw")
    basis_topic = os.getenv("BASIS_TOPIC", "signals.basis_enriched")
    dlq_topic = os.getenv("ARCHIVER_DLQ_TOPIC", "dlq.archiver")
    group_id = os.getenv("ARCHIVER_GROUP", "history-archiver")
    batch_size = int(os.getenv("ARCHIVER_BATCH_SIZE", "100"))
    flush_interval_s = float(os.getenv("ARCHIVER_FLUSH_INTERVAL_S", "5.0"))

    db_store = PostgresStateStore()

    # Initialize schemas, Kafka coordinate columns, unique indexes, and hypertables
    try:
        await db_store.initialize_schemas()
    except Exception as exc:
        log.error("archiver_schema_init_failed", extra={"err": str(exc)})
        raise

    archiver = HistoryArchiver(
        db_store,
        batch_size=batch_size,
        flush_interval_s=flush_interval_s,
        oi_topic=oi_topic,
        liq_topic=liq_topic,
        basis_topic=basis_topic,
        dlq_topic=dlq_topic,
    )

    stop_event = asyncio.Event()
    install_signal_handlers(stop_event)

    log.info(
        "archiver_started",
        extra={
            "topics": [oi_topic, liq_topic, basis_topic],
            "dlq_topic": dlq_topic,
            "group_id": group_id,
            "batch_size": batch_size,
            "flush_interval_s": flush_interval_s,
            "max_buffer_size": archiver.max_buffer_size,
        },
    )

    try:
        async with kafka_consumer(
            [oi_topic, liq_topic, basis_topic],
            group_id=group_id,
            settings=settings,
            value_deserializer=None,
            logger=log,
        ) as consumer, kafka_producer(
            settings=settings,
            value_serializer=encode_json,
            logger=log,
        ) as dlq_producer:
            while not stop_event.is_set():
                try:
                    if archiver.is_backpressured():
                        log.warning(
                            "archiver_backpressure_retry",
                            extra={"buffered": archiver.total_buffered(), "max_buffer_size": archiver.max_buffer_size},
                        )
                        ok = await archiver.flush(consumer)
                        if not ok:
                            await asyncio.sleep(2.0)
                        continue

                    try:
                        msg = await asyncio.wait_for(consumer.getone(), timeout=1.0)
                    except asyncio.TimeoutError:
                        if archiver.should_flush():
                            ok = await archiver.flush(consumer)
                            if not ok:
                                await asyncio.sleep(1.0)
                        continue

                    if not msg:
                        continue

                    await archiver.process_message(
                        msg.topic,
                        msg.value,
                        partition=msg.partition,
                        offset=msg.offset,
                        kafka_timestamp_ms=getattr(msg, "timestamp", None),
                        dlq_producer=dlq_producer,
                    )

                    if archiver.should_flush():
                        ok = await archiver.flush(consumer)
                        if not ok:
                            await asyncio.sleep(1.0)

                except ConsumerStoppedError:
                    break
                except Exception as exc:  # noqa: BLE001
                    log.error("archiver_loop_error", extra={"err": str(exc)})
                    await asyncio.sleep(2.0)

            log.info("archiver_shutting_down")
            await archiver.flush(consumer)
    finally:
        await db_store.aclose()
        log.info("archiver_graceful_shutdown_complete")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
