"""
Async helpers shared by Kafka producers/consumers.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import signal
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError, KafkaTimeoutError, NodeNotReadyError

from .config import KafkaSettings

JsonDict = dict[str, object]


def encode_json(payload: JsonDict) -> bytes:
    """Compact JSON encoder used for Kafka payloads."""
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def decode_json(data: bytes) -> JsonDict:
    return json.loads(data.decode("utf-8"))


def install_signal_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)


async def _start_kafka_client_with_retry(
    client: AIOKafkaConsumer | AIOKafkaProducer,
    *,
    logger=None,
    max_retries: int | None = None,
    base_delay: float = 0.5,
) -> None:
    attempt = 0
    delay = max(0.1, float(base_delay))
    while True:
        attempt += 1
        try:
            await client.start()
            return
        except (NodeNotReadyError, KafkaConnectionError, KafkaTimeoutError, OSError) as exc:
            if max_retries is not None and attempt >= max(1, max_retries):
                raise
            if logger is not None:
                with contextlib.suppress(Exception):
                    logger.warning(
                        "kafka_client_start_retry",
                        extra={"attempt": attempt, "err": str(exc)},
                    )
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)


@asynccontextmanager
async def kafka_producer(
    settings: KafkaSettings | None = None,
    *,
    start_retries: int | None = None,
    start_retry_base_delay: float = 0.5,
    logger=None,
    **kwargs,
) -> AsyncIterator[AIOKafkaProducer]:
    settings = settings or KafkaSettings()
    producer = AIOKafkaProducer(**settings.producer_kwargs(), **kwargs)
    await _start_kafka_client_with_retry(
        producer,
        logger=logger,
        max_retries=start_retries,
        base_delay=start_retry_base_delay,
    )
    try:
        yield producer
    finally:
        await producer.stop()


@asynccontextmanager
async def kafka_consumer(
    topics: Iterable[str],
    *,
    group_id: str,
    settings: KafkaSettings | None = None,
    start_retries: int | None = None,
    start_retry_base_delay: float = 0.5,
    logger=None,
    enable_auto_commit: bool = False,
    **kwargs,
) -> AsyncIterator[AIOKafkaConsumer]:
    settings = settings or KafkaSettings()

    base = dict(settings.consumer_kwargs())

    # ---- Pro guard: prevent silent conflicts forever ----
    if "enable_auto_commit" in base:
        # helper owns this setting
        base.pop("enable_auto_commit", None)
    if "enable_auto_commit" in kwargs:
        raise TypeError("Do not pass enable_auto_commit via kwargs; use the parameter.")

    consumer = AIOKafkaConsumer(
        *topics,
        group_id=group_id,
        enable_auto_commit=enable_auto_commit,
        **base,
        **kwargs,
    )

    await _start_kafka_client_with_retry(
        consumer,
        logger=logger,
        max_retries=start_retries,
        base_delay=start_retry_base_delay,
    )
    try:
        yield consumer
    finally:
        await consumer.stop()


async def send_with_retry(
    producer: AIOKafkaProducer,
    topic: str,
    value: bytes,
    *,
    key: bytes | None = None,
    max_retries: int = 5,
    base_delay: float = 0.5,
    logger=None,
) -> None:
    """
    Send a record to Kafka with retries for transient connectivity issues.

    Retries NodeNotReady/Kafka connection errors with exponential backoff and
    optional logging. Raises the last exception after exhausting retries.
    """

    delay = max(0.1, float(base_delay))
    for attempt in range(1, max(1, max_retries) + 1):
        try:
            await producer.send_and_wait(topic, value, key=key)
            return
        except (NodeNotReadyError, KafkaConnectionError, KafkaTimeoutError) as exc:
            if attempt >= max_retries:
                raise
            if logger is not None:
                try:
                    logger.warning(
                        "kafka_send_retry",
                        extra={"attempt": attempt, "err": str(exc), "topic": topic},
                    )
                except Exception:  # pragma: no cover - logging should not break retry
                    pass
            with contextlib.suppress(Exception):
                await producer.client.force_metadata_update()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)
