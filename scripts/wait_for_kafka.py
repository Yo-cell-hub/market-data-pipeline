#!/usr/bin/env python3
"""
Simple Kafka readiness gate.

Usage:
    python wait_for_kafka.py -- <cmd> [args...]

The script loops until it can fetch metadata from the configured Kafka brokers,
then execs the provided command.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
import time

from aiokafka import AIOKafkaClient

# Suppress aiokafka's internal ERROR logs about connection failures
logging.getLogger("aiokafka").setLevel(logging.CRITICAL)


async def _probe(servers: str, timeout: float) -> None:
    client = AIOKafkaClient(bootstrap_servers=servers, request_timeout_ms=int(timeout * 1000))
    try:
        await client.bootstrap()
        await client.fetch_all_metadata()
    finally:
        await client.close()


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value else default


def main() -> None:
    parser = argparse.ArgumentParser(description="Wait until Kafka becomes reachable, then exec the command.")
    parser.add_argument("--bootstrap-servers", default=None, help="Kafka bootstrap servers (defaults to env KAFKA_BOOTSTRAP_SERVERS or kafka:9092)")
    parser.add_argument("--interval", type=float, default=2.0, help="Seconds between retries")
    parser.add_argument("--timeout", type=float, default=10.0, help="Kafka request timeout per attempt (seconds)")
    parser.add_argument("--max-wait", type=float, default=0.0, help="Optional max seconds to wait (0 = infinite)")
    parser.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to exec after Kafka is reachable (prefix with --)")
    args = parser.parse_args()

    if args.cmd and args.cmd[0] == "--":
        args.cmd = args.cmd[1:]

    if not args.cmd:
        print("wait_for_kafka.py requires a command to exec after readiness (use -- <cmd> ...)", file=sys.stderr)
        sys.exit(2)

    servers = args.bootstrap_servers or _env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    deadline = time.monotonic() + args.max_wait if args.max_wait > 0 else None

    attempt = 1
    while True:
        try:
            asyncio.run(_probe(servers, args.timeout))
            print(f"[wait_for_kafka] Connected to {servers} after {attempt} attempt(s)")
            break
        except Exception as exc:  # noqa: BLE001 - best-effort gate
            if deadline is not None and time.monotonic() >= deadline:
                print(f"[wait_for_kafka] Gave up after {attempt} attempts: {exc}", file=sys.stderr)
                sys.exit(1)
            print(f"[wait_for_kafka] Kafka not ready ({exc}); retrying in {args.interval}s", file=sys.stderr)
            attempt += 1
            time.sleep(args.interval)

    os.execvp(args.cmd[0], args.cmd)


if __name__ == "__main__":
    main()
