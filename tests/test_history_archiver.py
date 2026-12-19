import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock

from aiokafka import TopicPartition

from ai_whale_detector.kafka.services import basis_service
from ai_whale_detector.kafka.services.history_archiver import HistoryArchiver
from ai_whale_detector.state.postgres_state import PostgresStateStore


class _FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeConn:
    def __init__(self) -> None:
        self.executed: list[str] = []
        self.executemany_calls: list[tuple[str, list[tuple]]] = []

    async def execute(self, query: str) -> None:
        self.executed.append(query)

    async def executemany(self, query: str, args: list[tuple]) -> None:
        self.executemany_calls.append((query, list(args)))

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()


class _FakeAcquire:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeConn:
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakePool:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    def acquire(self) -> _FakeAcquire:
        return _FakeAcquire(self._conn)

    async def close(self) -> None:
        pass


class _FakeDB:
    def __init__(self, *, fail_streams: set[str] | None = None) -> None:
        self.fail_streams = set(fail_streams or ())
        self.oi_calls: list[list[dict]] = []
        self.liq_calls: list[list[dict]] = []
        self.cvd_calls: list[list[dict]] = []

    async def insert_open_interest_batch(self, records: list[dict]) -> None:
        self.oi_calls.append(list(records))
        if "oi" in self.fail_streams:
            raise RuntimeError("oi insert failed")

    async def insert_liquidations_batch(self, records: list[dict]) -> None:
        self.liq_calls.append(list(records))
        if "liq" in self.fail_streams:
            raise RuntimeError("liq insert failed")

    async def insert_cvd_batch(self, records: list[dict]) -> None:
        self.cvd_calls.append(list(records))
        if "cvd" in self.fail_streams:
            raise RuntimeError("cvd insert failed")


class TestBasisServiceImport(unittest.TestCase):
    def test_basis_service_has_os_module(self) -> None:
        self.assertTrue(hasattr(basis_service, "os"))


class TestPostgresStateStoreIdempotency(unittest.IsolatedAsyncioTestCase):
    def _make_store(self) -> tuple[PostgresStateStore, _FakeConn]:
        store = PostgresStateStore()
        conn = _FakeConn()
        store.pool = _FakePool(conn)  # type: ignore[assignment]
        return store, conn

    async def test_initialize_schemas_adds_kafka_coords_and_unique_indexes(self) -> None:
        store, conn = self._make_store()
        await store.initialize_schemas()
        sql_blob = "\n".join(conn.executed)

        for table in ("historical_open_interest", "historical_liquidations", "historical_cvd"):
            self.assertIn(f"ALTER TABLE {table}", sql_blob)
            self.assertIn("ADD COLUMN IF NOT EXISTS kafka_partition INTEGER", sql_blob)
            self.assertIn("ADD COLUMN IF NOT EXISTS kafka_offset BIGINT", sql_blob)

        for idx_name, table in (
            ("uq_oi_kafka_coord", "historical_open_interest"),
            ("uq_liq_kafka_coord", "historical_liquidations"),
            ("uq_cvd_kafka_coord", "historical_cvd"),
        ):
            self.assertIn(f"CREATE UNIQUE INDEX IF NOT EXISTS {idx_name}", sql_blob)
            self.assertIn(f"ON {table} (timestamp, kafka_partition, kafka_offset)", sql_blob)

        for table in ("historical_open_interest", "historical_liquidations", "historical_cvd"):
            self.assertIn(f"ALTER TABLE {table} SET (", sql_blob)
            self.assertIn("timescaledb.compress_segmentby = 'venue,symbol'", sql_blob)
            self.assertIn("timescaledb.compress_orderby = 'timestamp DESC'", sql_blob)
            self.assertIn(
                f"SELECT add_compression_policy('{table}', INTERVAL '7 days', if_not_exists => TRUE);",
                sql_blob,
            )

    async def test_initialize_schemas_skips_compression_when_disabled(self) -> None:
        store, conn = self._make_store()
        store.compress_after_days = 0
        await store.initialize_schemas()
        sql_blob = "\n".join(conn.executed)
        self.assertNotIn("add_compression_policy", sql_blob)
        self.assertNotIn("timescaledb.compress", sql_blob)

    async def test_batch_inserts_use_on_conflict_and_bind_kafka_coords(self) -> None:
        store, conn = self._make_store()
        ts = 1_700_000_000.25
        expected_dt = datetime.fromtimestamp(ts, tz=timezone.utc)

        await store.insert_open_interest_batch([
            {
                "timestamp": ts,
                "venue": "binance",
                "symbol": "BTCUSDT",
                "open_interest": 100.0,
                "open_interest_usd": 5_000_000.0,
                "kafka_partition": 1,
                "kafka_offset": 42,
            },
            {
                "timestamp": ts,
                "venue": "bybit",
                "symbol": "SOLUSDT",
            },
        ])
        oi_sql, oi_rows = conn.executemany_calls[-1]
        self.assertIn("kafka_partition, kafka_offset", oi_sql)
        self.assertIn("ON CONFLICT (timestamp, kafka_partition, kafka_offset) DO NOTHING", oi_sql)
        self.assertEqual(oi_rows[0][0], expected_dt)
        self.assertEqual(oi_rows[0][-2:], (1, 42))
        self.assertEqual(oi_rows[1][-2:], (None, None))

        await store.insert_liquidations_batch([
            {
                "timestamp": ts,
                "venue": "binance",
                "symbol": "BTCUSDT",
                "price": 50_000.0,
                "notional_usd": 250_000.0,
                "kafka_partition": 2,
                "kafka_offset": 99,
            },
            {
                "timestamp": ts,
                "venue": "bybit",
                "symbol": "BTCUSDT",
            },
        ])
        liq_sql, liq_rows = conn.executemany_calls[-1]
        self.assertIn("kafka_partition, kafka_offset", liq_sql)
        self.assertIn("ON CONFLICT (timestamp, kafka_partition, kafka_offset) DO NOTHING", liq_sql)
        self.assertEqual(liq_rows[0][0], expected_dt)
        self.assertEqual(liq_rows[0][-2:], (2, 99))
        self.assertEqual(liq_rows[1][-2:], (None, None))

        await store.insert_cvd_batch([
            {
                "ts_sec": ts,
                "venue": "binance",
                "symbol": "BTCUSDT",
                "spot_price": 50_000.0,
                "perp_price": 50_010.0,
                "kafka_partition": 0,
                "kafka_offset": 7,
            },
            {
                "timestamp": ts,
                "venue": "bybit",
                "symbol": "SOLUSDT",
            },
        ])
        cvd_sql, cvd_rows = conn.executemany_calls[-1]
        self.assertIn("kafka_partition, kafka_offset", cvd_sql)
        self.assertIn("ON CONFLICT (timestamp, kafka_partition, kafka_offset) DO NOTHING", cvd_sql)
        self.assertEqual(cvd_rows[0][0], expected_dt)
        self.assertEqual(cvd_rows[0][-2:], (0, 7))
        self.assertEqual(cvd_rows[1][0], expected_dt)
        self.assertEqual(cvd_rows[1][-2:], (None, None))


class TestHistoryArchiver(unittest.IsolatedAsyncioTestCase):
    async def test_flush_commits_exact_offsets_for_all_streams(self) -> None:
        db = _FakeDB()
        consumer = AsyncMock()
        archiver = HistoryArchiver(db, batch_size=10, flush_interval_s=5.0)

        archiver.add_message("ref.open_interest", {"venue": "binance", "symbol": "BTCUSDT", "open_interest_usd": 1_000_000.0}, partition=0, offset=10, kafka_timestamp_ms=1700000000000)
        archiver.add_message("ref.open_interest", {"venue": "binance", "symbol": "BTCUSDT", "open_interest_usd": 1_000_100.0}, partition=0, offset=12, kafka_timestamp_ms=1700000001000)
        archiver.add_message("liquidations.raw", {"venue": "bybit", "symbol": "SOLUSDT", "notional_usd": 50_000.0}, partition=1, offset=5, kafka_timestamp_ms=1700000002000)
        archiver.add_message("signals.basis_enriched", {"venue": "binance", "symbol": "BTCUSDT", "spot_price": 50_000.0, "perp_price": 50_010.0}, partition=2, offset=20, kafka_timestamp_ms=1700000003000)

        ok = await archiver.flush(consumer)
        self.assertTrue(ok)
        self.assertEqual(archiver.total_buffered(), 0)
        self.assertEqual(len(db.oi_calls[0]), 2)
        self.assertEqual(len(db.liq_calls[0]), 1)
        self.assertEqual(len(db.cvd_calls[0]), 1)

        consumer.commit.assert_awaited_once_with({
            TopicPartition("ref.open_interest", 0): 13,
            TopicPartition("liquidations.raw", 1): 6,
            TopicPartition("signals.basis_enriched", 2): 21,
        })

    async def test_partial_failure_isolates_failed_stream_and_preserves_deterministic_retry(self) -> None:
        db = _FakeDB(fail_streams={"liq"})
        consumer = AsyncMock()
        archiver = HistoryArchiver(db, batch_size=10, flush_interval_s=5.0)

        archiver.add_message("ref.open_interest", {"venue": "binance", "symbol": "BTCUSDT", "open_interest_usd": 2_000_000.0}, partition=0, offset=1, kafka_timestamp_ms=1700000010000)
        archiver.add_message("liquidations.raw", {"venue": "bybit", "symbol": "BTCUSDT", "notional_usd": 75_000.0}, partition=1, offset=10, kafka_timestamp_ms=1700000011000)
        archiver.add_message("signals.basis_enriched", {"venue": "binance", "symbol": "BTCUSDT", "spot_price": 50_000.0, "perp_price": 50_005.0}, partition=2, offset=30, kafka_timestamp_ms=1700000012000)

        ok = await archiver.flush(consumer)
        self.assertFalse(ok)

        # Only succeeded streams committed
        consumer.commit.assert_awaited_once_with({
            TopicPartition("ref.open_interest", 0): 2,
            TopicPartition("signals.basis_enriched", 2): 31,
        })

        # Only failed liquidation record remains buffered
        self.assertEqual(archiver.oi_buffer, [])
        self.assertEqual(archiver.cvd_buffer, [])
        self.assertEqual(len(archiver.liq_buffer), 1)
        first_attempt = dict(db.liq_calls[0][0])

        # Retry succeeds with identical deterministic (timestamp, kafka_partition, kafka_offset)
        db.fail_streams.clear()
        consumer.commit.reset_mock()
        ok_retry = await archiver.flush(consumer)
        self.assertTrue(ok_retry)
        self.assertEqual(archiver.liq_buffer, [])

        second_attempt = db.liq_calls[1][0]
        self.assertEqual(second_attempt["timestamp"], first_attempt["timestamp"])
        self.assertEqual(second_attempt["kafka_partition"], 1)
        self.assertEqual(second_attempt["kafka_offset"], 10)

        consumer.commit.assert_awaited_once_with({
            TopicPartition("liquidations.raw", 1): 11,
        })

    async def test_total_failure_skips_commit_preserves_order_and_backpressures(self) -> None:
        db = _FakeDB(fail_streams={"oi", "liq", "cvd"})
        consumer = AsyncMock()
        archiver = HistoryArchiver(db, batch_size=2, flush_interval_s=5.0, max_buffer_size=2)

        archiver.add_message("liquidations.raw", {"venue": "binance", "symbol": "BTCUSDT", "timestamp": 100.0, "notional_usd": 10_000.0}, partition=0, offset=1)
        archiver.add_message("liquidations.raw", {"venue": "binance", "symbol": "BTCUSDT", "timestamp": 101.0, "notional_usd": 20_000.0}, partition=0, offset=2)
        self.assertTrue(archiver.is_backpressured())

        ok = await archiver.flush(consumer)
        self.assertFalse(ok)
        consumer.commit.assert_not_awaited()

        # New message appended after failed flush keeps chronological order behind restored records
        archiver.add_message("liquidations.raw", {"venue": "binance", "symbol": "BTCUSDT", "timestamp": 102.0, "notional_usd": 30_000.0}, partition=0, offset=3)
        self.assertEqual([r["kafka_offset"] for r in archiver.liq_buffer], [1, 2, 3])
        self.assertEqual(archiver.liq_offsets[TopicPartition("liquidations.raw", 0)], 4)

    async def test_skipped_offsets_only_commit_for_succeeded_streams(self) -> None:
        db = _FakeDB(fail_streams={"liq"})
        consumer = AsyncMock()
        archiver = HistoryArchiver(db, batch_size=10, flush_interval_s=0.0)

        archiver.record_skipped("ref.open_interest", 0, 5)
        archiver.add_message("liquidations.raw", {"venue": "bybit", "symbol": "BTCUSDT", "notional_usd": 15_000.0}, partition=1, offset=8, kafka_timestamp_ms=1700000020000)
        archiver.record_skipped("liquidations.raw", 1, 9)

        self.assertTrue(archiver.should_flush())
        ok = await archiver.flush(consumer)
        self.assertFalse(ok)

        # OI had only a skipped offset so it commits; liq DB write failed so skipped offset stays pending
        consumer.commit.assert_awaited_once_with({
            TopicPartition("ref.open_interest", 0): 6,
        })
        self.assertEqual(archiver.skipped_offsets["liq"][TopicPartition("liquidations.raw", 1)], 10)

        db.fail_streams.clear()
        consumer.commit.reset_mock()
        ok_retry = await archiver.flush(consumer)
        self.assertTrue(ok_retry)
        consumer.commit.assert_awaited_once_with({
            TopicPartition("liquidations.raw", 1): 10,
        })

    async def test_commit_failure_does_not_requeue_persisted_records(self) -> None:
        db = _FakeDB()
        consumer = AsyncMock()
        consumer.commit.side_effect = RuntimeError("rebalance in progress")
        archiver = HistoryArchiver(db, batch_size=10, flush_interval_s=5.0)

        archiver.add_message("ref.open_interest", {"venue": "binance", "symbol": "BTCUSDT", "open_interest_usd": 500_000.0}, partition=0, offset=4, kafka_timestamp_ms=1700000030000)

        ok = await archiver.flush(consumer)
        self.assertTrue(ok)
        self.assertEqual(archiver.total_buffered(), 0)
        self.assertEqual(archiver.oi_offsets, {})
        consumer.commit.assert_awaited_once()

    async def test_process_message_routes_invalid_records_to_dlq(self) -> None:
        db = _FakeDB()
        dlq_producer = AsyncMock()
        archiver = HistoryArchiver(db, batch_size=10, flush_interval_s=5.0, dlq_topic="dlq.archiver")

        # 1. Corrupt JSON bytes
        ok1 = await archiver.process_message(
            "liquidations.raw",
            b"{not valid json",
            partition=0,
            offset=1,
            dlq_producer=dlq_producer,
        )
        self.assertFalse(ok1)

        # 2. Missing required field (symbol)
        ok2 = await archiver.process_message(
            "liquidations.raw",
            {"venue": "binance", "notional_usd": 500.0},
            partition=0,
            offset=2,
            dlq_producer=dlq_producer,
        )
        self.assertFalse(ok2)

        # 3. Negative notional
        ok3 = await archiver.process_message(
            "liquidations.raw",
            {"venue": "binance", "symbol": "BTCUSDT", "notional_usd": -100.0},
            partition=0,
            offset=3,
            dlq_producer=dlq_producer,
        )
        self.assertFalse(ok3)

        # 4. NaN value
        ok4 = await archiver.process_message(
            "ref.open_interest",
            {"venue": "binance", "symbol": "BTCUSDT", "open_interest_usd": float("nan")},
            partition=1,
            offset=7,
            dlq_producer=dlq_producer,
        )
        self.assertFalse(ok4)

        self.assertEqual(archiver.total_buffered(), 0)
        self.assertEqual(dlq_producer.send_and_wait.await_count, 4)
        self.assertEqual(archiver.skipped_offsets["liq"][TopicPartition("liquidations.raw", 0)], 4)
        self.assertEqual(archiver.skipped_offsets["oi"][TopicPartition("ref.open_interest", 1)], 8)

        first_call = dlq_producer.send_and_wait.await_args_list[0]
        self.assertEqual(first_call.args[0], "dlq.archiver")
        envelope = first_call.args[1]
        self.assertEqual(envelope["source_topic"], "liquidations.raw")
        self.assertEqual(envelope["partition"], 0)
        self.assertEqual(envelope["offset"], 1)
        self.assertEqual(envelope["error_type"], "JSONDecodeError")


if __name__ == "__main__":
    unittest.main()
