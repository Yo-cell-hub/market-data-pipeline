import unittest
from datetime import datetime, timezone

from ai_whale_detector.kafka.schemas import (
    CvdBasisRecord,
    DLQEnvelope,
    LiquidationRecord,
    MAX_DLQ_RAW_CHARS,
    OpenInterestRecord,
    SchemaValidationError,
)
from ai_whale_detector.monitoring.data_quality_monitor import (
    AlertCooldownTracker,
    DataQualityChecker,
    DataQualityIssue,
)


class _FakeDQConn:
    def __init__(self, *, oi_rows, cvd_rows, liq_rows, invalid_counts) -> None:
        self.oi_rows = oi_rows
        self.cvd_rows = cvd_rows
        self.liq_rows = liq_rows
        self.invalid_counts = invalid_counts

    async def fetch(self, query: str):
        if "historical_open_interest" in query:
            return self.oi_rows
        if "historical_cvd" in query:
            return self.cvd_rows
        if "historical_liquidations" in query:
            return self.liq_rows
        return []

    async def fetchval(self, query: str, *args):
        for table, count in self.invalid_counts.items():
            if table in query:
                return count
        return 0


class _FakeDQAcquire:
    def __init__(self, conn: _FakeDQConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeDQConn:
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeDQPool:
    def __init__(self, conn: _FakeDQConn) -> None:
        self._conn = conn

    def acquire(self) -> _FakeDQAcquire:
        return _FakeDQAcquire(self._conn)


class TestSchemas(unittest.TestCase):
    def test_open_interest_record_valid_and_rejects_bad_inputs(self) -> None:
        rec = OpenInterestRecord.from_payload(
            {
                "timestamp": 1_700_000_000.0,
                "venue": "BINANCE",
                "symbol": "btcusdt",
                "open_interest_usd": 12_345_678.9,
                "mark_price": 60_000.0,
            },
            partition=1,
            offset=5,
        )
        self.assertEqual(rec.venue, "binance")
        self.assertEqual(rec.symbol, "BTCUSDT")
        self.assertEqual(rec.kafka_partition, 1)
        self.assertEqual(rec.kafka_offset, 5)

        with self.assertRaises(SchemaValidationError):
            OpenInterestRecord.from_payload({"venue": "binance", "symbol": "BTCUSDT"})
        with self.assertRaises(SchemaValidationError):
            OpenInterestRecord.from_payload({"venue": "binance", "symbol": "BTCUSDT", "open_interest_usd": -1.0})
        with self.assertRaises(SchemaValidationError):
            OpenInterestRecord.from_payload({"venue": "binance", "symbol": "BTCUSDT", "open_interest_usd": float("inf")})

    def test_liquidation_record_alias_reconciliation_and_validation(self) -> None:
        rec = LiquidationRecord.from_payload(
            {
                "venue": "Bybit",
                "symbol": "solusdt",
                "liq_usd": 25_000.0,
                "price": 150.5,
                "side": "SELL",
            },
            fallback_ts=1_700_000_001.0,
        )
        self.assertEqual(rec.venue, "bybit")
        self.assertEqual(rec.symbol, "SOLUSDT")
        self.assertEqual(rec.notional_usd, 25_000.0)
        self.assertEqual(rec.amount_usdt, 25_000.0)
        self.assertEqual(rec.side, "sell")

        with self.assertRaises(SchemaValidationError):
            LiquidationRecord.from_payload({"venue": "bybit", "symbol": "SOLUSDT", "notional_usd": 0.0})
        with self.assertRaises(SchemaValidationError):
            LiquidationRecord.from_payload({"venue": "bybit", "symbol": "SOLUSDT", "notional_usd": 100.0, "price": -5.0})

    def test_cvd_basis_record_valid_and_preserves_ts_sec(self) -> None:
        rec = CvdBasisRecord.from_payload(
            {
                "ts_sec": 1_700_000_002.5,
                "venue": "binance",
                "symbol": "ethusdt",
                "spot_price": 3_000.0,
                "perp_price": 3_001.5,
                "basis": 1.5,
            }
        )
        data = rec.to_dict()
        self.assertEqual(data["symbol"], "ETHUSDT")
        self.assertEqual(data["ts_sec"], 1_700_000_002.5)
        self.assertEqual(data["timestamp"], 1_700_000_002.5)

        with self.assertRaises(SchemaValidationError):
            CvdBasisRecord.from_payload({"venue": "binance", "symbol": "ETHUSDT", "spot_price": -10.0})
        with self.assertRaises(SchemaValidationError):
            CvdBasisRecord.from_payload({"venue": "binance", "symbol": "ETHUSDT", "basis_z": float("nan")})

    def test_dlq_envelope_truncates_oversized_raw_payload(self) -> None:
        huge = b"x" * (MAX_DLQ_RAW_CHARS + 500)
        env = DLQEnvelope.from_raw("liquidations.raw", huge, ValueError("bad json"), partition=2, offset=9)
        self.assertEqual(len(env.raw_payload), MAX_DLQ_RAW_CHARS)
        self.assertEqual(env.error_type, "ValueError")
        self.assertEqual(env.partition, 2)
        self.assertEqual(env.offset, 9)


class TestDataQualityMonitor(unittest.IsolatedAsyncioTestCase):
    async def test_checker_healthy_returns_no_issues(self) -> None:
        now = 1_700_000_500.0
        fresh = datetime.fromtimestamp(now - 10.0, tz=timezone.utc)
        conn = _FakeDQConn(
            oi_rows=[{"venue": "binance", "symbol": "BTCUSDT", "latest_ts": fresh}],
            cvd_rows=[{"venue": "binance", "symbol": "BTCUSDT", "latest_ts": fresh}],
            liq_rows=[{"venue": "binance", "latest_ts": fresh}],
            invalid_counts={"historical_open_interest": 0, "historical_liquidations": 0, "historical_cvd": 0},
        )
        checker = DataQualityChecker(["binance"], ["BTCUSDT"])
        issues = await checker.run_checks(_FakeDQPool(conn), now=now)
        self.assertEqual(issues, [])

    async def test_checker_detects_missing_stale_and_invalid_rows(self) -> None:
        now = 1_700_001_000.0
        stale = datetime.fromtimestamp(now - 500.0, tz=timezone.utc)
        fresh = datetime.fromtimestamp(now - 10.0, tz=timezone.utc)
        conn = _FakeDQConn(
            oi_rows=[{"venue": "binance", "symbol": "BTCUSDT", "latest_ts": stale}],  # stale; bybit missing
            cvd_rows=[
                {"venue": "binance", "symbol": "BTCUSDT", "latest_ts": fresh},
                {"venue": "bybit", "symbol": "BTCUSDT", "latest_ts": fresh},
            ],
            liq_rows=[{"venue": "binance", "latest_ts": fresh}, {"venue": "bybit", "latest_ts": fresh}],
            invalid_counts={"historical_open_interest": 0, "historical_liquidations": 3, "historical_cvd": 0},
        )
        checker = DataQualityChecker(["binance", "bybit"], ["BTCUSDT"], oi_stale_s=180.0)
        issues = await checker.run_checks(_FakeDQPool(conn), now=now)
        keys = {i.key for i in issues}
        self.assertEqual(
            keys,
            {
                "oi_freshness:binance:BTCUSDT",
                "oi_freshness:bybit:BTCUSDT",
                "liq_validity:historical_liquidations",
            },
        )

    def test_alert_cooldown_tracker_suppresses_repeats_and_reports_recovery(self) -> None:
        tracker = AlertCooldownTracker(cooldown_s=300.0)
        issue = DataQualityIssue(check="oi_freshness", severity="WARNING", key="oi:binance:BTCUSDT", message="stale")

        send1, rec1 = tracker.filter_to_notify([issue], now=100.0)
        self.assertEqual(len(send1), 1)
        self.assertEqual(rec1, [])

        # Suppressed inside cooldown window
        send2, rec2 = tracker.filter_to_notify([issue], now=200.0)
        self.assertEqual(send2, [])
        self.assertEqual(rec2, [])

        # Re-sent once cooldown elapses
        send3, rec3 = tracker.filter_to_notify([issue], now=401.0)
        self.assertEqual(len(send3), 1)
        self.assertEqual(rec3, [])

        # Recovery surfaced once issue clears
        send4, rec4 = tracker.filter_to_notify([], now=450.0)
        self.assertEqual(send4, [])
        self.assertEqual(rec4, ["oi:binance:BTCUSDT"])


if __name__ == "__main__":
    unittest.main()
