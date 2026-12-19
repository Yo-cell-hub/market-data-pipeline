"""PostgreSQL + TimescaleDB integration for historical market data archiving."""

from __future__ import annotations

import asyncio
import os
import time
from datetime import datetime, timezone
from typing import Any

import asyncpg

from core.logger_setup import get_logger

log = get_logger("state.postgres")


class PostgresStateStore:
    """Async client helper for high-performance TimescaleDB operations."""

    def __init__(self) -> None:
        self.host = os.getenv("DB_POSTGRESDB_HOST", "n8n-postgres")
        self.port = int(os.getenv("DB_POSTGRESDB_PORT", "5432"))
        self.database = os.getenv("DB_POSTGRESDB_DATABASE", "n8n")
        self.user = os.getenv("DB_POSTGRESDB_USER", "n8n")
        self.password = os.getenv("DB_POSTGRESDB_PASSWORD") or os.getenv("POSTGRES_PASSWORD", "")
        self.compress_after_days = int(os.getenv("TIMESCALE_COMPRESS_AFTER_DAYS", "7"))
        self.pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        """Initialize connection pool."""
        if self.pool is not None:
            return

        attempts = 0
        max_attempts = 5
        while attempts < max_attempts:
            try:
                self.pool = await asyncpg.create_pool(
                    host=self.host,
                    port=self.port,
                    database=self.database,
                    user=self.user,
                    password=self.password,
                    min_size=2,
                    max_size=10,
                )
                log.info("postgres_pool_initialized", extra={"host": self.host, "db": self.database})
                return
            except Exception as exc:
                attempts += 1
                log.warning("postgres_connect_failed_retry", extra={"attempt": attempts, "err": str(exc)})
                await asyncio.sleep(2)

        raise RuntimeError("Failed to connect to TimescaleDB pool after multiple attempts.")

    async def aclose(self) -> None:
        """Close connection pool."""
        if self.pool is not None:
            await self.pool.close()
            self.pool = None
            log.info("postgres_pool_closed")

    async def _configure_compression(self, conn: Any, table: str) -> None:
        """Enable TimescaleDB columnar compression and schedule automatic compression policy."""
        if self.compress_after_days <= 0:
            return
        await conn.execute(f"""
            ALTER TABLE {table} SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'venue,symbol',
                timescaledb.compress_orderby = 'timestamp DESC'
            );
        """)
        await conn.execute(
            f"SELECT add_compression_policy('{table}', INTERVAL '{self.compress_after_days} days', if_not_exists => TRUE);"
        )

    async def initialize_schemas(self) -> None:
        """Create tables and establish TimescaleDB hypertables if they don't exist."""
        await self.connect()
        assert self.pool is not None

        # Check if timescale extension is enabled, enable it if not
        async with self.pool.acquire() as conn:
            log.info("postgres_checking_timescaledb_extension")
            await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;")

            # 1. Historical Open Interest table
            log.info("postgres_ensuring_open_interest_table")
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS historical_open_interest (
                    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
                    venue VARCHAR(32) NOT NULL,
                    symbol VARCHAR(32) NOT NULL,
                    market_type VARCHAR(32),
                    open_interest DOUBLE PRECISION,
                    open_interest_usd DOUBLE PRECISION,
                    oi_delta_usd DOUBLE PRECISION,
                    oi_delta_pct DOUBLE PRECISION,
                    mark_price DOUBLE PRECISION,
                    ts_exchange_ms BIGINT,
                    source VARCHAR(32),
                    kafka_partition INTEGER,
                    kafka_offset BIGINT
                );
            """)

            # Convert to hypertable if not already a hypertable
            await conn.execute("""
                SELECT create_hypertable(
                    'historical_open_interest', 
                    'timestamp', 
                    if_not_exists => TRUE,
                    migrate_data => TRUE
                );
            """)

            # Idempotent migration for existing tables created before Kafka coordinates were tracked
            await conn.execute("""
                ALTER TABLE historical_open_interest
                    ADD COLUMN IF NOT EXISTS kafka_partition INTEGER,
                    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT;
            """)

            # Unique index includes partitioning column `timestamp` as required by TimescaleDB.
            # Default NULLS DISTINCT preserves legacy rows while deduplicating Kafka redeliveries.
            await conn.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS uq_oi_kafka_coord
                ON historical_open_interest (timestamp, kafka_partition, kafka_offset);
            """)

            # Index for fast window queries (filtering on symbol and sorted by timestamp DESC)
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_oi_symbol_timestamp 
                ON historical_open_interest (symbol, timestamp DESC);
            """)

            await self._configure_compression(conn, "historical_open_interest")

            # 2. Historical Liquidations table
            log.info("postgres_ensuring_liquidations_table")
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS historical_liquidations (
                    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
                    venue VARCHAR(32) NOT NULL,
                    symbol VARCHAR(32) NOT NULL,
                    side VARCHAR(16),
                    liquidated_side VARCHAR(16),
                    price DOUBLE PRECISION,
                    notional_usd DOUBLE PRECISION,
                    amount_usdt DOUBLE PRECISION,
                    ts_exchange_ms BIGINT,
                    kafka_partition INTEGER,
                    kafka_offset BIGINT
                );
            """)

            # Convert to hypertable
            await conn.execute("""
                SELECT create_hypertable(
                    'historical_liquidations', 
                    'timestamp', 
                    if_not_exists => TRUE,
                    migrate_data => TRUE
                );
            """)

            await conn.execute("""
                ALTER TABLE historical_liquidations
                    ADD COLUMN IF NOT EXISTS kafka_partition INTEGER,
                    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT;
            """)

            await conn.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS uq_liq_kafka_coord
                ON historical_liquidations (timestamp, kafka_partition, kafka_offset);
            """)

            # Index for fast window queries
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_liq_symbol_timestamp 
                ON historical_liquidations (symbol, timestamp DESC);
            """)

            await self._configure_compression(conn, "historical_liquidations")

            # 3. Historical CVD table
            log.info("postgres_ensuring_cvd_table")
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS historical_cvd (
                    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
                    venue VARCHAR(32) NOT NULL,
                    symbol VARCHAR(32) NOT NULL,
                    spot_price DOUBLE PRECISION,
                    perp_price DOUBLE PRECISION,
                    basis DOUBLE PRECISION,
                    basis_z DOUBLE PRECISION,
                    macro_spot_cvd_delta DOUBLE PRECISION,
                    macro_perp_cvd_delta DOUBLE PRECISION,
                    micro_spot_cvd_delta DOUBLE PRECISION,
                    micro_perp_cvd_delta DOUBLE PRECISION,
                    micro_slippage DOUBLE PRECISION,
                    slippage_zscore DOUBLE PRECISION,
                    kafka_partition INTEGER,
                    kafka_offset BIGINT
                );
            """)

            # Convert to hypertable
            await conn.execute("""
                SELECT create_hypertable(
                    'historical_cvd', 
                    'timestamp', 
                    if_not_exists => TRUE,
                    migrate_data => TRUE
                );
            """)

            await conn.execute("""
                ALTER TABLE historical_cvd
                    ADD COLUMN IF NOT EXISTS kafka_partition INTEGER,
                    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT;
            """)

            await conn.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS uq_cvd_kafka_coord
                ON historical_cvd (timestamp, kafka_partition, kafka_offset);
            """)

            # Index for fast window queries
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_cvd_symbol_timestamp 
                ON historical_cvd (symbol, timestamp DESC);
            """)

            await self._configure_compression(conn, "historical_cvd")

            log.info("postgres_timescaledb_schemas_initialized")

    async def insert_open_interest_batch(self, records: list[dict[str, Any]]) -> None:
        """Batch insert Open Interest records into TimescaleDB."""
        if not records:
            return

        await self.connect()
        assert self.pool is not None

        query = """
            INSERT INTO historical_open_interest (
                timestamp, venue, symbol, market_type, open_interest, 
                open_interest_usd, oi_delta_usd, oi_delta_pct, mark_price, 
                ts_exchange_ms, source, kafka_partition, kafka_offset
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT (timestamp, kafka_partition, kafka_offset) DO NOTHING
        """

        prepared_records = []
        for r in records:
            # Convert float timestamp to tz-aware datetime
            ts_val = r.get("timestamp") if r.get("timestamp") is not None else time.time()
            dt = datetime.fromtimestamp(ts_val, tz=timezone.utc)
            
            prepared_records.append((
                dt,
                str(r.get("venue") or "binance").lower(),
                str(r.get("symbol") or "UNKNOWN").upper(),
                r.get("market_type"),
                float(r["open_interest"]) if r.get("open_interest") is not None else None,
                float(r["open_interest_usd"]) if r.get("open_interest_usd") is not None else None,
                float(r["oi_delta_usd"]) if r.get("oi_delta_usd") is not None else None,
                float(r["oi_delta_pct"]) if r.get("oi_delta_pct") is not None else None,
                float(r["mark_price"]) if r.get("mark_price") is not None else None,
                int(r["ts_exchange_ms"]) if r.get("ts_exchange_ms") is not None else None,
                r.get("source", "rest"),
                int(r["kafka_partition"]) if r.get("kafka_partition") is not None else None,
                int(r["kafka_offset"]) if r.get("kafka_offset") is not None else None,
            ))

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(query, prepared_records)

    async def insert_liquidations_batch(self, records: list[dict[str, Any]]) -> None:
        """Batch insert Liquidation records into TimescaleDB."""
        if not records:
            return

        await self.connect()
        assert self.pool is not None

        query = """
            INSERT INTO historical_liquidations (
                timestamp, venue, symbol, side, liquidated_side, price, 
                notional_usd, amount_usdt, ts_exchange_ms, kafka_partition, kafka_offset
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            ON CONFLICT (timestamp, kafka_partition, kafka_offset) DO NOTHING
        """

        prepared_records = []
        for r in records:
            ts_val = r.get("timestamp") if r.get("timestamp") is not None else time.time()
            dt = datetime.fromtimestamp(ts_val, tz=timezone.utc)
            
            # Reconcile price and amount/notional fields
            notional = r.get("notional_usd") or r.get("amount_usdt") or r.get("liq_usd")
            amount = r.get("amount_usdt") or notional

            prepared_records.append((
                dt,
                str(r.get("venue") or "binance").lower(),
                str(r.get("symbol") or "UNKNOWN").upper(),
                r.get("side"),
                r.get("liquidated_side"),
                float(r["price"]) if r.get("price") is not None else None,
                float(notional) if notional is not None else None,
                float(amount) if amount is not None else None,
                int(r["ts_exchange_ms"]) if r.get("ts_exchange_ms") is not None else None,
                int(r["kafka_partition"]) if r.get("kafka_partition") is not None else None,
                int(r["kafka_offset"]) if r.get("kafka_offset") is not None else None,
            ))

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(query, prepared_records)

    async def insert_cvd_batch(self, records: list[dict[str, Any]]) -> None:
        """Batch insert CVD records into TimescaleDB."""
        if not records:
            return

        await self.connect()
        assert self.pool is not None

        query = """
            INSERT INTO historical_cvd (
                timestamp, venue, symbol, spot_price, perp_price, basis, basis_z,
                macro_spot_cvd_delta, macro_perp_cvd_delta, 
                micro_spot_cvd_delta, micro_perp_cvd_delta, micro_slippage, slippage_zscore,
                kafka_partition, kafka_offset
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ON CONFLICT (timestamp, kafka_partition, kafka_offset) DO NOTHING
        """

        prepared_records = []
        for r in records:
            ts_val = (
                r.get("ts_sec")
                if r.get("ts_sec") is not None
                else (r.get("timestamp") if r.get("timestamp") is not None else time.time())
            )
            dt = datetime.fromtimestamp(ts_val, tz=timezone.utc)
            
            prepared_records.append((
                dt,
                str(r.get("venue") or "unknown").lower(),
                str(r.get("symbol") or "UNKNOWN").upper(),
                float(r["spot_price"]) if r.get("spot_price") is not None else None,
                float(r["perp_price"]) if r.get("perp_price") is not None else None,
                float(r["basis"]) if r.get("basis") is not None else None,
                float(r["basis_z"]) if r.get("basis_z") is not None else None,
                float(r["macro_spot_cvd_delta"]) if r.get("macro_spot_cvd_delta") is not None else None,
                float(r["macro_perp_cvd_delta"]) if r.get("macro_perp_cvd_delta") is not None else None,
                float(r["micro_spot_cvd_delta"]) if r.get("micro_spot_cvd_delta") is not None else None,
                float(r["micro_perp_cvd_delta"]) if r.get("micro_perp_cvd_delta") is not None else None,
                float(r["micro_slippage"]) if r.get("micro_slippage") is not None else None,
                float(r["slippage_zscore"]) if r.get("slippage_zscore") is not None else None,
                int(r["kafka_partition"]) if r.get("kafka_partition") is not None else None,
                int(r["kafka_offset"]) if r.get("kafka_offset") is not None else None,
            ))

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(query, prepared_records)

    @staticmethod
    def _serialize_rows(rows: list[Any]) -> list[dict[str, Any]]:
        """Convert asyncpg Record rows to JSON-serializable dicts."""
        serialized: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            ts = item.get("timestamp")
            if isinstance(ts, datetime):
                item["timestamp"] = ts.astimezone(timezone.utc).isoformat()
            serialized.append(item)
        return serialized

    async def healthcheck(self) -> bool:
        """Return True if TimescaleDB/PostgreSQL is reachable."""
        try:
            await self.connect()
            assert self.pool is not None
            async with self.pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            return True
        except Exception as exc:  # noqa: BLE001
            log.warning("postgres_healthcheck_failed", extra={"err": str(exc)})
            return False

    async def _fetch_recent_by_symbol(
        self,
        table: str,
        columns: str,
        symbol: str,
        venue: str | None = None,
        extra_clauses: list[tuple[str, Any]] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Run a parameterized newest-first query filtered by symbol and optional criteria."""
        await self.connect()
        assert self.pool is not None

        params: list[Any] = [symbol.strip().upper()]
        clauses = ["symbol = $1"]
        if venue:
            params.append(venue.strip().lower())
            clauses.append(f"venue = ${len(params)}")
        for expr_template, value in extra_clauses or []:
            params.append(value)
            clauses.append(expr_template.format(idx=len(params)))
        params.append(limit)

        query = f"""
            SELECT {columns}
            FROM {table}
            WHERE {' AND '.join(clauses)}
            ORDER BY timestamp DESC
            LIMIT ${len(params)}
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(query, *params)
        return self._serialize_rows(rows)

    async def get_recent_open_interest(
        self,
        symbol: str,
        venue: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Fetch recent Open Interest records ordered newest-first."""
        cols = (
            "timestamp, venue, symbol, market_type, open_interest, "
            "open_interest_usd, oi_delta_usd, oi_delta_pct, mark_price, "
            "ts_exchange_ms, source"
        )
        return await self._fetch_recent_by_symbol(
            table="historical_open_interest",
            columns=cols,
            symbol=symbol,
            venue=venue,
            limit=limit,
        )

    async def get_recent_liquidations(
        self,
        symbol: str,
        venue: str | None = None,
        min_notional_usd: float | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Fetch recent Liquidation events ordered newest-first."""
        cols = (
            "timestamp, venue, symbol, side, liquidated_side, price, "
            "notional_usd, amount_usdt, ts_exchange_ms"
        )
        extra: list[tuple[str, Any]] = []
        if min_notional_usd is not None:
            extra.append(("notional_usd >= ${idx}", min_notional_usd))
        return await self._fetch_recent_by_symbol(
            table="historical_liquidations",
            columns=cols,
            symbol=symbol,
            venue=venue,
            extra_clauses=extra,
            limit=limit,
        )
