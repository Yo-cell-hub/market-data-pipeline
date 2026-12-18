"""FastAPI query and health endpoints for archived TimescaleDB & live Redis state."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from pydantic import BaseModel, Field
from redis.asyncio import Redis

from ai_whale_detector.feeds.exchange import EXCHANGES
from ai_whale_detector.state.postgres_state import PostgresStateStore
from core.logger_setup import get_logger

log = get_logger("market.api")


# ---------------------------------------------------------------------------
# Response schemas
# ---------------------------------------------------------------------------


class HealthResponse(BaseModel):
    status: str
    postgres: bool
    redis: bool


class SymbolsResponse(BaseModel):
    venues: dict[str, list[str]]


class FundingSnapshotResponse(BaseModel):
    venues: dict[str, dict[str, Any]]


class OpenInterestRecord(BaseModel):
    timestamp: str
    venue: str
    symbol: str
    market_type: str | None = None
    open_interest: float | None = None
    open_interest_usd: float | None = None
    oi_delta_usd: float | None = None
    oi_delta_pct: float | None = None
    mark_price: float | None = None
    ts_exchange_ms: int | None = None
    source: str | None = None


class OpenInterestResponse(BaseModel):
    symbol: str
    count: int
    records: list[OpenInterestRecord] = Field(default_factory=list)


class LiquidationRecord(BaseModel):
    timestamp: str
    venue: str
    symbol: str
    side: str | None = None
    liquidated_side: str | None = None
    price: float | None = None
    notional_usd: float | None = None
    amount_usdt: float | None = None
    ts_exchange_ms: int | None = None


class LiquidationsResponse(BaseModel):
    symbol: str
    count: int
    records: list[LiquidationRecord] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# App lifecycle & dependencies
# ---------------------------------------------------------------------------


def _normalize_symbol_param(symbol: str) -> str:
    return symbol.strip().upper().removesuffix(".P")


@asynccontextmanager
async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
    """Initialize PostgresStateStore and Redis client on startup and close cleanly."""
    db_store = PostgresStateStore()
    redis_url = os.getenv("REDIS_URL", "redis://redis:6379/0")
    redis_client = Redis.from_url(redis_url, decode_responses=True)

    app_instance.state.db_store = db_store
    app_instance.state.redis_client = redis_client

    try:
        await db_store.connect()
    except Exception as exc:  # noqa: BLE001
        log.warning("api_startup_postgres_unavailable", extra={"err": str(exc)})

    try:
        yield
    finally:
        await db_store.aclose()
        try:
            await redis_client.aclose()
        except Exception as exc:  # noqa: BLE001
            log.warning("api_shutdown_redis_close_failed", extra={"err": str(exc)})


def get_db_store(request: Request) -> PostgresStateStore:
    return request.app.state.db_store


def get_redis_client(request: Request) -> Redis:
    return request.app.state.redis_client


app = FastAPI(
    title="Market Data Pipeline API",
    description="Read-only query and health API for live Redis funding snapshots and TimescaleDB historical records.",
    version="0.1.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@app.get("/health", response_model=HealthResponse, tags=["system"])
async def health(
    db: PostgresStateStore = Depends(get_db_store),
    redis: Redis = Depends(get_redis_client),
) -> HealthResponse:
    """Verify PostgreSQL/TimescaleDB and Redis connectivity."""
    pg_ok = await db.healthcheck()
    redis_ok = False
    try:
        redis_ok = bool(await redis.ping())
    except Exception as exc:  # noqa: BLE001
        log.warning("redis_healthcheck_failed", extra={"err": str(exc)})

    return HealthResponse(
        status="ok" if (pg_ok and redis_ok) else "degraded",
        postgres=pg_ok,
        redis=redis_ok,
    )


@app.get("/api/v1/symbols", response_model=SymbolsResponse, tags=["metadata"])
async def list_symbols() -> SymbolsResponse:
    """Return configured exchanges and canonical trading symbols."""
    venues_map: dict[str, list[str]] = {}
    for venue, cfg in EXCHANGES.items():
        syms = sorted({_normalize_symbol_param(s) for s in cfg.get("symbols", {}).keys()})
        venues_map[venue] = syms
    return SymbolsResponse(venues=venues_map)


@app.get("/api/v1/funding/snapshot", response_model=FundingSnapshotResponse, tags=["market-data"])
async def funding_snapshot(
    venue: str | None = Query(None, description="Optional venue filter (e.g., binance, bybit, hyperliquid)"),
    symbol: str | None = Query(None, description="Optional symbol filter (e.g., BTCUSDT)"),
    redis: Redis = Depends(get_redis_client),
) -> FundingSnapshotResponse:
    """Fetch latest funding rate statistics from Redis."""
    norm_venue = venue.strip().lower() if venue else None
    norm_symbol = _normalize_symbol_param(symbol) if symbol else None

    try:
        keys = await redis.keys("state:funding:stats:*:*")
        values = await redis.mget(keys) if keys else []
    except Exception as exc:  # noqa: BLE001
        log.error("funding_snapshot_redis_error", extra={"err": str(exc)})
        raise HTTPException(status_code=503, detail="Redis unavailable") from exc

    results: dict[str, dict[str, Any]] = {}
    for key, raw_val in zip(keys, values):
        if not raw_val:
            continue
        parts = key.split(":")
        if len(parts) < 5:
            continue
        k_venue = parts[3].lower()
        k_symbol = parts[4].upper()
        if norm_venue and k_venue != norm_venue:
            continue
        if norm_symbol and _normalize_symbol_param(k_symbol) != norm_symbol:
            continue
        results.setdefault(k_venue, {})[k_symbol] = json.loads(raw_val)

    return FundingSnapshotResponse(venues=results)


@app.get("/api/v1/open-interest/{symbol}", response_model=OpenInterestResponse, tags=["market-data"])
async def get_open_interest(
    symbol: str,
    venue: str | None = Query(None, description="Optional venue filter"),
    limit: int = Query(50, ge=1, le=500, description="Maximum rows to return"),
    db: PostgresStateStore = Depends(get_db_store),
) -> OpenInterestResponse:
    """Query recent Open Interest records from TimescaleDB."""
    norm_symbol = _normalize_symbol_param(symbol)
    try:
        rows = await db.get_recent_open_interest(symbol=norm_symbol, venue=venue, limit=limit)
    except Exception as exc:  # noqa: BLE001
        log.error("open_interest_query_failed", extra={"symbol": norm_symbol, "err": str(exc)})
        raise HTTPException(status_code=503, detail="Database unavailable") from exc

    return OpenInterestResponse(
        symbol=norm_symbol,
        count=len(rows),
        records=[OpenInterestRecord(**row) for row in rows],
    )


@app.get("/api/v1/liquidations/{symbol}", response_model=LiquidationsResponse, tags=["market-data"])
async def get_liquidations(
    symbol: str,
    venue: str | None = Query(None, description="Optional venue filter"),
    min_notional_usd: float | None = Query(None, ge=0, description="Minimum notional USD filter"),
    limit: int = Query(50, ge=1, le=500, description="Maximum rows to return"),
    db: PostgresStateStore = Depends(get_db_store),
) -> LiquidationsResponse:
    """Query recent Liquidation events from TimescaleDB."""
    norm_symbol = _normalize_symbol_param(symbol)
    try:
        rows = await db.get_recent_liquidations(
            symbol=norm_symbol,
            venue=venue,
            min_notional_usd=min_notional_usd,
            limit=limit,
        )
    except Exception as exc:  # noqa: BLE001
        log.error("liquidations_query_failed", extra={"symbol": norm_symbol, "err": str(exc)})
        raise HTTPException(status_code=503, detail="Database unavailable") from exc

    return LiquidationsResponse(
        symbol=norm_symbol,
        count=len(rows),
        records=[LiquidationRecord(**row) for row in rows],
    )
