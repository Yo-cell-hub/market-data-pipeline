"""Unit tests for the FastAPI market data query & health service."""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from ai_whale_detector.api.app import app, get_db_store, get_redis_client


class FakeDBStore:
    """In-memory stub for PostgresStateStore."""

    def __init__(self, *, healthy: bool = True, raise_on_query: bool = False) -> None:
        self.healthy = healthy
        self.raise_on_query = raise_on_query
        self.last_oi_call: dict[str, Any] | None = None
        self.last_liq_call: dict[str, Any] | None = None

    async def healthcheck(self) -> bool:
        return self.healthy

    async def get_recent_open_interest(
        self,
        symbol: str,
        venue: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        if self.raise_on_query:
            raise RuntimeError("db down")
        self.last_oi_call = {"symbol": symbol, "venue": venue, "limit": limit}
        rows = [
            {
                "timestamp": "2026-12-18T00:00:00+00:00",
                "venue": "binance",
                "symbol": symbol,
                "market_type": "perp",
                "open_interest": 85000.0,
                "open_interest_usd": 8_500_000_000.0,
                "oi_delta_usd": 1_200_000.0,
                "oi_delta_pct": 0.014,
                "mark_price": 100_000.0,
                "ts_exchange_ms": 1797552000000,
                "source": "rest",
            },
            {
                "timestamp": "2026-12-18T00:00:00+00:00",
                "venue": "bybit",
                "symbol": symbol,
                "market_type": "linear",
                "open_interest": 42000.0,
                "open_interest_usd": 4_200_000_000.0,
                "oi_delta_usd": -500_000.0,
                "oi_delta_pct": -0.012,
                "mark_price": 100_010.0,
                "ts_exchange_ms": 1797552000000,
                "source": "ws",
            },
        ]
        if venue:
            rows = [r for r in rows if r["venue"] == venue.lower()]
        return rows[:limit]

    async def get_recent_liquidations(
        self,
        symbol: str,
        venue: str | None = None,
        min_notional_usd: float | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        if self.raise_on_query:
            raise RuntimeError("db down")
        self.last_liq_call = {
            "symbol": symbol,
            "venue": venue,
            "min_notional_usd": min_notional_usd,
            "limit": limit,
        }
        rows = [
            {
                "timestamp": "2026-12-18T00:00:01+00:00",
                "venue": "binance",
                "symbol": symbol,
                "side": "SELL",
                "liquidated_side": "LONG",
                "price": 99_500.0,
                "notional_usd": 250_000.0,
                "amount_usdt": 250_000.0,
                "ts_exchange_ms": 1797552001000,
            },
            {
                "timestamp": "2026-12-18T00:00:02+00:00",
                "venue": "bybit",
                "symbol": symbol,
                "side": "BUY",
                "liquidated_side": "SHORT",
                "price": 100_200.0,
                "notional_usd": 25_000.0,
                "amount_usdt": 25_000.0,
                "ts_exchange_ms": 1797552002000,
            },
        ]
        if venue:
            rows = [r for r in rows if r["venue"] == venue.lower()]
        if min_notional_usd is not None:
            rows = [r for r in rows if r["notional_usd"] >= min_notional_usd]
        return rows[:limit]


class FakeRedis:
    """In-memory stub for async Redis client."""

    def __init__(self, *, healthy: bool = True, raise_on_keys: bool = False) -> None:
        self.healthy = healthy
        self.raise_on_keys = raise_on_keys
        self._store: dict[str, str] = {
            "state:funding:stats:binance:BTCUSDT": json.dumps({"rate": 0.0001, "z": 0.45}),
            "state:funding:stats:bybit:SOLUSDT": json.dumps({"rate": -0.0002, "z": -1.10}),
        }

    async def ping(self) -> bool:
        if not self.healthy:
            raise ConnectionError("redis unreachable")
        return True

    async def keys(self, pattern: str) -> list[str]:
        if self.raise_on_keys:
            raise ConnectionError("redis unreachable")
        return list(self._store.keys())

    async def mget(self, keys: list[str]) -> list[str | None]:
        return [self._store.get(k) for k in keys]


@pytest.fixture()
def client_factory():
    created: list[TestClient] = []

    def _make(db: FakeDBStore | None = None, redis: FakeRedis | None = None) -> TestClient:
        fake_db = db or FakeDBStore()
        fake_redis = redis or FakeRedis()
        app.dependency_overrides[get_db_store] = lambda: fake_db
        app.dependency_overrides[get_redis_client] = lambda: fake_redis
        client = TestClient(app)
        created.append(client)
        return client

    yield _make
    app.dependency_overrides.clear()


def test_health_ok(client_factory) -> None:
    client = client_factory(FakeDBStore(healthy=True), FakeRedis(healthy=True))
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "postgres": True, "redis": True}


def test_health_degraded(client_factory) -> None:
    client = client_factory(FakeDBStore(healthy=True), FakeRedis(healthy=False))
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "degraded", "postgres": True, "redis": False}


def test_list_symbols(client_factory) -> None:
    client = client_factory()
    resp = client.get("/api/v1/symbols")
    assert resp.status_code == 200
    data = resp.json()
    assert "binance" in data["venues"]
    assert "BTCUSDT" in data["venues"]["binance"]


def test_funding_snapshot_all_and_filtered(client_factory) -> None:
    client = client_factory()
    resp_all = client.get("/api/v1/funding/snapshot")
    assert resp_all.status_code == 200
    assert resp_all.json()["venues"]["binance"]["BTCUSDT"]["rate"] == 0.0001
    assert "bybit" in resp_all.json()["venues"]

    resp_filtered = client.get("/api/v1/funding/snapshot", params={"venue": "bybit", "symbol": "solusdt.p"})
    assert resp_filtered.status_code == 200
    assert resp_filtered.json() == {
        "venues": {"bybit": {"SOLUSDT": {"rate": -0.0002, "z": -1.1}}}
    }


def test_funding_snapshot_redis_error(client_factory) -> None:
    client = client_factory(redis=FakeRedis(raise_on_keys=True))
    resp = client.get("/api/v1/funding/snapshot")
    assert resp.status_code == 503


def test_open_interest_query_and_validation(client_factory) -> None:
    fake_db = FakeDBStore()
    client = client_factory(db=fake_db)

    resp = client.get("/api/v1/open-interest/btcusdt.p", params={"venue": "binance", "limit": 10})
    assert resp.status_code == 200
    body = resp.json()
    assert body["symbol"] == "BTCUSDT"
    assert body["count"] == 1
    assert body["records"][0]["venue"] == "binance"
    assert fake_db.last_oi_call == {"symbol": "BTCUSDT", "venue": "binance", "limit": 10}

    assert client.get("/api/v1/open-interest/BTCUSDT", params={"limit": 0}).status_code == 422
    assert client.get("/api/v1/open-interest/BTCUSDT", params={"limit": 999}).status_code == 422


def test_liquidations_query_filters_and_errors(client_factory) -> None:
    fake_db = FakeDBStore()
    client = client_factory(db=fake_db)

    resp = client.get("/api/v1/liquidations/SOLUSDT", params={"min_notional_usd": 100000})
    assert resp.status_code == 200
    body = resp.json()
    assert body["symbol"] == "SOLUSDT"
    assert body["count"] == 1
    assert body["records"][0]["notional_usd"] == 250_000.0

    resp_empty = client.get("/api/v1/liquidations/SOLUSDT", params={"min_notional_usd": 1_000_000})
    assert resp_empty.status_code == 200
    assert resp_empty.json()["count"] == 0

    client_err = client_factory(db=FakeDBStore(raise_on_query=True))
    assert client_err.get("/api/v1/liquidations/BTCUSDT").status_code == 503
