#!/usr/bin/env python3
"""
Automated Data-Quality & Feed-Staleness Monitor for TimescaleDB.

Periodically verifies:
  1. OI freshness per expected (venue, symbol)
  2. CVD/Basis freshness per expected (venue, symbol)
  3. Liquidation feed liveness per expected venue
  4. Domain validity (non-positive prices/notionals, future clock skew)

Sends deduplicated, cooldown-aware alerts (and recoveries) to the n8n webhook.
"""

from __future__ import annotations

import asyncio
import os
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

import aiohttp

from ai_whale_detector.kafka.helpers import install_signal_handlers
from ai_whale_detector.state.postgres_state import PostgresStateStore
from core.logger_setup import get_logger

log = get_logger("monitoring.data_quality")


@dataclass(frozen=True, slots=True)
class DataQualityIssue:
    """Represents a single freshness or data-validity anomaly."""

    check: str
    severity: str
    key: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class AlertCooldownTracker:
    """Suppresses repeated alert spam while surfacing new issues and recoveries."""

    def __init__(self, cooldown_s: float = 900.0) -> None:
        self.cooldown_s = cooldown_s
        self.last_alert_ts: dict[str, float] = {}
        self.active_keys: set[str] = set()

    def filter_to_notify(
        self,
        issues: list[DataQualityIssue],
        now: float,
    ) -> tuple[list[DataQualityIssue], list[str]]:
        current_keys = {issue.key for issue in issues}
        issues_to_send: list[DataQualityIssue] = []

        for issue in issues:
            last_ts = self.last_alert_ts.get(issue.key)
            if last_ts is None or (now - last_ts) >= self.cooldown_s:
                issues_to_send.append(issue)
                self.last_alert_ts[issue.key] = now

        recovered_keys = sorted(self.active_keys - current_keys)
        for key in recovered_keys:
            self.last_alert_ts.pop(key, None)

        self.active_keys = current_keys
        return issues_to_send, recovered_keys


def _age_seconds(latest_ts: datetime | None, now: float) -> float | None:
    if latest_ts is None:
        return None
    if latest_ts.tzinfo is None:
        latest_ts = latest_ts.replace(tzinfo=timezone.utc)
    return max(0.0, now - latest_ts.timestamp())


class DataQualityChecker:
    """Runs freshness and validity checks against TimescaleDB hypertables."""

    def __init__(
        self,
        expected_venues: list[str],
        expected_symbols: list[str],
        *,
        oi_stale_s: float = 180.0,
        cvd_stale_s: float = 600.0,
        liq_stale_s: float = 1800.0,
        lookback_minutes: int = 15,
        future_skew_s: float = 60.0,
    ) -> None:
        self.expected_venues = [v.strip().lower() for v in expected_venues if v.strip()]
        self.expected_symbols = [s.strip().upper().removesuffix(".P") for s in expected_symbols if s.strip()]
        self.oi_stale_s = oi_stale_s
        self.cvd_stale_s = cvd_stale_s
        self.liq_stale_s = liq_stale_s
        self.lookback_minutes = lookback_minutes
        self.future_skew_s = future_skew_s

    async def _check_pair_freshness(
        self,
        conn: Any,
        *,
        table: str,
        check_name: str,
        stale_s: float,
        now: float,
    ) -> list[DataQualityIssue]:
        rows = await conn.fetch(
            f"SELECT venue, symbol, MAX(timestamp) AS latest_ts FROM {table} GROUP BY venue, symbol;"
        )
        seen: dict[tuple[str, str], datetime | None] = {
            (str(r["venue"]).lower(), str(r["symbol"]).upper()): r["latest_ts"]
            for r in rows
        }

        issues: list[DataQualityIssue] = []
        for venue in self.expected_venues:
            for symbol in self.expected_symbols:
                latest_ts = seen.get((venue, symbol))
                age = _age_seconds(latest_ts, now)
                key = f"{check_name}:{venue}:{symbol}"
                if age is None:
                    issues.append(DataQualityIssue(
                        check=check_name,
                        severity="CRITICAL",
                        key=key,
                        message=f"No rows found in {table} for {venue}:{symbol}",
                        details={"venue": venue, "symbol": symbol, "table": table, "age_s": None},
                    ))
                elif age > stale_s:
                    issues.append(DataQualityIssue(
                        check=check_name,
                        severity="WARNING",
                        key=key,
                        message=f"{table} stale for {venue}:{symbol} ({age:.0f}s > {stale_s:.0f}s)",
                        details={
                            "venue": venue,
                            "symbol": symbol,
                            "table": table,
                            "age_s": round(age, 1),
                            "threshold_s": stale_s,
                        },
                    ))
        return issues

    async def _check_venue_freshness(
        self,
        conn: Any,
        *,
        table: str,
        check_name: str,
        stale_s: float,
        now: float,
    ) -> list[DataQualityIssue]:
        rows = await conn.fetch(
            f"SELECT venue, MAX(timestamp) AS latest_ts FROM {table} GROUP BY venue;"
        )
        seen: dict[str, datetime | None] = {
            str(r["venue"]).lower(): r["latest_ts"]
            for r in rows
        }

        issues: list[DataQualityIssue] = []
        for venue in self.expected_venues:
            latest_ts = seen.get(venue)
            age = _age_seconds(latest_ts, now)
            key = f"{check_name}:{venue}"
            if age is None:
                issues.append(DataQualityIssue(
                    check=check_name,
                    severity="CRITICAL",
                    key=key,
                    message=f"No rows found in {table} for venue {venue}",
                    details={"venue": venue, "table": table, "age_s": None},
                ))
            elif age > stale_s:
                issues.append(DataQualityIssue(
                    check=check_name,
                    severity="WARNING",
                    key=key,
                    message=f"{table} stale for venue {venue} ({age:.0f}s > {stale_s:.0f}s)",
                    details={
                        "venue": venue,
                        "table": table,
                        "age_s": round(age, 1),
                        "threshold_s": stale_s,
                    },
                ))
        return issues

    async def _check_validity(self, conn: Any) -> list[DataQualityIssue]:
        checks = (
            (
                "historical_open_interest",
                "oi_validity",
                "open_interest_usd <= 0 OR mark_price <= 0",
            ),
            (
                "historical_liquidations",
                "liq_validity",
                "notional_usd <= 0 OR price <= 0",
            ),
            (
                "historical_cvd",
                "cvd_validity",
                "spot_price < 0 OR perp_price < 0",
            ),
        )

        issues: list[DataQualityIssue] = []
        for table, check_name, predicate in checks:
            query = f"""
                SELECT COUNT(*) AS invalid_count
                FROM {table}
                WHERE timestamp >= NOW() - ($1 * INTERVAL '1 minute')
                  AND (
                    {predicate}
                    OR timestamp > NOW() + ($2 * INTERVAL '1 second')
                  );
            """
            count = int(await conn.fetchval(query, self.lookback_minutes, self.future_skew_s) or 0)
            if count > 0:
                issues.append(DataQualityIssue(
                    check=check_name,
                    severity="CRITICAL",
                    key=f"{check_name}:{table}",
                    message=f"Detected {count} invalid row(s) in {table} over last {self.lookback_minutes}m",
                    details={"table": table, "invalid_count": count, "lookback_minutes": self.lookback_minutes},
                ))
        return issues

    async def run_checks(self, pool: Any, now: float | None = None) -> list[DataQualityIssue]:
        current_ts = time.time() if now is None else now
        issues: list[DataQualityIssue] = []
        async with pool.acquire() as conn:
            issues.extend(await self._check_pair_freshness(
                conn,
                table="historical_open_interest",
                check_name="oi_freshness",
                stale_s=self.oi_stale_s,
                now=current_ts,
            ))
            issues.extend(await self._check_pair_freshness(
                conn,
                table="historical_cvd",
                check_name="cvd_freshness",
                stale_s=self.cvd_stale_s,
                now=current_ts,
            ))
            issues.extend(await self._check_venue_freshness(
                conn,
                table="historical_liquidations",
                check_name="liq_freshness",
                stale_s=self.liq_stale_s,
                now=current_ts,
            ))
            issues.extend(await self._check_validity(conn))
        return issues


async def send_dq_alert(
    http_session: aiohttp.ClientSession,
    webhook_url: str,
    issues: list[DataQualityIssue],
    recovered_keys: list[str],
) -> None:
    """Send alert payload compatible with the existing n8n alert webhook format."""
    if not issues and not recovered_keys:
        return

    status = "degraded" if issues else "recovered"
    lines: list[str] = []
    if issues:
        lines.append(f"{len(issues)} data-quality issue(s):")
        lines.extend(f"- [{i.severity}] {i.message}" for i in issues)
    if recovered_keys:
        lines.append(f"Recovered: {', '.join(recovered_keys)}")

    payload = {
        "container": "data-quality-monitor",
        "status": status,
        "exit_code": "1" if issues else "0",
        "summary": "\n".join(lines),
        "issues": [i.to_dict() for i in issues],
        "recovered": recovered_keys,
    }

    for attempt in range(1, 4):
        try:
            async with http_session.post(webhook_url, json=payload, timeout=5) as resp:
                if resp.status == 200:
                    log.info("dq_alert_sent", extra={"status": status, "issues": len(issues), "recovered": len(recovered_keys)})
                    return
                log.warning("dq_alert_failed_status", extra={"http_status": resp.status, "attempt": attempt})
        except Exception as exc:  # noqa: BLE001
            log.warning("dq_alert_send_error", extra={"err": str(exc), "attempt": attempt})
        await asyncio.sleep(2)


def _csv_env(name: str, default: str) -> list[str]:
    raw = os.getenv(name, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


async def main() -> None:
    check_interval_s = float(os.getenv("DQ_CHECK_INTERVAL_S", "60"))
    oi_stale_s = float(os.getenv("DQ_OI_STALE_S", "180"))
    cvd_stale_s = float(os.getenv("DQ_CVD_STALE_S", "600"))
    liq_stale_s = float(os.getenv("DQ_LIQ_STALE_S", "1800"))
    cooldown_s = float(os.getenv("DQ_ALERT_COOLDOWN_S", "900"))
    lookback_minutes = int(os.getenv("DQ_LOOKBACK_MINUTES", "15"))

    venues = _csv_env("DQ_VENUES", "binance,bybit")
    symbols_raw = os.getenv("DQ_SYMBOLS") or os.getenv("REF_SYMBOLS") or os.getenv("TRADE_SYMBOLS") or "BTCUSDT,SOLUSDT,LINKUSDT,SUIUSDT,PUMPUSDT"
    symbols = [s.strip().upper().removesuffix(".P") for s in symbols_raw.split(",") if s.strip()]
    webhook_url = os.getenv("DQ_WEBHOOK_URL") or os.getenv("N8N_DQ_WEBHOOK_URL") or os.getenv("N8N_WEBHOOK_URL", "http://n8n:5678/webhook/docker-alerts")

    db_store = PostgresStateStore()
    await db_store.connect()
    assert db_store.pool is not None

    checker = DataQualityChecker(
        expected_venues=venues,
        expected_symbols=symbols,
        oi_stale_s=oi_stale_s,
        cvd_stale_s=cvd_stale_s,
        liq_stale_s=liq_stale_s,
        lookback_minutes=lookback_minutes,
    )
    tracker = AlertCooldownTracker(cooldown_s=cooldown_s)

    stop_event = asyncio.Event()
    install_signal_handlers(stop_event)

    log.info(
        "dq_monitor_started",
        extra={
            "venues": checker.expected_venues,
            "symbols": checker.expected_symbols,
            "check_interval_s": check_interval_s,
            "cooldown_s": cooldown_s,
        },
    )

    try:
        async with aiohttp.ClientSession() as http_session:
            while not stop_event.is_set():
                try:
                    issues = await checker.run_checks(db_store.pool)
                    to_send, recovered = tracker.filter_to_notify(issues, time.time())
                    if to_send or recovered:
                        log.warning(
                            "dq_check_state_change",
                            extra={"issues_to_send": len(to_send), "recovered": len(recovered)},
                        )
                        await send_dq_alert(http_session, webhook_url, to_send, recovered)
                except Exception as exc:  # noqa: BLE001
                    log.error("dq_check_error", extra={"err": str(exc)})

                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=check_interval_s)
                except asyncio.TimeoutError:
                    pass
    finally:
        await db_store.aclose()
        log.info("dq_monitor_stopped")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
