"""
Typed Kafka message contracts and DLQ envelope for archived market data streams.

Uses Python standard library dataclasses so no extra runtime dependencies are needed.
"""

from __future__ import annotations

import json
import math
import time
from dataclasses import asdict, dataclass
from typing import Any, Callable

MAX_DLQ_RAW_CHARS = 8192


class SchemaValidationError(ValueError):
    """Raised when an incoming Kafka payload violates a stream contract."""

    def __init__(self, reason: str, *, field: str | None = None) -> None:
        self.reason = reason
        self.field = field
        msg = f"{field}: {reason}" if field else reason
        super().__init__(msg)


def _req_str(
    payload: dict[str, Any],
    key: str,
    *,
    transform: Callable[[str], str] | None = None,
) -> str:
    raw = payload.get(key)
    if not isinstance(raw, str):
        raise SchemaValidationError("must be a non-empty string", field=key)
    val = raw.strip()
    if not val:
        raise SchemaValidationError("must not be empty", field=key)
    return transform(val) if transform else val


def _opt_str(
    payload: dict[str, Any],
    key: str,
    *,
    transform: Callable[[str], str] | None = None,
) -> str | None:
    raw = payload.get(key)
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise SchemaValidationError("must be a string or null", field=key)
    val = raw.strip()
    if not val:
        return None
    return transform(val) if transform else val


def _finite_float(val: Any, field: str) -> float:
    if isinstance(val, bool) or val is None:
        raise SchemaValidationError("must be a finite number", field=field)
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise SchemaValidationError(f"invalid float {val!r}", field=field) from exc
    if not math.isfinite(num):
        raise SchemaValidationError(f"non-finite float {val!r}", field=field)
    return num


def _opt_float(payload: dict[str, Any], key: str) -> float | None:
    raw = payload.get(key)
    if raw is None:
        return None
    return _finite_float(raw, key)


def _opt_int(payload: dict[str, Any], key: str) -> int | None:
    raw = payload.get(key)
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise SchemaValidationError("must be an integer or null", field=key)
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise SchemaValidationError(f"invalid integer {raw!r}", field=key) from exc


def _resolve_timestamp(
    payload: dict[str, Any],
    *,
    keys: tuple[str, ...],
    fallback_ts: float | None,
) -> float:
    for key in keys:
        raw = payload.get(key)
        if raw is not None:
            ts = _finite_float(raw, key)
            if ts <= 0:
                raise SchemaValidationError("timestamp must be > 0", field=key)
            return ts
    if fallback_ts is not None:
        ts = _finite_float(fallback_ts, "timestamp")
        if ts <= 0:
            raise SchemaValidationError("fallback timestamp must be > 0", field="timestamp")
        return ts
    return time.time()


@dataclass(frozen=True, slots=True)
class OpenInterestRecord:
    """Canonical schema for `ref.open_interest` archived rows."""

    timestamp: float
    venue: str
    symbol: str
    market_type: str | None = None
    open_interest: float | None = None
    open_interest_usd: float | None = None
    oi_delta_usd: float | None = None
    oi_delta_pct: float | None = None
    mark_price: float | None = None
    ts_exchange_ms: int | None = None
    source: str = "rest"
    kafka_partition: int | None = None
    kafka_offset: int | None = None

    @classmethod
    def from_payload(
        cls,
        payload: dict[str, Any],
        *,
        partition: int | None = None,
        offset: int | None = None,
        fallback_ts: float | None = None,
    ) -> OpenInterestRecord:
        if not isinstance(payload, dict):
            raise SchemaValidationError("payload must be a JSON object")

        ts = _resolve_timestamp(payload, keys=("timestamp",), fallback_ts=fallback_ts)
        venue = _req_str(payload, "venue", transform=str.lower)
        symbol = _req_str(payload, "symbol", transform=str.upper)
        open_interest = _opt_float(payload, "open_interest")
        open_interest_usd = _opt_float(payload, "open_interest_usd")
        mark_price = _opt_float(payload, "mark_price")

        if open_interest is None and open_interest_usd is None:
            raise SchemaValidationError("at least one of open_interest or open_interest_usd is required", field="open_interest")
        if open_interest is not None and open_interest < 0:
            raise SchemaValidationError("must be >= 0", field="open_interest")
        if open_interest_usd is not None and open_interest_usd < 0:
            raise SchemaValidationError("must be >= 0", field="open_interest_usd")
        if mark_price is not None and mark_price <= 0:
            raise SchemaValidationError("must be > 0", field="mark_price")

        return cls(
            timestamp=ts,
            venue=venue,
            symbol=symbol,
            market_type=_opt_str(payload, "market_type"),
            open_interest=open_interest,
            open_interest_usd=open_interest_usd,
            oi_delta_usd=_opt_float(payload, "oi_delta_usd"),
            oi_delta_pct=_opt_float(payload, "oi_delta_pct"),
            mark_price=mark_price,
            ts_exchange_ms=_opt_int(payload, "ts_exchange_ms"),
            source=_opt_str(payload, "source") or "rest",
            kafka_partition=partition if partition is not None else _opt_int(payload, "kafka_partition"),
            kafka_offset=offset if offset is not None else _opt_int(payload, "kafka_offset"),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class LiquidationRecord:
    """Canonical schema for `liquidations.raw` archived rows."""

    timestamp: float
    venue: str
    symbol: str
    notional_usd: float
    amount_usdt: float
    side: str | None = None
    liquidated_side: str | None = None
    price: float | None = None
    ts_exchange_ms: int | None = None
    kafka_partition: int | None = None
    kafka_offset: int | None = None

    @classmethod
    def from_payload(
        cls,
        payload: dict[str, Any],
        *,
        partition: int | None = None,
        offset: int | None = None,
        fallback_ts: float | None = None,
    ) -> LiquidationRecord:
        if not isinstance(payload, dict):
            raise SchemaValidationError("payload must be a JSON object")

        ts = _resolve_timestamp(payload, keys=("timestamp",), fallback_ts=fallback_ts)
        venue = _req_str(payload, "venue", transform=str.lower)
        symbol = _req_str(payload, "symbol", transform=str.upper)

        raw_notional = None
        for key in ("notional_usd", "amount_usdt", "liq_usd"):
            if payload.get(key) is not None:
                raw_notional = _finite_float(payload[key], key)
                break
        if raw_notional is None:
            raise SchemaValidationError("one of notional_usd, amount_usdt, or liq_usd is required", field="notional_usd")
        if raw_notional <= 0:
            raise SchemaValidationError("must be > 0", field="notional_usd")

        raw_amount = _opt_float(payload, "amount_usdt")
        amount_usdt = raw_amount if raw_amount is not None else raw_notional
        if amount_usdt <= 0:
            raise SchemaValidationError("must be > 0", field="amount_usdt")

        price = _opt_float(payload, "price")
        if price is not None and price <= 0:
            raise SchemaValidationError("must be > 0", field="price")

        return cls(
            timestamp=ts,
            venue=venue,
            symbol=symbol,
            notional_usd=raw_notional,
            amount_usdt=amount_usdt,
            side=_opt_str(payload, "side", transform=str.lower),
            liquidated_side=_opt_str(payload, "liquidated_side", transform=str.lower),
            price=price,
            ts_exchange_ms=_opt_int(payload, "ts_exchange_ms"),
            kafka_partition=partition if partition is not None else _opt_int(payload, "kafka_partition"),
            kafka_offset=offset if offset is not None else _opt_int(payload, "kafka_offset"),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class CvdBasisRecord:
    """Canonical schema for `signals.basis_enriched` archived rows."""

    timestamp: float
    venue: str
    symbol: str
    spot_price: float | None = None
    perp_price: float | None = None
    basis: float | None = None
    basis_z: float | None = None
    macro_spot_cvd_delta: float | None = None
    macro_perp_cvd_delta: float | None = None
    micro_spot_cvd_delta: float | None = None
    micro_perp_cvd_delta: float | None = None
    micro_slippage: float | None = None
    slippage_zscore: float | None = None
    kafka_partition: int | None = None
    kafka_offset: int | None = None

    @classmethod
    def from_payload(
        cls,
        payload: dict[str, Any],
        *,
        partition: int | None = None,
        offset: int | None = None,
        fallback_ts: float | None = None,
    ) -> CvdBasisRecord:
        if not isinstance(payload, dict):
            raise SchemaValidationError("payload must be a JSON object")

        ts = _resolve_timestamp(payload, keys=("ts_sec", "timestamp"), fallback_ts=fallback_ts)
        venue = _req_str(payload, "venue", transform=str.lower)
        symbol = _req_str(payload, "symbol", transform=str.upper)

        spot_price = _opt_float(payload, "spot_price")
        perp_price = _opt_float(payload, "perp_price")
        if spot_price is not None and spot_price < 0:
            raise SchemaValidationError("must be >= 0", field="spot_price")
        if perp_price is not None and perp_price < 0:
            raise SchemaValidationError("must be >= 0", field="perp_price")

        return cls(
            timestamp=ts,
            venue=venue,
            symbol=symbol,
            spot_price=spot_price,
            perp_price=perp_price,
            basis=_opt_float(payload, "basis"),
            basis_z=_opt_float(payload, "basis_z"),
            macro_spot_cvd_delta=_opt_float(payload, "macro_spot_cvd_delta"),
            macro_perp_cvd_delta=_opt_float(payload, "macro_perp_cvd_delta"),
            micro_spot_cvd_delta=_opt_float(payload, "micro_spot_cvd_delta"),
            micro_perp_cvd_delta=_opt_float(payload, "micro_perp_cvd_delta"),
            micro_slippage=_opt_float(payload, "micro_slippage"),
            slippage_zscore=_opt_float(payload, "slippage_zscore"),
            kafka_partition=partition if partition is not None else _opt_int(payload, "kafka_partition"),
            kafka_offset=offset if offset is not None else _opt_int(payload, "kafka_offset"),
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        # Preserve `ts_sec` alongside `timestamp` for insert_cvd_batch compatibility
        data["ts_sec"] = self.timestamp
        return data


@dataclass(frozen=True, slots=True)
class DLQEnvelope:
    """Dead-letter envelope capturing invalid Kafka messages with diagnostic context."""

    failed_at: float
    source_topic: str
    partition: int | None
    offset: int | None
    error_type: str
    error_message: str
    raw_payload: str

    @classmethod
    def from_raw(
        cls,
        source_topic: str,
        raw_value: Any,
        exc: BaseException,
        *,
        partition: int | None = None,
        offset: int | None = None,
        max_raw_chars: int = MAX_DLQ_RAW_CHARS,
    ) -> DLQEnvelope:
        if isinstance(raw_value, (bytes, bytearray)):
            raw_text = bytes(raw_value).decode("utf-8", errors="replace")
        elif isinstance(raw_value, str):
            raw_text = raw_value
        else:
            try:
                raw_text = json.dumps(raw_value, default=str)
            except Exception:  # noqa: BLE001
                raw_text = repr(raw_value)

        if len(raw_text) > max_raw_chars:
            raw_text = raw_text[:max_raw_chars]

        return cls(
            failed_at=time.time(),
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            error_type=type(exc).__name__,
            error_message=str(exc),
            raw_payload=raw_text,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def validate_archiver_payload(
    stream: str,
    payload: dict[str, Any],
    *,
    partition: int | None = None,
    offset: int | None = None,
    fallback_ts: float | None = None,
) -> dict[str, Any]:
    """Validate and canonicalize an archiver payload for the given stream ('oi', 'liq', 'cvd')."""
    if stream == "oi":
        return OpenInterestRecord.from_payload(
            payload, partition=partition, offset=offset, fallback_ts=fallback_ts
        ).to_dict()
    if stream == "cvd":
        return CvdBasisRecord.from_payload(
            payload, partition=partition, offset=offset, fallback_ts=fallback_ts
        ).to_dict()
    if stream == "liq":
        return LiquidationRecord.from_payload(
            payload, partition=partition, offset=offset, fallback_ts=fallback_ts
        ).to_dict()
    raise SchemaValidationError(f"unknown stream {stream!r}", field="stream")
