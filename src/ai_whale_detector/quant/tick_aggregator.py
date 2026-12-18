#!/usr/bin/env python3
"""
quant/tick_aggregator.py — Downsamples raw ticks into interval snapshots.

The medium and slow W-Formation tiers should NOT evaluate every raw tick.
Instead, they receive aggregated snapshots at fixed intervals:
  - Medium tier: 60-second (1-min) bars
  - Slow tier:   300-second (5-min) bars

This prevents microstructural noise from polluting macro-timeframe pattern
detection, and ensures OFI samples represent true structural shifts rather
than high-frequency market-maker churn.

Key exports:
    AggregatedTrade  — OHLCV + CVD summary of one aggregation interval
    AggregatedBook   — Sampled order book snapshot at interval boundary
    TradeAggregator  — Accumulates raw trades into interval bars
    BookAggregator   — Samples latest book state at interval boundaries

All classes are pure dataclasses with no I/O.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import NamedTuple

__all__ = [
    "AggregatedTrade",
    "AggregatedBook",
    "TradeAggregator",
    "BookAggregator",
]


# ---------------------------------------------------------------------------
# Output types
# ---------------------------------------------------------------------------


class AggregatedTrade(NamedTuple):
    """Summary of one aggregation interval's trade activity."""
    timestamp: float        # End-of-interval timestamp
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    total_volume: float     # Total unsigned volume
    net_cvd_delta: float    # Sum of signed volume (buy - sell) over interval
    buy_volume: float       # Total taker-buy volume
    sell_volume: float      # Total taker-sell volume
    tick_count: int         # Number of raw ticks aggregated


class AggregatedBook(NamedTuple):
    """Sampled order book state at an interval boundary."""
    timestamp: float
    bids: list[tuple[float, float]]   # [(price, qty), ...] best bid first
    asks: list[tuple[float, float]]   # [(price, qty), ...] best ask first


# ---------------------------------------------------------------------------
# Trade Aggregator
# ---------------------------------------------------------------------------


@dataclass
class TradeAggregator:
    """
    Accumulates raw trade ticks over a fixed interval, then emits an
    AggregatedTrade bar when the interval completes.

    Usage:
        agg = TradeAggregator(interval_s=60.0)  # 1-min bars
        result = agg.update(price=42000.0, qty=1.5, is_taker_buy=True, ts=now)
        if result is not None:
            # A complete bar is ready — feed it to the medium/slow FSM
            fsm.on_trade(result.close_price, result.total_volume, ...)

    Attributes:
        interval_s: Duration of each aggregation window in seconds.
    """

    interval_s: float = 60.0

    # Internal accumulation state
    _interval_start: float = field(default=0.0, init=False, repr=False)
    _open: float = field(default=0.0, init=False, repr=False)
    _high: float = field(default=0.0, init=False, repr=False)
    _low: float = field(default=float("inf"), init=False, repr=False)
    _close: float = field(default=0.0, init=False, repr=False)
    _volume: float = field(default=0.0, init=False, repr=False)
    _cvd_delta: float = field(default=0.0, init=False, repr=False)
    _buy_vol: float = field(default=0.0, init=False, repr=False)
    _sell_vol: float = field(default=0.0, init=False, repr=False)
    _count: int = field(default=0, init=False, repr=False)
    _initialized: bool = field(default=False, init=False, repr=False)

    def update(
        self,
        price: float,
        qty: float,
        is_taker_buy: bool,
        timestamp: float,
    ) -> AggregatedTrade | None:
        """
        Ingest one raw trade tick.

        Returns an AggregatedTrade when the current interval completes,
        otherwise returns None.

        Args:
            price:        Trade price.
            qty:          Unsigned quantity.
            is_taker_buy: True if taker was buyer.
            timestamp:    Unix seconds.
        """
        p = float(price)
        q = abs(float(qty))
        if q <= 0.0:
            return None

        # Bootstrap: set interval start on first tick
        if not self._initialized:
            self._interval_start = timestamp
            self._open = p
            self._high = p
            self._low = p
            self._initialized = True

        result: AggregatedTrade | None = None

        # Check if current tick belongs to a new interval
        elapsed = timestamp - self._interval_start
        if elapsed >= self.interval_s and self._count > 0:
            # Emit the completed bar
            result = AggregatedTrade(
                timestamp=self._interval_start + self.interval_s,
                open_price=self._open,
                high_price=self._high,
                low_price=self._low,
                close_price=self._close,
                total_volume=self._volume,
                net_cvd_delta=self._cvd_delta,
                buy_volume=self._buy_vol,
                sell_volume=self._sell_vol,
                tick_count=self._count,
            )
            # Reset for new interval
            self._interval_start = timestamp
            self._open = p
            self._high = p
            self._low = p
            self._close = p
            self._volume = 0.0
            self._cvd_delta = 0.0
            self._buy_vol = 0.0
            self._sell_vol = 0.0
            self._count = 0

        # Accumulate current tick
        if p > self._high:
            self._high = p
        if p < self._low:
            self._low = p
        self._close = p
        self._volume += q
        signed = q if is_taker_buy else -q
        self._cvd_delta += signed
        if is_taker_buy:
            self._buy_vol += q
        else:
            self._sell_vol += q
        self._count += 1

        return result

    @property
    def pending_count(self) -> int:
        """Number of ticks accumulated in the current (incomplete) interval."""
        return self._count

    def reset(self) -> None:
        """Reset all internal state."""
        self._interval_start = 0.0
        self._open = 0.0
        self._high = 0.0
        self._low = float("inf")
        self._close = 0.0
        self._volume = 0.0
        self._cvd_delta = 0.0
        self._buy_vol = 0.0
        self._sell_vol = 0.0
        self._count = 0
        self._initialized = False


# ---------------------------------------------------------------------------
# Book Aggregator
# ---------------------------------------------------------------------------


@dataclass
class BookAggregator:
    """
    Samples the most recent order book state at fixed interval boundaries.

    Instead of forwarding every raw book update to the medium/slow FSM,
    this stores the latest snapshot and only emits it when the interval
    completes. This ensures OFI samples are spaced correctly:
      - Medium tier: one OFI sample per 60 seconds
      - Slow tier:   one OFI sample per 300 seconds

    Usage:
        agg = BookAggregator(interval_s=300.0)  # 5-min sampling
        result = agg.update(bids=bids, asks=asks, ts=now)
        if result is not None:
            fsm.on_book(result.bids, result.asks, result.timestamp)

    Attributes:
        interval_s: Duration between sampled book snapshots.
    """

    interval_s: float = 300.0

    _interval_start: float = field(default=0.0, init=False, repr=False)
    _latest_bids: list[tuple[float, float]] = field(default_factory=list, init=False, repr=False)
    _latest_asks: list[tuple[float, float]] = field(default_factory=list, init=False, repr=False)
    _initialized: bool = field(default=False, init=False, repr=False)
    _has_data: bool = field(default=False, init=False, repr=False)

    def update(
        self,
        bids: list[tuple[float, float]],
        asks: list[tuple[float, float]],
        timestamp: float,
    ) -> AggregatedBook | None:
        """
        Ingest one raw book update.

        Always stores the latest bids/asks. Returns an AggregatedBook
        only when the interval boundary is crossed.

        Args:
            bids: Top bid levels (best first).
            asks: Top ask levels (best first).
            timestamp: Unix seconds.
        """
        # Always store the latest state
        self._latest_bids = list(bids)
        self._latest_asks = list(asks)
        self._has_data = True

        if not self._initialized:
            self._interval_start = timestamp
            self._initialized = True
            return None

        result: AggregatedBook | None = None

        elapsed = timestamp - self._interval_start
        if elapsed >= self.interval_s and self._has_data:
            result = AggregatedBook(
                timestamp=timestamp,
                bids=list(self._latest_bids),
                asks=list(self._latest_asks),
            )
            self._interval_start = timestamp

        return result

    def reset(self) -> None:
        """Reset all internal state."""
        self._interval_start = 0.0
        self._latest_bids = []
        self._latest_asks = []
        self._initialized = False
        self._has_data = False
