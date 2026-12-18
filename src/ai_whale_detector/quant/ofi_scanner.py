#!/usr/bin/env python3
"""
quant/ofi_scanner.py — Order Flow Imbalance (OFI) scanner for W-formation detection.

Tracks the top-N levels of the order book to detect the moment when:
  - Ask depth is THINNING (sellers pulling their limit orders)
  - Bid depth is THICKENING (buyers reinforcing within 0.05% of mid)

When the OFI z-score crosses a threshold while price is near the lows,
the path-of-least-resistance is officially cleared for a reversal.

Key exports:
    OFIState           — single-tick order book snapshot for OFI delta computation
    OFITracker         — stateful OFI accumulator with rolling z-score
    OFIZScoreTracker   — convenience wrapper with configurable threshold firing

Conventions:
    - Book levels are (price, qty) tuples, sorted ascending for asks,
      descending for bids (standard exchange format).
    - OFI = (Δbid_qty - Δask_qty) / (Δbid_qty + Δask_qty + ε)
    - Positive OFI → bids reinforcing, asks thinning → bullish imbalance
    - All classes are pure dataclasses with no I/O.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Sequence

__all__ = [
    "BookLevel",
    "OFIState",
    "OFITracker",
    "OFIZScoreTracker",
]


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------

# (price, qty) — standard L2 book level
BookLevel = tuple[float, float]


# ---------------------------------------------------------------------------
# OFI State (single-tick snapshot)
# ---------------------------------------------------------------------------


@dataclass
class OFIState:
    """
    Stores the top-N bid and ask quantities for delta computation.

    Call `compute_ofi(prev, curr, top_n)` to get the OFI for one tick.
    """

    bid_qtys: list[float] = field(default_factory=list)
    ask_qtys: list[float] = field(default_factory=list)

    @classmethod
    def from_levels(
        cls,
        bids: Sequence[BookLevel],  # sorted descending by price (best bid first)
        asks: Sequence[BookLevel],  # sorted ascending by price (best ask first)
        top_n: int = 3,
    ) -> "OFIState":
        """Build an OFIState from raw L2 book levels."""
        return cls(
            bid_qtys=[float(q) for _, q in bids[:top_n]],
            ask_qtys=[float(q) for _, q in asks[:top_n]],
        )

    def total_bid_qty(self) -> float:
        return sum(self.bid_qtys)

    def total_ask_qty(self) -> float:
        return sum(self.ask_qtys)


def compute_ofi(prev: OFIState, curr: OFIState) -> float:
    """
    Compute normalized OFI between two consecutive book snapshots.

    OFI = (Δbid - Δask) / (|Δbid| + |Δask| + ε)

    Returns a value in roughly (-1, 1):
        +1 → pure bid reinforcement (strong buy pressure)
        -1 → pure ask reinforcement (strong sell pressure)
         0 → balanced

    Args:
        prev: Previous tick book state.
        curr: Current tick book state.
    """
    d_bid = curr.total_bid_qty() - prev.total_bid_qty()
    d_ask = curr.total_ask_qty() - prev.total_ask_qty()
    denom = abs(d_bid) + abs(d_ask) + 1e-10
    return (d_bid - d_ask) / denom


# ---------------------------------------------------------------------------
# OFI Tracker (rolling Welford z-score)
# ---------------------------------------------------------------------------


@dataclass
class OFITracker:
    """
    Stateful OFI accumulator with rolling mean/std (Welford online algorithm).

    Reuses the same Welford pattern as `funding_stats.RollingWelford` without
    importing it directly (keeping quant modules independent).

    Attributes:
        top_n:   Number of book levels to use for OFI computation.
        maxlen:  Rolling window length for z-score normalization.
        _prev:   Previous OFIState for delta computation.
        _n:      Sample count.
        _mean:   Running Welford mean.
        _m2:     Running Welford M2 (for variance).
        _ofi_buf: Raw OFI history for inspection.
    """

    top_n: int = 3
    maxlen: int = 300

    _prev: OFIState | None = field(default=None, init=False, repr=False)
    _n: int = field(default=0, init=False, repr=False)
    _mean: float = field(default=0.0, init=False, repr=False)
    _m2: float = field(default=0.0, init=False, repr=False)
    _ofi_buf: deque[float] = field(default_factory=deque, init=False, repr=False)

    # Prior snapshot fallback (Dual-Buffer)
    _prior_n: int = field(default=0, init=False, repr=False)
    _prior_mean: float = field(default=0.0, init=False, repr=False)
    _prior_m2: float = field(default=0.0, init=False, repr=False)

    def __post_init__(self) -> None:
        self._ofi_buf = deque(maxlen=int(self.maxlen))

    def update(
        self,
        bids: Sequence[BookLevel],
        asks: Sequence[BookLevel],
    ) -> float | None:
        """
        Ingest a new book snapshot and compute the OFI for this tick.

        Returns:
            The raw OFI value for this tick, or None on the first call
            (no previous state available for delta computation).

        Args:
            bids: Top bid levels sorted descending (best bid first).
            asks: Top ask levels sorted ascending (best ask first).
        """
        curr = OFIState.from_levels(bids, asks, top_n=self.top_n)
        if self._prev is None:
            self._prev = curr
            return None

        ofi = compute_ofi(self._prev, curr)
        self._prev = curr
        self._ofi_buf.append(ofi)

        # Welford update
        if self._n >= self.maxlen:
            # Snapshot the stable batch before wiping
            self._prior_n = self._n
            self._prior_mean = self._mean
            self._prior_m2 = self._m2
            # Reset current batch
            self._n = 0
            self._mean = 0.0
            self._m2 = 0.0
        self._n += 1
        delta = ofi - self._mean
        self._mean += delta / self._n
        delta2 = ofi - self._mean
        self._m2 += delta * delta2

        return ofi

    def zscore(self) -> float:
        """
        Current OFI z-score: (latest_ofi - mean) / std.

        Returns 0.0 if fewer than 2 samples.
        """
        if not self._ofi_buf:
            return 0.0
            
        latest = self._ofi_buf[-1]

        # Dual-buffer fallback: if current batch is too young, use prior snapshot
        if self._n < 30 and self._prior_n > 0:
            var = self._prior_m2 / (self._prior_n - 1)
            std = math.sqrt(max(var, 1e-24))
            return (latest - self._prior_mean) / std

        if self._n < 2:
            return 0.0

        var = self._m2 / (self._n - 1)
        std = math.sqrt(max(var, 1e-24))
        return (latest - self._mean) / std

    @property
    def total_samples(self) -> int:
        """Effective number of samples available, accounting for prior snapshot."""
        return self._n if self._prior_n == 0 else self._prior_n

    @property
    def n_samples(self) -> int:
        return self._n

    @property
    def latest_ofi(self) -> float | None:
        return self._ofi_buf[-1] if self._ofi_buf else None


# ---------------------------------------------------------------------------
# OFI Z-Score Tracker (convenience wrapper with threshold firing)
# ---------------------------------------------------------------------------


@dataclass
class OFIZScoreTracker:
    """
    Convenience wrapper around OFITracker that fires a flag when the OFI
    z-score crosses `trigger_z` in the bullish direction (positive z).

    This is the component that watches for "asks thinning + bids reinforcing"
    at the second bottom of the W formation.

    Attributes:
        top_n:       Number of top book levels to track.
        maxlen:      Welford window for z-score normalization.
        trigger_z:   Z-score threshold that fires `is_bullish_reversal`.
        min_samples: Minimum samples before any signal is trusted.
    """

    top_n: int = 3
    maxlen: int = 300
    trigger_z: float = 2.5
    min_samples: int = 30

    _tracker: OFITracker = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self._tracker = OFITracker(top_n=self.top_n, maxlen=self.maxlen)

    def update(
        self,
        bids: Sequence[BookLevel],
        asks: Sequence[BookLevel],
    ) -> None:
        """Ingest a new book snapshot."""
        self._tracker.update(bids, asks)

    def zscore(self) -> float:
        """Current OFI z-score."""
        return self._tracker.zscore()

    def is_bullish_reversal(self) -> bool:
        """
        True if:
        1. OFI z-score >= trigger_z  (bids reinforcing faster than usual)
        2. At least min_samples have been collected
        """
        if self._tracker.total_samples < self.min_samples:
            return False
        return self.zscore() >= self.trigger_z

    def is_bearish_reversal(self) -> bool:
        """
        True if:
        1. OFI z-score <= -trigger_z (asks reinforcing faster than usual)
        2. At least min_samples have been collected
        """
        if self._tracker.total_samples < self.min_samples:
            return False
        return self.zscore() <= -self.trigger_z

    @property
    def n_samples(self) -> int:
        return self._tracker.n_samples

    @property
    def latest_ofi(self) -> float | None:
        return self._tracker.latest_ofi
