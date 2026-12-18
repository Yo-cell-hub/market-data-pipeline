#!/usr/bin/env python3
"""
quant/cvd_engine.py — Cumulative Volume Delta (CVD) engine for W-formation detection.

Tracks the raw order-flow asymmetry that reveals whether aggressive sellers
are driving price down (CVD collapses) or passive buyers are absorbing the
selling (CVD flattens / makes a higher low at the second bottom of a W).

Key exports:
    CVDAccumulator      — streaming CVD state updated tick-by-tick
    CVDWindow           — rolling deque of CVD snapshots with divergence helpers
    SlippageRatioTracker — R = ΔPrice / ΔCVD; drops to ~0 during passive absorption
    CVDSnapshot         — immutable record of a price/CVD moment

Conventions:
    - qty is always positive (unsigned contract/coin quantity)
    - is_taker_buy=True  → aggressive buy  → CVD += qty
    - is_taker_buy=False → aggressive sell → CVD -= qty
    - All classes are pure dataclasses with no I/O.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import NamedTuple

__all__ = [
    "CVDAccumulator",
    "CVDWindow",
    "CVDSnapshot",
    "SlippageRatioTracker",
]


# ---------------------------------------------------------------------------
# Snapshot (immutable record)
# ---------------------------------------------------------------------------


class CVDSnapshot(NamedTuple):
    """A point-in-time record of price and cumulative CVD."""
    timestamp: float   # Unix seconds
    price: float
    cvd: float         # Cumulative Volume Delta at this moment
    volume: float      # Total volume accumulated since last reset


# ---------------------------------------------------------------------------
# CVD Accumulator
# ---------------------------------------------------------------------------


@dataclass
class CVDAccumulator:
    """
    Streaming Cumulative Volume Delta accumulator.

    Call `update(price, qty, is_taker_buy)` for every trade tick.
    Call `snapshot(ts)` to capture the current state as a CVDSnapshot.
    Call `reset()` to start a new accumulation window.

    Attributes:
        cvd:        Running sum of signed volume. Positive = net buying pressure.
        volume:     Total unsigned volume since last reset.
        vwap:       Volume-weighted average price since last reset.
        last_price: Most recent trade price.
        n_ticks:    Number of ticks ingested since last reset.
    """

    cvd: float = 0.0
    volume: float = 0.0
    _vwap_num: float = field(default=0.0, repr=False)  # numerator for vwap
    last_price: float = 0.0
    n_ticks: int = 0

    def update(self, price: float, qty: float, is_taker_buy: bool) -> None:
        """
        Ingest one trade tick.

        Args:
            price:        Trade price.
            qty:          Unsigned quantity (contracts or coins).
            is_taker_buy: True if the aggressor was a buyer, False if seller.
        """
        p = float(price)
        q = abs(float(qty))
        if q <= 0.0:
            return
        signed = q if is_taker_buy else -q
        self.cvd += signed
        self.volume += q
        self._vwap_num += p * q
        self.last_price = p
        self.n_ticks += 1

    @property
    def vwap(self) -> float:
        """Volume-weighted average price since last reset. 0.0 if no volume."""
        if self.volume <= 0.0:
            return 0.0
        return self._vwap_num / self.volume

    @property
    def delta_ratio(self) -> float:
        """CVD as a fraction of total volume (buy-sell imbalance). Range [-1, 1]."""
        if self.volume <= 0.0:
            return 0.0
        return self.cvd / self.volume

    def snapshot(self, timestamp: float) -> CVDSnapshot:
        """Capture current state as an immutable snapshot."""
        return CVDSnapshot(
            timestamp=float(timestamp),
            price=self.last_price,
            cvd=self.cvd,
            volume=self.volume,
        )

    def reset(self) -> None:
        """Reset accumulator for a new window."""
        self.cvd = 0.0
        self.volume = 0.0
        self._vwap_num = 0.0
        self.last_price = 0.0
        self.n_ticks = 0


# ---------------------------------------------------------------------------
# Rolling CVD Window
# ---------------------------------------------------------------------------


@dataclass
class CVDWindow:
    """
    Rolling deque of CVDSnapshots for divergence analysis.

    Stores up to `maxlen` snapshots. Provides helpers to detect whether
    the CVD at the current bottom is higher than a previous bottom
    (the core W-formation asymmetry signal).

    Usage:
        win = CVDWindow(maxlen=500)
        win.push(accumulator.snapshot(ts))
        if win.is_cvd_higher_low(prev_bottom_cvd, tolerance=0.01):
            ...
    """

    maxlen: int = 500
    _buf: deque[CVDSnapshot] = field(default_factory=deque, init=False, repr=False)

    def __post_init__(self) -> None:
        self._buf = deque(maxlen=int(self.maxlen))

    def push(self, snap: CVDSnapshot) -> None:
        """Append a new snapshot to the rolling window."""
        self._buf.append(snap)

    def __len__(self) -> int:
        return len(self._buf)

    def latest(self) -> CVDSnapshot | None:
        """Most recent snapshot, or None if empty."""
        return self._buf[-1] if self._buf else None

    def price_min(self) -> float | None:
        """Lowest price seen in the window. None if empty."""
        if not self._buf:
            return None
        return min(s.price for s in self._buf)

    def price_max(self) -> float | None:
        """Highest price seen in the window. None if empty."""
        if not self._buf:
            return None
        return max(s.price for s in self._buf)

    def snapshot_at_price_min(self) -> CVDSnapshot | None:
        """Snapshot corresponding to the lowest price in the window."""
        if not self._buf:
            return None
        return min(self._buf, key=lambda s: s.price)

    def is_cvd_higher_low(self, prev_bottom_cvd: float, tolerance: float = 0.0) -> bool:
        """
        Returns True if the current CVD (latest snapshot) is strictly higher
        than `prev_bottom_cvd` (by at least `tolerance` in absolute terms).

        This is the mathematical heart of the W-formation signal:
        the second bottom has LESS aggressive selling than the first.

        Args:
            prev_bottom_cvd: CVD value at the first bottom.
            tolerance:       Minimum absolute delta required (default 0).
        """
        latest = self.latest()
        if latest is None:
            return False
        return latest.cvd > prev_bottom_cvd + tolerance

    def cvd_trend_slope(self) -> float:
        """
        Linear slope of CVD over the window (OLS, fast).
        Positive = CVD rising, Negative = CVD falling.
        Returns 0.0 if fewer than 2 snapshots.
        """
        n = len(self._buf)
        if n < 2:
            return 0.0
        xs = list(range(n))
        ys = [s.cvd for s in self._buf]
        x_mean = (n - 1) / 2.0
        y_mean = sum(ys) / n
        num = sum((x - x_mean) * (y - y_mean) for x, y in zip(xs, ys))
        den = sum((x - x_mean) ** 2 for x in xs)
        if den < 1e-12:
            return 0.0
        return num / den


# ---------------------------------------------------------------------------
# Slippage Ratio Tracker
# ---------------------------------------------------------------------------


@dataclass
class SlippageRatioTracker:
    """
    Tracks R = ΔPrice / ΔCVD — the price impact per unit of order flow.

    When R approaches 0 during high volume, it means the order book is thick
    enough to absorb aggressive selling with zero price movement. This is the
    mathematical proof of a hidden passive buy wall at the second bottom.

    Supports two modes of absorption detection:
        - Fixed threshold: `is_absorbing(threshold)` — traditional mode.
        - Dynamic z-score: `ratio_zscore()` — self-adapting mode that asks
          "Is the current ratio significantly lower than its recent average?"

    Usage:
        tracker = SlippageRatioTracker(window=100)
        tracker.update(price=42000.0, cvd=-500.0)
        r = tracker.current_ratio()   # near 0.0 → passive absorption
        z = tracker.ratio_zscore()    # very negative → abnormally low slippage

    Attributes:
        window:     Number of (ΔPrice, ΔCVD) samples to keep.
        zscore_maxlen: Number of ratio samples before Welford stats reset.
        _prices:    Rolling price history.
        _cvds:      Rolling CVD history.
    """

    window: int = 100
    zscore_maxlen: int = 300

    # Price/CVD deques
    _prices: deque[float] = field(default_factory=deque, init=False, repr=False)
    _cvds: deque[float] = field(default_factory=deque, init=False, repr=False)

    # Welford online statistics for ratio z-score
    _ratio_n: int = field(default=0, init=False, repr=False)
    _ratio_mean: float = field(default=0.0, init=False, repr=False)
    _ratio_m2: float = field(default=0.0, init=False, repr=False)
    _ratio_history: deque[float] = field(default_factory=deque, init=False, repr=False)

    # Prior snapshot fallback (Dual-Buffer)
    _prior_ratio_n: int = field(default=0, init=False, repr=False)
    _prior_ratio_mean: float = field(default=0.0, init=False, repr=False)
    _prior_ratio_m2: float = field(default=0.0, init=False, repr=False)

    def __post_init__(self) -> None:
        self._prices = deque(maxlen=int(self.window))
        self._cvds = deque(maxlen=int(self.window))
        self._ratio_history = deque(maxlen=int(self.zscore_maxlen))

    def update(self, price: float, cvd: float) -> None:
        """Record a new (price, cvd) observation and update Welford stats."""
        self._prices.append(float(price))
        self._cvds.append(float(cvd))

        # Compute instantaneous ratio and feed to Welford
        r = self.current_ratio()
        if r is not None and not math.isinf(r):
            self._ratio_history.append(r)
            # Welford online update (batch-reset after zscore_maxlen)
            if self._ratio_n >= self.zscore_maxlen:
                # Snapshot the stable batch before wiping
                self._prior_ratio_n = self._ratio_n
                self._prior_ratio_mean = self._ratio_mean
                self._prior_ratio_m2 = self._ratio_m2
                # Reset current batch
                self._ratio_n = 0
                self._ratio_mean = 0.0
                self._ratio_m2 = 0.0
            self._ratio_n += 1
            delta = r - self._ratio_mean
            self._ratio_mean += delta / self._ratio_n
            delta2 = r - self._ratio_mean
            self._ratio_m2 += delta * delta2

    def current_ratio(self) -> float:
        """
        Compute R = |ΔPrice| / |ΔCVD| over the window.

        Returns:
            Ratio value. Near 0.0 = passive absorption.
            math.inf if ΔCVD ≈ 0 but ΔPrice ≠ 0 (unusual).
            0.0 if both deltas are ~0 or insufficient data.
        """
        if len(self._prices) < 2:
            return 0.0
        d_price = abs(self._prices[-1] - self._prices[0])
        d_cvd = abs(self._cvds[-1] - self._cvds[0])
        if d_cvd < 1e-12:
            return 0.0 if d_price < 1e-12 else math.inf
        return d_price / d_cvd

    def ratio_zscore(self) -> float:
        """
        Returns the z-score of the current slippage ratio vs its rolling average.

        A very negative z-score (e.g., -2.5) means the current slippage ratio
        is abnormally LOW compared to recent history — strong evidence of whale
        absorption regardless of whether the market is thick or thin.

        Returns 0.0 if insufficient data.
        """
        if not self._ratio_history:
            return 0.0
            
        latest = self._ratio_history[-1]

        # Dual-buffer fallback: if current batch is too young, use prior snapshot
        if self._ratio_n < 30 and self._prior_ratio_n > 0:
            var = self._prior_ratio_m2 / (self._prior_ratio_n - 1)
            std = math.sqrt(max(var, 1e-24))
            return (latest - self._prior_ratio_mean) / std

        if self._ratio_n < 2:
            return 0.0

        var = self._ratio_m2 / (self._ratio_n - 1)
        std = math.sqrt(max(var, 1e-24))
        return (latest - self._ratio_mean) / std

    def is_absorbing(self, threshold: float = 0.05) -> bool:
        """
        Returns True if R < threshold — indicating passive absorption.

        A threshold of 0.05 means: price moves less than 0.05 units
        per unit of CVD change (very thick book).

        Args:
            threshold: Maximum R to qualify as absorption.
        """
        r = self.current_ratio()
        return 0.0 <= r < threshold

    def is_absorbing_dynamic(self, trigger_z: float = -2.0, min_samples: int = 30) -> bool:
        """
        Dynamic absorption detection using z-score.

        Returns True if the slippage ratio is significantly lower than
        its recent average (z-score below trigger_z) and enough samples
        have been collected.

        Args:
            trigger_z:   Z-score threshold (default -2.0, meaning bottom ~2.5% of distribution).
            min_samples: Minimum Welford samples required before trusting the z-score.
        """
        # If we have a prior snapshot, we effectively have enough samples
        total_samples = self._ratio_n if self._prior_ratio_n == 0 else self._prior_ratio_n
        if total_samples < min_samples:
            return False
        return self.ratio_zscore() <= trigger_z

    @property
    def n_samples(self) -> int:
        return len(self._prices)

    @property
    def n_zscore_samples(self) -> int:
        """Number of samples in the Welford z-score accumulator."""
        return self._ratio_n

