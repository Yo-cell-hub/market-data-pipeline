#!/usr/bin/env python3
"""
quant/atr_tracker.py — Average True Range (ATR) tracker for dynamic volatility scaling.

Uses Wilder's smoothed ATR to measure real-time market volatility.
Feed it OHLCV bars and it returns an `atr_ratio()` that scales FSM
tolerances up/down based on whether the market is more or less
volatile than its recent average.

Key exports:
    ATRTracker — standalone ATR calculator with ratio output

Conventions:
    - Feed one bar at a time via `update(high, low, close)`
    - `atr_ratio()` returns current_TR / ATR  (>1 = volatile, <1 = quiet)
    - During warmup (first `period` bars), returns None / 1.0 fallbacks
    - All classes are pure dataclasses with no I/O.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

__all__ = ["ATRTracker"]


@dataclass
class ATRTracker:
    """
    Wilder's smoothed Average True Range tracker.

    The ATR measures market volatility by tracking the average range
    of price movement per bar. Wilder's smoothing uses an exponential
    moving average: ATR = ((period-1) * prev_ATR + current_TR) / period.

    Usage:
        atr = ATRTracker(period=14)
        atr.update(high=91000, low=89000, close=90500)
        ...after 14 bars...
        ratio = atr.atr_ratio()  # > 1.0 = more volatile than average

    Attributes:
        period:     Number of bars for the smoothing window.
        ratio_floor: Minimum allowed atr_ratio (prevents absurdly tight tolerances).
        ratio_cap:   Maximum allowed atr_ratio (prevents absurdly wide tolerances).
    """

    period: int = 14
    ratio_floor: float = 0.5
    ratio_cap: float = 3.0

    # Internal state
    _prev_close: float | None = field(default=None, init=False, repr=False)
    _atr: float | None = field(default=None, init=False, repr=False)
    _current_tr: float = field(default=0.0, init=False, repr=False)
    _n: int = field(default=0, init=False, repr=False)
    _tr_buf: deque[float] = field(default_factory=deque, init=False, repr=False)

    def __post_init__(self) -> None:
        self._tr_buf = deque(maxlen=int(self.period))

    def update(self, high: float, low: float, close: float) -> float | None:
        """
        Ingest one OHLCV bar and update the ATR.

        Args:
            high:  Bar high price.
            low:   Bar low price.
            close: Bar close price.

        Returns:
            Current ATR value, or None if not yet warmed up.
        """
        h = float(high)
        lo = float(low)
        c = float(close)

        # Compute True Range
        if self._prev_close is None:
            # First bar: TR = high - low
            tr = h - lo
        else:
            tr = max(
                h - lo,
                abs(h - self._prev_close),
                abs(lo - self._prev_close),
            )

        self._current_tr = tr
        self._prev_close = c
        self._n += 1
        self._tr_buf.append(tr)

        # Warmup: need at least `period` bars for a valid ATR
        if self._n < self.period:
            self._atr = None
            return None

        if self._n == self.period:
            # First ATR: simple average of the first `period` TRs
            self._atr = sum(self._tr_buf) / self.period
        else:
            # Wilder's smoothing: ATR = ((period-1) * prev_ATR + current_TR) / period
            self._atr = ((self.period - 1) * self._atr + tr) / self.period

        return self._atr

    def current_atr(self) -> float | None:
        """
        Returns the current ATR value, or None if not warmed up.
        """
        return self._atr

    def atr_ratio(self) -> float:
        """
        Returns current_TR / ATR — a scaling factor for dynamic tolerances.

        - > 1.0: Current bar is more volatile than the recent average → widen tolerances.
        - < 1.0: Current bar is calmer than average → tighten tolerances.
        - Clamped between `ratio_floor` and `ratio_cap` to prevent extremes.
        - Returns 1.0 during warmup (neutral, no scaling).
        """
        if self._atr is None or self._atr < 1e-12:
            return 1.0  # Neutral fallback during warmup

        raw_ratio = self._current_tr / self._atr
        return max(self.ratio_floor, min(raw_ratio, self.ratio_cap))

    def is_warmed_up(self) -> bool:
        """Returns True once enough bars have been ingested for a valid ATR."""
        return self._atr is not None

    @property
    def n_bars(self) -> int:
        """Number of bars ingested so far."""
        return self._n

    def reset(self) -> None:
        """Reset all state. Useful when the FSM resets to IDLE."""
        self._prev_close = None
        self._atr = None
        self._current_tr = 0.0
        self._n = 0
        self._tr_buf.clear()
