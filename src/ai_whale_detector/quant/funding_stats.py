#!/usr/bin/env python3
"""
quant/funding_stats.py — Funding edge primitives (2025, institutional style)

This module computes the "funding edge" used in your Common Quant Skeleton:

    FundingEdge_z = (Funding_t − mean) / std

It supports:
  - Rolling Welford statistics (unbiased, stable).
  - EWMA statistics (decay for regime shifts).
  - Winsorization (cap extremes) and clipping.
  - Side-aware bias components (buy vs sell).
  - Mapping discrete funding → return-units drift μ (per second) compatible with μ̂.
  - One-shot composer that outputs both `funding_edge_z` and `funding_mu`.

Conventions:
  - Funding rates are fractions per period (e.g., 0.0001 = 1 bp per period).
  - Expose both raw fraction and bps for convenience.
  - Sign convention matches edge_estimator:
        negative z → cheap longs  (favors BUY)
        positive z → cheap shorts (favors SELL)

All functions/classes are pure (no I/O), unit-testable, and Pylint-clean.
"""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Literal, TypeAlias

__all__ = [
    "RollingWelford",
    "EWMStats",
    "FundingEdgeEstimator",
    "compute_funding_edge_z",
    "compute_funding_features",
    "side_bias_from_z",
    "funding_mu_from_rate",
    "compose_funding_inputs",
    "FundingZTracker",
]


Side: TypeAlias = Literal["buy", "sell"]


# -------------------------- Utilities -------------------------- #


def _to_bps(x: float) -> float:
    """Convert a fraction (e.g., 0.0001) to basis points."""
    return 1.0e4 * float(x)


def _clip(x: float, lo: float, hi: float) -> float:
    """Clip a value to [lo, hi]."""
    if x < lo:
        return lo
    if x > hi:
        return hi
    return x


def _winsorize(x: float, lo: float, hi: float) -> float:
    """Winsorize x to [lo, hi]."""
    if x < lo:
        return lo
    if x > hi:
        return hi
    return x


def _ewma_scalar(prev: float, x: float, alpha: float) -> float:
    """One-step EWMA update for scalars."""
    a = _clip(float(alpha), 1e-4, 0.99)
    return a * float(x) + (1.0 - a) * float(prev)


# -------------------------- Rolling statistics -------------------------- #



@dataclass
class RollingWelford:
    """
    Rolling Welford accumulator for mean and standard deviation.

    Attributes:
        n: Number of observations seen.
        mean: Current mean.
        m2: Sum of squared deviations (for variance).
        maxlen: Optional cap on observations (None = unbounded). When set, this class
                performs a simple "forgetting" by resetting stats when n exceeds maxlen.
                For smooth forgetting, prefer EWMStats.
    """

    n: int = 0
    mean: float = 0.0
    m2: float = 0.0
    maxlen: int | None = None

    def update(self, x: float) -> None:
        """Ingest one value."""
        maxlen = self.maxlen
        if maxlen is not None and self.n >= maxlen:
            # Reset when exceeding the window cap (coarse forgetting).
            self.n = 0
            self.mean = 0.0
            self.m2 = 0.0

        self.n += 1
        delta = x - self.mean
        self.mean += delta / float(self.n)
        delta2 = x - self.mean
        self.m2 += delta * delta2

    def stats(self) -> tuple[float, float]:
        """
        Return (mean, std). Uses sample variance if n > 1; falls back to tiny std.
        """
        if self.n <= 1:
            return self.mean, 1e-12
        var = self.m2 / float(self.n - 1)
        std = math.sqrt(max(var, 1e-24))
        return self.mean, std


@dataclass
class EWMStats:
    """
    Exponentially-weighted moving statistics (mean and std).

    Attributes:
        alpha: Smoothing factor in (0, 1]. Higher = faster adaptation.
        mean: Current EWMA mean.
        var: Current EW variance estimate (for std).
        initialized: Whether at least one update has occurred.
    """

    alpha: float
    mean: float = 0.0
    var: float = 0.0
    initialized: bool = False

    def update(self, x: float) -> None:
        """Ingest one value with EWMA updating."""
        a = float(self.alpha)
        if not self.initialized:
            self.mean = x
            self.var = 0.0
            self.initialized = True
            return

        prev_mean = self.mean
        self.mean = (1.0 - a) * self.mean + a * x
        # EW variance update (approximated)
        self.var = (1.0 - a) * (self.var + (x - prev_mean) * (x - self.mean))

    def stats(self) -> tuple[float, float]:
        """
        Return (mean, std). If not initialized, returns (0, tiny_std).
        """
        if not self.initialized:
            return 0.0, 1e-12
        std = math.sqrt(max(self.var, 1e-24))
        return self.mean, std


# -------------------------- Funding edge estimator -------------------------- #


@dataclass
class FundingEdgeEstimator:
    """
    Online estimator for funding edge z-scores.

    You can back it by either RollingWelford (windowed) or EWMStats (decayed), selected
    via 'mode'. All updates and outputs use funding rates as fractions per period.

    Attributes:
        mode: "welford" or "ewm".
        welford: Internal RollingWelford instance when mode == "welford".
        ewm: Internal EWMStats instance when mode == "ewm".
        winsor_bps: Winsorization bounds in bps (±winsor_bps). Apply before updating.
        clip_z: Clip returned z-scores to [-clip_z, +clip_z].
    """

    mode: Literal["welford", "ewm"] = "welford"
    welford: RollingWelford | None = None
    ewm: EWMStats | None = None
    winsor_bps: float | None = 50.0
    clip_z: float = 6.0

    def update(self, funding_rate: float) -> None:
        """
        Ingest one funding observation (fraction per period, e.g., 0.0001 = 1 bp).

        Applies winsorization (in bps) before updating the internal statistics.
        """
        x = float(funding_rate)
        if self.winsor_bps is not None:
            b = float(self.winsor_bps)
            x_bps = _to_bps(x)
            x_bps = _winsorize(x_bps, -b, +b)
            x = x_bps / 1.0e4

        if self.mode == "welford":
            if self.welford is None:
                self.welford = RollingWelford(maxlen=2048)
            self.welford.update(x)
        elif self.mode == "ewm":
            if self.ewm is None:
                # alpha≈2/(N+1). Here N≈300 gives slow adaptation; tune as needed.
                self.ewm = EWMStats(alpha=2.0 / 301.0)
            self.ewm.update(x)
        else:
            raise ValueError(f"Unknown mode: {self.mode}")

    def mean_std(self) -> tuple[float, float]:
        """Return (mean, std) of the funding process in fraction space."""
        if self.mode == "welford":
            welford = self.welford
            if welford is None:
                return 0.0, 1e-12
            return welford.stats()
        if self.mode == "ewm":
            ewm = self.ewm
            if ewm is None:
                return 0.0, 1e-12
            return ewm.stats()
        return 0.0, 1e-12

    def zscore(self, funding_rate: float) -> float:
        """
        Compute the z-score for a given funding rate without mutating state.

        Returns:
            z = (funding_rate - mean) / std, clipped to [-clip_z, +clip_z].
        """
        mu, sd = self.mean_std()
        z = (float(funding_rate) - mu) / max(sd, 1e-12)
        return _clip(z, -self.clip_z, +self.clip_z)


# -------------------------- Stateless helpers -------------------------- #


def compute_funding_edge_z(
    funding_rates: Iterable[float],
    *,
    mode: Literal["welford", "ewm"] = "welford",
    winsor_bps: float | None = 50.0,
    clip_z: float = 6.0,
    return_last_only: bool = True,
) -> float | tuple[float, float, float]:
    """
    Compute funding-edge z-score(s) from a sequence of funding rates.

    Args:
        funding_rates: Iterable of fractions per period (0.0001 = 1 bp).
        mode: "welford" (windowed) or "ewm" (decayed).
        winsor_bps: Winsorization bound in bps (apply before stats).
        clip_z: Clip z to [-clip_z, +clip_z].
        return_last_only: If True, return last z only; else return (z, mean, std).

    Returns:
        float or (z, mean, std) depending on 'return_last_only'.
    """
    est = FundingEdgeEstimator(mode=mode, winsor_bps=winsor_bps, clip_z=clip_z)
    last = 0.0
    for r in funding_rates:
        est.update(r)
        last = est.zscore(r)
    if return_last_only:
        return last
    mean, std = est.mean_std()
    return last, mean, std


def side_bias_from_z(z: float, side: Side) -> float:
    """
    Convert a funding z-score into a side-aware bias component.

    Intuition:
      - Negative z (funding below its mean) tends to favor LONGs (buy side).
      - Positive z (funding above its mean) tends to favor SHORTs (sell side).

    We map this as:
      buy  -> bias = -z
      sell -> bias = +z

    You can later scale or squash (e.g., tanh) before blending into a score.
    """
    if side == "buy":
        return -float(z)
    return float(z)


def compute_funding_features(
    funding_rate: float,
    *,
    history: Iterable[float],
    mode: Literal["welford", "ewm"] = "welford",
    winsor_bps: float | None = 50.0,
    clip_z: float = 6.0,
    include_bias: bool = True,
) -> dict[str, float]:
    """
    Feature-friendly dict for analyzers/ML/logging.

    Args:
        funding_rate: Current funding (fraction per period).
        history: Past funding observations used to form mean/std.
        mode: "welford" or "ewm" statistics.
        winsor_bps: Winsorization bound in bps.
        clip_z: Clip z to [-clip_z, +clip_z].
        include_bias: If True, include simple side biases.

    Returns:
        {
          "funding_rate": ...,
          "funding_rate_bps": ...,
          "funding_mean_bps": ...,
          "funding_std_bps": ...,
          "funding_edge_z": ...,
          "funding_bias_buy": ...,
          "funding_bias_sell": ...
        }
    """
    est = FundingEdgeEstimator(mode=mode, winsor_bps=winsor_bps, clip_z=clip_z)
    for r in history:
        est.update(r)
    z = est.zscore(funding_rate)
    mean, std = est.mean_std()

    out: dict[str, float] = {
        "funding_rate": float(funding_rate),
        "funding_rate_bps": _to_bps(funding_rate),
        "funding_mean_bps": _to_bps(mean),
        "funding_std_bps": _to_bps(std),
        "funding_edge_z": z,
    }
    if include_bias:
        out["funding_bias_buy"] = side_bias_from_z(z, "buy")
        out["funding_bias_sell"] = side_bias_from_z(z, "sell")
    return out


def funding_mu_from_rate(
    *,
    rate: float,
    period_seconds: float = 8.0 * 60.0 * 60.0,  # 8h default (Binance/Bybit)
    per_second: bool = True,
    clip_mu: float = 5e-4,
) -> float:
    """
    Convert a discrete funding rate to a drift μ contribution compatible with μ̂.

    Let r_p be the funding fraction for a period of length T seconds.
    If the position is aligned with the "cheap" side, expected carry per period
    is approximately ±r_p. As a local drift proxy we map to per-second return units:

        μ_funding ≈ r_p / T   (clipped)

    Args:
        rate:           signed funding fraction for the period (e.g., +0.0001 = +1 bp).
                        Positive means shorts pay longs.
        period_seconds: seconds in the funding period (default 8h).
        per_second:     if True return μ per second; otherwise per period.
        clip_mu:        absolute clip to avoid outliers.

    Returns:
        funding μ in return units (per second if per_second=True).
    """
    t_seconds = max(float(period_seconds), 1.0)
    mu = float(rate) / t_seconds if per_second else float(rate)
    return _clip(mu, -float(clip_mu), float(clip_mu))


def compose_funding_inputs(
    *,
    recent_rates: Iterable[float],
    latest_rate: float | None = None,
    period_seconds: float = 8.0 * 60.0 * 60.0,
    ewma_mode: Literal["welford", "ewm"] = "ewm",
    ewma_alpha_hint: float = 0.2,
    winsor_bps: float | None = 50.0,
    clip_z: float = 6.0,
) -> dict[str, float]:
    """
    Convenience: from a history produce both standardized z and μ contribution.

    Args:
        recent_rates: historical rates (old → new). Used to form z-score.
        latest_rate:  if provided, used to compute μ; else last of recent_rates.
        period_seconds: period length in seconds (8h default).
        ewma_mode: stats mode for z ("ewm" default) or "welford".
        ewma_alpha_hint: only used when ewma_mode="ewm"; sets EWMStats alpha via N≈2/alpha−1.
        winsor_bps: winsorization bound (bps) applied before stats.
        clip_z: z-score clipping.

    Returns:
        {
          "funding_edge_z": z,         # standardized cheapness
          "funding_mu":     mu_per_s   # return-units drift per second
        }
    """
    if ewma_mode == "ewm":
        # translate alpha hint to an EWMStats with similar adaptation
        n_eff = max(2.0, 2.0 / max(1e-4, float(ewma_alpha_hint)) - 1.0)
        alpha = 2.0 / (n_eff + 1.0)
        est = FundingEdgeEstimator(mode="ewm", winsor_bps=winsor_bps, clip_z=clip_z)
        # override alpha if needed
        est.ewm = EWMStats(alpha=alpha)
    else:
        est = FundingEdgeEstimator(mode="welford", winsor_bps=winsor_bps, clip_z=clip_z)

    last_rate = 0.0
    for r in recent_rates:
        last_rate = float(r)
        est.update(last_rate)

    z = est.zscore(last_rate)
    r_last = float(latest_rate) if latest_rate is not None else last_rate
    mu_ps = funding_mu_from_rate(rate=r_last, period_seconds=period_seconds, per_second=True)
    return {"funding_edge_z": z, "funding_mu": mu_ps}


# -------------------------- Streaming helper (optional) -------------------------- #


@dataclass
class FundingZTracker:
    """
    Streaming tracker for funding z-score with EWMA and clipping.

    Use:
        fz = FundingZTracker(window=2000, ewma_alpha=0.2)
        fz.push(latest_rate)     # fraction per period
        z = fz.z()               # standardized cheapness

    Conventions:
        Negative z → cheap longs (longs receive), Positive z → cheap shorts.
    """

    window: int = 2000
    ewma_alpha: float = 0.2
    clip_z: float = 6.0
    winsor_bps: float | None = 50.0

    # Fields that are initialized in __post_init__
    _buf: deque[float] = field(init=False)
    _ew: float | None = field(init=False, default=None)

    def __post_init__(self) -> None:
        self._buf = deque(maxlen=int(self.window))
        # self._ew is already None by default

    def push(self, funding_rate: float) -> None:
        """Append a new funding rate observation (fraction per period)."""
        x = float(funding_rate)
        if self.winsor_bps is not None:
            b = float(self.winsor_bps)
            x_bps = _to_bps(x)
            x_bps = _winsorize(x_bps, -b, +b)
            x = x_bps / 1.0e4

        self._buf.append(x)

        ew = self._ew
        if ew is None:
            self._ew = x
        else:
            self._ew = _ewma_scalar(ew, x, self.ewma_alpha)

    def z(self) -> float:
        """Current funding z-score; 0.0 if insufficient data."""
        if not self._buf:
            return 0.0
        mu = sum(self._buf) / float(len(self._buf))
        # population variance style to be conservative for small windows
        var = sum((v - mu) ** 2 for v in self._buf) / float(len(self._buf))
        sd = math.sqrt(var) if var > 1e-24 else 1.0

        ew = self._ew
        x = ew if ew is not None else self._buf[-1]
        z_val = (x - mu) / sd
        return _clip(z_val, -float(self.clip_z), float(self.clip_z))
