#!/usr/bin/env python3
"""
quant/regime_filter.py — Statistical Regime Filter for market directionality.

Computes Kaufman's Efficiency Ratio (ER) and True Range volatility expansion
to detect whether a market is trending violently or ranging/chopping.
Provides zero-lag awareness of liquidation cascades.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass
class RegimeState:
    REGIME: str  # "TRENDING_BEAR", "TRENDING_BULL", "RANGING"
    efficiency_ratio: float
    is_volatile: bool


class StatisticalRegimeFilter:
    """
    Computes zero-lag statistical regime based on Efficiency Ratio (ER).
    
    ER = Net Direction / Total Noise
    If ER > threshold, market is trending. Otherwise it is ranging.
    """

    def __init__(self, lookback_bars: int = 24, trend_threshold: float = 0.55):
        self.lookback = lookback_bars
        self.threshold = trend_threshold
        self.prices: deque[float] = deque(maxlen=lookback_bars + 1)
        self.highs: deque[float] = deque(maxlen=lookback_bars)
        self.lows: deque[float] = deque(maxlen=lookback_bars)

    def update(self, close_price: float, high: float, low: float) -> RegimeState:
        self.prices.append(float(close_price))
        self.highs.append(float(high))
        self.lows.append(float(low))

        # Cold start fallback
        if len(self.prices) < self.lookback + 1:
            return RegimeState("RANGING", 0.0, False)

        # 1. Calculate Kaufman's Efficiency Ratio (ER)
        net_direction = abs(self.prices[-1] - self.prices[0])
        total_noise = sum(
            abs(self.prices[i] - self.prices[i - 1]) 
            for i in range(1, len(self.prices))
        )

        # Handle floating point illiquidity trap
        er = net_direction / total_noise if total_noise > 0.0 else 0.0

        # 2. Determine Directionality if ER breaks threshold
        if er > self.threshold:
            if self.prices[-1] < self.prices[0]:
                regime = "TRENDING_BEAR"
            else:
                regime = "TRENDING_BULL"
        else:
            regime = "RANGING"

        # 3. Simple Volatility Expansion Check
        current_tr = max(
            self.highs[-1] - self.lows[-1],
            abs(self.highs[-1] - self.prices[-2]),
            abs(self.lows[-1] - self.prices[-2])
        )
        
        avg_tr = sum(
            max(h - lo, abs(h - c), abs(lo - c))
            for h, lo, c in zip(self.highs, self.lows, list(self.prices)[1:])
        ) / self.lookback
        
        is_volatile = current_tr > (avg_tr * 1.8) if avg_tr > 0.0 else False

        return RegimeState(REGIME=regime, efficiency_ratio=er, is_volatile=is_volatile)
