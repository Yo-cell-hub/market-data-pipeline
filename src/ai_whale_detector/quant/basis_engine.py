import math
from collections import deque
from dataclasses import dataclass
from typing import Optional

from ai_whale_detector.quant.cvd_engine import SlippageRatioTracker
from ai_whale_detector.quant.regime_filter import StatisticalRegimeFilter

@dataclass
class BucketState:
    bucket_id: int
    spot_price: float = 0.0
    perp_price: float = 0.0
    perp_high: float = float('-inf')
    perp_low: float = float('inf')
    spot_count: int = 0
    perp_count: int = 0
    spot_cvd: float = 0.0
    perp_cvd: float = 0.0

class BasisEngine:
    def __init__(self, bucket_vol_usd: float = 100000.0, history_maxlen: int = 3000):
        self.bucket_vol_usd = bucket_vol_usd
        
        self.current_bucket_id = 0
        self.current_vol_usd = 0.0
        self.last_bucket_ts = 0.0
        
        self.current_state = BucketState(bucket_id=0)
        
        # Z-score tracking
        self.history_maxlen = history_maxlen
        self.basis_history: deque[float] = deque(maxlen=history_maxlen)
        self.sum_x = 0.0
        self.sum_x2 = 0.0
        
        self.spot_cvd_history: deque[float] = deque(maxlen=history_maxlen)
        self.perp_cvd_history: deque[float] = deque(maxlen=history_maxlen)
        self.perp_price_history: deque[float] = deque(maxlen=history_maxlen)
        
        self.slippage_tracker = SlippageRatioTracker(window=150, zscore_maxlen=history_maxlen)
        self.regime_filter = StatisticalRegimeFilter(lookback_bars=24, trend_threshold=0.55)
        
        self.last_spot_price = 0.0
        self.last_perp_price = 0.0
        self.running_spot_cvd = 0.0
        self.running_perp_cvd = 0.0

    def ingest_trade(self, is_spot: bool, price: float, qty: float, is_buy: bool, ts_sec: float) -> list[dict]:
        # Initialize timestamp on the very first trade
        if self.last_bucket_ts == 0.0:
            self.last_bucket_ts = ts_sec

        trade_vol = price * qty
        self.current_vol_usd += trade_vol
        cvd_delta = qty if is_buy else -qty
        
        state = self.current_state
        if is_spot:
            state.spot_price = (state.spot_price * state.spot_count + price) / (state.spot_count + 1)
            state.spot_count += 1
            self.last_spot_price = price
            self.running_spot_cvd += cvd_delta
            state.spot_cvd = self.running_spot_cvd
        else:
            state.perp_price = (state.perp_price * state.perp_count + price) / (state.perp_count + 1)
            state.perp_count += 1
            if price > state.perp_high:
                state.perp_high = price
            if price < state.perp_low:
                state.perp_low = price
            self.last_perp_price = price
            self.running_perp_cvd += cvd_delta
            state.perp_cvd = self.running_perp_cvd

        emitted = []
        while self.current_vol_usd >= self.bucket_vol_usd:
            res = self._process_bucket(self.current_state, ts_sec)
            if res:
                emitted.append(res)
                
            self.current_bucket_id += 1
            self.current_vol_usd -= self.bucket_vol_usd
            
            # Create a new bucket state seeded with the current transaction prices
            self.current_state = BucketState(
                bucket_id=self.current_bucket_id,
                spot_price=self.last_spot_price,
                perp_price=self.last_perp_price,
                perp_high=self.last_perp_price,
                perp_low=self.last_perp_price,
                spot_cvd=self.running_spot_cvd,
                perp_cvd=self.running_perp_cvd
            )
            
        return emitted

    def _process_bucket(self, state: BucketState, ts_sec: float) -> Optional[dict]:
        basis = 0.0
        z_score = 0.0
        
        # Only compute basis and z_score if both prices are present
        if state.spot_price > 0 and state.perp_price > 0:
            basis = state.perp_price - state.spot_price
            
            n = len(self.basis_history)
            if n >= 10:
                mean = self.sum_x / n
                var = (self.sum_x2 / n) - (mean * mean)
                std = math.sqrt(var) if var > 0 else 0.0
                if std > 0:
                    z_score = (basis - mean) / std

            if n == self.history_maxlen:
                oldest = self.basis_history[0]
                self.sum_x -= oldest
                self.sum_x2 -= oldest * oldest
                
            self.basis_history.append(basis)
            self.sum_x += basis
            self.sum_x2 += basis * basis
            
        self.spot_cvd_history.append(state.spot_cvd)
        self.perp_cvd_history.append(state.perp_cvd)
        self.perp_price_history.append(state.perp_price)
        
        # Macro Window (3000 buckets = 3000 * bucket_vol_usd)
        macro_spot_cvd_delta = state.spot_cvd - self.spot_cvd_history[0] if self.spot_cvd_history else 0.0
        macro_perp_cvd_delta = state.perp_cvd - self.perp_cvd_history[0] if self.perp_cvd_history else 0.0
        
        # Micro Burst Window (150 buckets = 150 * bucket_vol_usd)
        # We index backwards 150 items. If we don't have 150, we use the oldest available.
        micro_idx = max(0, len(self.spot_cvd_history) - 150)
        micro_spot_cvd_delta = state.spot_cvd - self.spot_cvd_history[micro_idx] if self.spot_cvd_history else 0.0
        micro_perp_cvd_delta = state.perp_cvd - self.perp_cvd_history[micro_idx] if self.perp_cvd_history else 0.0
        
        micro_slippage = 0.0
        slippage_zscore = 0.0
        
        # Only compute slippage if perp price is present and historical perp price is present
        if state.perp_price > 0:
            historical_perp_price = self.perp_price_history[micro_idx] if self.perp_price_history else 0.0
            if historical_perp_price > 0:
                micro_perp_price_delta = state.perp_price - historical_perp_price
                micro_slippage = abs(micro_perp_price_delta) / max(abs(micro_perp_cvd_delta), 1e-12)

            # Update the pure math slippage tracker
            self.slippage_tracker.update(price=state.perp_price, cvd=state.perp_cvd)
            slippage_zscore = self.slippage_tracker.ratio_zscore()

        # Compute Regime
        high = state.perp_high if state.perp_high != float('-inf') else state.perp_price
        low = state.perp_low if state.perp_low != float('inf') else state.perp_price
        regime_state = self.regime_filter.update(close_price=state.perp_price, high=high, low=low)

        elapsed_sec = ts_sec - self.last_bucket_ts
        self.last_bucket_ts = ts_sec

        return {
            "bucket_id": state.bucket_id,
            "ts_sec": ts_sec,
            "elapsed_sec": elapsed_sec,
            "spot_price": state.spot_price,
            "perp_price": state.perp_price,
            "basis": basis,
            "basis_z": z_score,
            "macro_spot_cvd_delta": macro_spot_cvd_delta,
            "macro_perp_cvd_delta": macro_perp_cvd_delta,
            "micro_spot_cvd_delta": micro_spot_cvd_delta,
            "micro_perp_cvd_delta": micro_perp_cvd_delta,
            "micro_slippage": micro_slippage,
            "slippage_zscore": slippage_zscore,
            "regime": regime_state.REGIME
        }

