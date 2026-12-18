#!/usr/bin/env python3
import unittest
import math
from ai_whale_detector.quant.cvd_engine import CVDAccumulator, CVDWindow, SlippageRatioTracker, CVDSnapshot
from ai_whale_detector.quant.ofi_scanner import OFIState, OFITracker, OFIZScoreTracker, compute_ofi
from ai_whale_detector.quant.tick_aggregator import BookAggregator, TradeAggregator

class TestCVDEngine(unittest.TestCase):
    def test_cvd_accumulator(self):
        acc = CVDAccumulator()
        self.assertEqual(acc.cvd, 0.0)
        self.assertEqual(acc.volume, 0.0)
        self.assertEqual(acc.vwap, 0.0)

        # Update buy trade
        acc.update(price=100.0, qty=2.0, is_taker_buy=True)
        self.assertEqual(acc.cvd, 2.0)
        self.assertEqual(acc.volume, 2.0)
        self.assertEqual(acc.last_price, 100.0)
        self.assertEqual(acc.vwap, 100.0)

        # Update sell trade
        acc.update(price=99.0, qty=1.0, is_taker_buy=False)
        self.assertEqual(acc.cvd, 1.0)
        self.assertEqual(acc.volume, 3.0)
        self.assertEqual(acc.last_price, 99.0)
        # vwap = (100*2 + 99*1) / 3 = 99.6666...
        self.assertAlmostEqual(acc.vwap, 299.0 / 3.0)

        # Snapshot
        snap = acc.snapshot(timestamp=12345.67)
        self.assertEqual(snap.timestamp, 12345.67)
        self.assertEqual(snap.price, 99.0)
        self.assertEqual(snap.cvd, 1.0)
        self.assertEqual(snap.volume, 3.0)

        # Reset
        acc.reset()
        self.assertEqual(acc.cvd, 0.0)
        self.assertEqual(acc.volume, 0.0)
        self.assertEqual(acc.vwap, 0.0)

    def test_cvd_window(self):
        win = CVDWindow(maxlen=3)
        win.push(CVDSnapshot(timestamp=1.0, price=10.0, cvd=1.0, volume=1.0))
        win.push(CVDSnapshot(timestamp=2.0, price=8.0, cvd=0.0, volume=2.0))
        win.push(CVDSnapshot(timestamp=3.0, price=9.0, cvd=2.0, volume=3.0))

        self.assertEqual(len(win), 3)
        self.assertEqual(win.price_min(), 8.0)
        self.assertEqual(win.price_max(), 10.0)
        self.assertEqual(win.snapshot_at_price_min().timestamp, 2.0)

        # is_cvd_higher_low vs bottom cvd of -0.5
        self.assertTrue(win.is_cvd_higher_low(prev_bottom_cvd=-0.5))
        # vs bottom cvd of 3.0 (latest is 2.0)
        self.assertFalse(win.is_cvd_higher_low(prev_bottom_cvd=3.0))

        # test linear slope (xs = [0, 1, 2], ys = [1, 0, 2])
        # mean_x = 1.0, mean_y = 1.0
        # num = (0-1)*(1-1) + (1-1)*(0-1) + (2-1)*(2-1) = 0 + 0 + 1 = 1
        # den = (0-1)^2 + (1-1)^2 + (2-1)^2 = 1 + 0 + 1 = 2
        # slope = 1 / 2 = 0.5
        self.assertAlmostEqual(win.cvd_trend_slope(), 0.5)

    def test_slippage_ratio_tracker(self):
        tracker = SlippageRatioTracker(window=5)
        # R = |price[-1] - price[0]| / |cvd[-1] - cvd[0]|
        tracker.update(price=100.0, cvd=10.0)
        tracker.update(price=101.0, cvd=20.0)
        self.assertEqual(tracker.n_samples, 2)
        # ΔPrice = 1.0, ΔCVD = 10.0 => R = 0.1
        self.assertAlmostEqual(tracker.current_ratio(), 0.1)

        tracker.update(price=101.0, cvd=50.0)
        # ΔPrice = 1.0 (101.0 - 100.0), ΔCVD = 40.0 (50.0 - 10.0) => R = 0.025
        self.assertAlmostEqual(tracker.current_ratio(), 0.025)
        self.assertTrue(tracker.is_absorbing(threshold=0.05))


class TestOFIScanner(unittest.TestCase):
    def test_ofi_state_and_compute(self):
        # bids descending price, asks ascending price
        bids1 = [(100.0, 10.0), (99.9, 20.0), (99.8, 30.0)]
        asks1 = [(100.1, 15.0), (100.2, 25.0), (100.3, 35.0)]

        state1 = OFIState.from_levels(bids1, asks1, top_n=3)
        self.assertEqual(state1.total_bid_qty(), 60.0)
        self.assertEqual(state1.total_ask_qty(), 75.0)

        # Reinforce bids, thin asks
        bids2 = [(100.0, 15.0), (99.9, 22.0), (99.8, 31.0)] # total bids = 68 (d_bid = +8)
        asks2 = [(100.1, 10.0), (100.2, 25.0), (100.3, 32.0)] # total asks = 67 (d_ask = -8)

        state2 = OFIState.from_levels(bids2, asks2, top_n=3)
        # ofi = (d_bid - d_ask) / (|d_bid| + |d_ask|) = (8 - (-8)) / (8 + 8) = 16/16 = 1.0
        ofi = compute_ofi(state1, state2)
        self.assertAlmostEqual(ofi, 1.0)

    def test_ofi_tracker_zscore(self):
        # Create a tracker and update it to warm it up
        tracker = OFITracker(top_n=3, maxlen=10)
        bids = [(100.0, 10.0), (99.9, 10.0), (99.8, 10.0)]
        asks = [(100.1, 10.0), (100.2, 10.0), (100.3, 10.0)]

        # First update returns None
        self.assertIsNone(tracker.update(bids, asks))

        # Perform updates with small random shifts to build variance
        for i in range(10):
            # alternating buy/sell pressure
            shift = 1.0 if i % 2 == 0 else -1.0
            new_bids = [(100.0, 10.0 + shift), (99.9, 10.0), (99.8, 10.0)]
            new_asks = [(100.1, 10.0 - shift), (100.2, 10.0), (100.3, 10.0)]
            tracker.update(new_bids, new_asks)

        self.assertEqual(tracker.n_samples, 10)
        z = tracker.zscore()
        self.assertTrue(isinstance(z, float))


class TestTickAggregator(unittest.TestCase):
    def test_trade_aggregator(self):
        agg = TradeAggregator(interval_s=60.0)
        # Ticks before interval closes return None
        self.assertIsNone(agg.update(100.0, 1.0, True, 10.0))
        self.assertIsNone(agg.update(101.0, 2.0, True, 20.0))
        self.assertIsNone(agg.update(99.0, 1.5, False, 30.0))
        self.assertEqual(agg.pending_count, 3)

        # Tick at 70.0 >= 10.0 + 60.0 completes the bar
        res = agg.update(102.0, 3.0, True, 70.0)
        self.assertIsNotNone(res)
        self.assertEqual(res.timestamp, 70.0)
        self.assertEqual(res.open_price, 100.0)
        self.assertEqual(res.high_price, 101.0)
        self.assertEqual(res.low_price, 99.0)
        self.assertEqual(res.close_price, 99.0)  # Close of the FIRST interval was 99.0
        self.assertEqual(res.total_volume, 4.5)  # 1.0 + 2.0 + 1.5
        self.assertEqual(res.net_cvd_delta, 1.5) # 1.0 + 2.0 - 1.5

        # The new tick (102.0) is accumulated into the next bar
        self.assertEqual(agg.pending_count, 1)

    def test_book_aggregator(self):
        agg = BookAggregator(interval_s=60.0)
        b1 = [(100.0, 10.0)]
        a1 = [(101.0, 10.0)]
        self.assertIsNone(agg.update(b1, a1, 10.0))
        
        b2 = [(100.5, 5.0)]
        a2 = [(100.8, 5.0)]
        self.assertIsNone(agg.update(b2, a2, 30.0))

        # Update at 70.0 completes the interval and emits the snapshot at boundary (b3, a3)
        b3 = [(99.0, 1.0)]
        a3 = [(102.0, 1.0)]
        res = agg.update(b3, a3, 70.0)
        self.assertIsNotNone(res)
        self.assertEqual(res.bids, b3)
        self.assertEqual(res.asks, a3)

from ai_whale_detector.quant.regime_filter import StatisticalRegimeFilter

class TestRegimeFilter(unittest.TestCase):
    def test_regime_filter_cold_start(self):
        f = StatisticalRegimeFilter(lookback_bars=24, trend_threshold=0.55)
        for i in range(24):
            res = f.update(100.0, 101.0, 99.0)
            self.assertEqual(res.REGIME, "RANGING")
            self.assertEqual(res.efficiency_ratio, 0.0)

    def test_regime_filter_trending_bear(self):
        f = StatisticalRegimeFilter(lookback_bars=10, trend_threshold=0.55)
        # Simulate a straight down linear cascade
        price = 100.0
        for i in range(11):
            res = f.update(price, price + 0.5, price - 0.5)
            price -= 2.0
            
        self.assertEqual(res.REGIME, "TRENDING_BEAR")
        self.assertAlmostEqual(res.efficiency_ratio, 1.0, places=2)

    def test_regime_filter_ranging(self):
        f = StatisticalRegimeFilter(lookback_bars=10, trend_threshold=0.55)
        # Simulate alternating chop
        prices = [100.0, 102.0, 98.0, 101.0, 99.0, 100.5, 99.5, 101.0, 99.0, 100.0, 100.5]
        for p in prices:
            res = f.update(p, p + 1.0, p - 1.0)
            
        self.assertEqual(res.REGIME, "RANGING")
        self.assertTrue(res.efficiency_ratio < 0.55)

from ai_whale_detector.quant.atr_tracker import ATRTracker

class TestATRTracker(unittest.TestCase):
    def test_warmup_phase(self):
        atr = ATRTracker(period=3)
        # Not warmed up yet
        self.assertFalse(atr.is_warmed_up())
        self.assertIsNone(atr.current_atr())
        self.assertEqual(atr.atr_ratio(), 1.0)  # Neutral fallback

        # Feed 2 bars — still not warmed up
        atr.update(high=105.0, low=95.0, close=100.0)
        atr.update(high=106.0, low=94.0, close=101.0)
        self.assertFalse(atr.is_warmed_up())
        self.assertEqual(atr.n_bars, 2)

    def test_atr_calculation(self):
        atr = ATRTracker(period=3)
        # Bar 1: TR = 105 - 95 = 10
        atr.update(high=105.0, low=95.0, close=100.0)
        # Bar 2: TR = max(106-94, |106-100|, |94-100|) = max(12, 6, 6) = 12
        atr.update(high=106.0, low=94.0, close=101.0)
        # Bar 3: TR = max(103-97, |103-101|, |97-101|) = max(6, 2, 4) = 6
        result = atr.update(high=103.0, low=97.0, close=99.0)

        # First ATR = simple average = (10 + 12 + 6) / 3 = 9.333...
        self.assertTrue(atr.is_warmed_up())
        self.assertAlmostEqual(result, 28.0 / 3.0, places=4)

    def test_atr_ratio_scaling(self):
        atr = ATRTracker(period=3, ratio_floor=0.5, ratio_cap=3.0)
        # Warm up with stable bars: TR = 10 each
        atr.update(high=105.0, low=95.0, close=100.0)
        atr.update(high=105.0, low=95.0, close=100.0)
        atr.update(high=105.0, low=95.0, close=100.0)
        # ATR = 10.0, current_TR = 10.0, ratio = 10/10 = 1.0
        self.assertAlmostEqual(atr.atr_ratio(), 1.0, places=2)

        # Now feed a very volatile bar: TR = 30
        atr.update(high=115.0, low=85.0, close=100.0)
        # ATR smoothed = (2 * 10 + 30) / 3 = 16.667
        # ratio = 30 / 16.667 = 1.8
        ratio = atr.atr_ratio()
        self.assertGreater(ratio, 1.5)
        self.assertLess(ratio, 2.0)

    def test_atr_ratio_clamping(self):
        atr = ATRTracker(period=3, ratio_floor=0.5, ratio_cap=3.0)
        # Warm up with tiny bars
        atr.update(high=100.1, low=99.9, close=100.0)
        atr.update(high=100.1, low=99.9, close=100.0)
        atr.update(high=100.1, low=99.9, close=100.0)
        # ATR = 0.2

        # Feed an extremely volatile bar: TR = 20 (100x the ATR!)
        atr.update(high=110.0, low=90.0, close=100.0)
        # Raw ratio would be very high, but capped at 3.0
        self.assertAlmostEqual(atr.atr_ratio(), 3.0, places=0)  # Close to cap

    def test_reset(self):
        atr = ATRTracker(period=3)
        atr.update(high=105.0, low=95.0, close=100.0)
        atr.update(high=105.0, low=95.0, close=100.0)
        atr.update(high=105.0, low=95.0, close=100.0)
        self.assertTrue(atr.is_warmed_up())
        atr.reset()
        self.assertFalse(atr.is_warmed_up())
        self.assertEqual(atr.n_bars, 0)


class TestSlippageZScore(unittest.TestCase):
    def test_zscore_warmup(self):
        tracker = SlippageRatioTracker(window=5, zscore_maxlen=100)
        tracker.update(price=100.0, cvd=10.0)
        tracker.update(price=101.0, cvd=20.0)
        # With only 2 samples, z-score may be non-zero but dynamic detection
        # should still return False due to min_samples requirement
        self.assertFalse(tracker.is_absorbing_dynamic(trigger_z=-2.0, min_samples=30))

    def test_zscore_detects_low_slippage(self):
        tracker = SlippageRatioTracker(window=5, zscore_maxlen=300)
        # Feed many "normal" ratio updates (moderate slippage)
        cvd = 0.0
        price = 100.0
        for i in range(50):
            price += 0.5  # Price moves
            cvd += 5.0    # CVD moves proportionally → ratio ~ 0.1
            tracker.update(price=price, cvd=cvd)

        # Now simulate whale absorption: massive CVD change, tiny price change
        for i in range(10):
            price += 0.01   # Price barely moves
            cvd += 100.0    # Massive volume absorbed
            tracker.update(price=price, cvd=cvd)

        # The z-score should be very negative (slippage is abnormally low)
        z = tracker.ratio_zscore()
        self.assertLess(z, 0.0)  # Should be negative
        self.assertTrue(tracker.n_zscore_samples >= 30)

    def test_zscore_dual_buffer_fallback(self):
        tracker = SlippageRatioTracker(window=5, zscore_maxlen=50)
        # 1. Warm up the first batch (50 samples)
        for i in range(50):
            tracker.update(price=100.0 + i, cvd=10.0 + i)
        
        self.assertEqual(tracker.n_zscore_samples, 50)
        
        # 2. Trigger the batch reset
        tracker.update(price=151.0, cvd=61.0)
        
        # Current batch should now be 1, but we should have a prior snapshot
        self.assertEqual(tracker.n_zscore_samples, 1)
        self.assertEqual(tracker._prior_ratio_n, 50)
        
        # 3. Dynamic absorption should still use the prior 50 samples
        # meaning it won't fail the min_samples=30 check
        # Since ratio hasn't changed much, it's not absorbing, but it shouldn't
        # fail purely due to sample count.
        tracker.is_absorbing_dynamic(trigger_z=-2.0, min_samples=30)


if __name__ == "__main__":
    unittest.main()
