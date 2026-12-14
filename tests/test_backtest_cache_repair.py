import unittest
import numpy as np
import pandas as pd
import backtest_180d


class HistoricalCacheRepairTests(unittest.TestCase):
    def test_empty_cache_requests_full_window(self):
        self.assertEqual(backtest_180d.missing_candle_ranges([], 0, 180000), [(0, 180000)])

    def test_repairs_single_minute_leading_trailing_and_internal_gaps(self):
        # Expected minute opens: 0, 60k, 120k, 180k, 240k, 300k
        # Cache has first, third, fourth, and fifth; it misses 60k and final 300k.
        times = np.array([0, 120000, 180000, 240000], dtype=np.int64)
        self.assertEqual(
            backtest_180d.missing_candle_ranges(times, 0, 360000),
            [(60000, 120000), (300000, 360000)],
        )

    def test_repairs_multiple_internal_gaps_without_overlapping_present_bars(self):
        times = np.array([60000, 120000, 300000, 420000], dtype=np.int64)
        self.assertEqual(
            backtest_180d.missing_candle_ranges(times, 60000, 480000),
            [(180000, 300000), (360000, 420000)],
        )

    def test_one_minute_scalping_stop_floor_is_lower_than_intraday(self):
        bars = pd.DataFrame({
            "open_time": [0, 60000],
            "high": [100.1, 100.1],
            "low": [99.9, 99.9],
            "close": [100.0, 100.0],
        })
        scalp = backtest_180d.trade_sim(
            bars, 0, "LONG", 100.0, 0.01, "1m",
            0.0, 0.0, 1000.0, 0.5, 1,
        )
        intraday = backtest_180d.trade_sim(
            bars, 0, "LONG", 100.0, 0.01, "5m",
            0.0, 0.0, 1000.0, 0.5, 1,
        )
        self.assertAlmostEqual(scalp["stop"], 99.92, places=6)
        self.assertAlmostEqual(intraday["stop"], 99.85, places=6)


if __name__ == "__main__":
    unittest.main()
