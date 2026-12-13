import unittest
import pandas as pd
import backtest_180d


class FuturesFundingTests(unittest.TestCase):
    def setUp(self):
        self.bars = pd.DataFrame({
            "open_time": [0, 60_000, 120_000],
            "high": [101.0, 101.0, 101.0],
            "low": [99.0, 99.0, 99.0],
            "close": [100.0, 100.0, 100.0],
        })

    def test_positive_funding_is_paid_by_long_and_received_by_short(self):
        event = [{"fundingTime": 60_000, "fundingRate": 0.001}]
        long_trade = backtest_180d.trade_sim(
            self.bars, 0, "LONG", 100.0, 10.0, "Scalping",
            0.0, 0.0, 1000.0, 0.5, 1, funding_events=event,
        )
        short_trade = backtest_180d.trade_sim(
            self.bars, 0, "SHORT", 100.0, 10.0, "Scalping",
            0.0, 0.0, 1000.0, 0.5, 1, funding_events=event,
        )
        self.assertLess(long_trade["funding_pnl"], 0)
        self.assertGreater(short_trade["funding_pnl"], 0)
        self.assertEqual(long_trade["funding_events"], 1)
        self.assertAlmostEqual(long_trade["funding_pnl"], -0.05, places=6)

    def test_negative_funding_reverses_payment_direction(self):
        event = [{"fundingTime": 60_000, "fundingRate": -0.001}]
        trade = backtest_180d.trade_sim(
            self.bars, 0, "LONG", 100.0, 10.0, "Scalping",
            0.0, 0.0, 1000.0, 0.5, 1, funding_events=event,
        )
        self.assertGreater(trade["funding_pnl"], 0)

    def test_target_one_is_only_partially_exited_once(self):
        bars = pd.DataFrame({
            "open_time": [0, 60_000, 120_000],
            "high": [111.0, 111.0, 111.0],
            "low": [100.0, 100.0, 100.0],
            "close": [105.0, 105.0, 105.0],
        })
        trade = backtest_180d.trade_sim(
            bars, 0, "LONG", 100.0, 10.0, "Scalping",
            0.0, 0.0, 1000.0, 1.0, 1,
        )
        # Half exits at +10; the remaining half exits at the final +5 close.
        self.assertAlmostEqual(trade["pnl"], 7.5, places=6)

    def test_strategy_signal_timeframes_use_their_own_close_boundaries(self):
        self.assertEqual(backtest_180d.SIGNAL_TIMEFRAMES, {\"Intraday\": \"5m\", \"Scalping\": \"1m\"})
        self.assertTrue(backtest_180d.is_timeframe_close(300_000, 300_000))
        self.assertFalse(backtest_180d.is_timeframe_close(240_000, 300_000))
        self.assertTrue(backtest_180d.is_timeframe_close(240_000, 60_000))

    def test_latest_closed_index_excludes_unclosed_higher_timeframe_bar(self):
        opens = [0, 300_000, 600_000]
        self.assertEqual(backtest_180d.latest_closed_index(opens, 299_999, 300_000), -1)
        self.assertEqual(backtest_180d.latest_closed_index(opens, 300_000, 300_000), 0)
        self.assertEqual(backtest_180d.latest_closed_index(opens, 600_000, 300_000), 1)


if __name__ == "__main__":
    unittest.main()
