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


if __name__ == "__main__":
    unittest.main()
