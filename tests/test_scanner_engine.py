import unittest
from unittest.mock import patch
import numpy as np
import pandas as pd
import scanner_engine
from scanner_engine import score_side

class ScoringTests(unittest.TestCase):
    def setUp(self):
        n=80
        close=np.linspace(100,120,n)
        self.frame=pd.DataFrame({
            "time":np.arange(n,dtype=np.int64)*60_000,
            "open":close-.2,"high":close+.5,"low":close-.5,"close":close,
            "ema9":close-.1,"ema20":close-.3,"ema50":close-.5,
            "rsi":60.0,"volx":1.5,"buyratio":.6,"atr":1.0,
            "prior_hi":close-.2,"prior_lo":close-2,
            "swing_hi":close-.1,"swing_lo":close-1,
            "vwap":close-.2,"adx":25.0
        })

    def test_component_scores_are_bounded(self):
        for side in ("BUY","SELL","LONG","SHORT"):
            scores=score_side(self.frame,side)
            self.assertTrue(scores)
            self.assertTrue(all(0 <= value <= 25 for value in scores.values()))
            self.assertEqual(scores["anchored_vwap"], 0.0)

    def test_futures_directions_match_spot_directional_logic(self):
        self.assertEqual(score_side(self.frame,"LONG"),score_side(self.frame,"BUY"))
        self.assertEqual(score_side(self.frame,"SHORT"),score_side(self.frame,"SELL"))

class PairSelectionTests(unittest.TestCase):
    @patch("scanner_engine.scan_pair")
    @patch("candle_streams.subscribe_universe")
    @patch("scanner_engine.snapshot")
    @patch("scanner_engine.get_json")
    @patch("scanner_engine.universe", return_value=["BTCUSDT", "ETHUSDT", "SOLUSDT"])
    def test_selected_pairs_limit_scan_without_changing_universe(self, mock_universe, mock_snapshot, mock_get_json, mock_ws, mock_scan):
        mock_snapshot.return_value = (
            {s: {"lastPrice": 1, "quoteVolume": 1000000} for s in ["BTCUSDT", "ETHUSDT", "SOLUSDT"]},
            {s: {"bidPrice": 1, "askPrice": 1.001} for s in ["BTCUSDT", "ETHUSDT", "SOLUSDT"]},
            {},
        )
        mock_ws.return_value = ["BTCUSDT", "ETHUSDT"]
        mock_get_json.return_value = [[i, "1", "2", "0.5", "1.5", "10", i+59999, "15", 10, "6", "9", "0"] for i in range(100)]
        mock_scan.side_effect = lambda mode, quote, symbol, *args, **kwargs: [{"symbol": symbol}]
        result = scanner_engine.run_scan(
            "Spot", "USDT", ["1m"], ["trend_pullback"], 1000, .5, 3, 65,
            selected_symbols=["ethusdt", "BTCUSDT", "ETHUSDT"],
        )
        self.assertEqual(result["universe_pairs"], 3)
        self.assertEqual(result["total_pairs"], 2)
        self.assertEqual(result["processed"], 2)
        self.assertEqual({x["symbol"] for x in result["signals"]}, {"BTCUSDT", "ETHUSDT"})

    @patch("scanner_engine.universe", return_value=["BTCUSDT", "ETHUSDT"])
    def test_rejects_unknown_selected_pair(self, _universe):
        with self.assertRaisesRegex(ValueError, "not active"):
            scanner_engine.run_scan(
                "Spot", "USDT", ["1m"], ["trend_pullback"], 1000, .5, 3, 65,
                selected_symbols=["NOTREALUSDT"],
            )

if __name__ == "__main__":
    unittest.main()
