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

    def test_normalized_score_does_not_depend_on_selected_strategy_count(self):
        self.assertEqual(scanner_engine.normalize_strategy_score([25]), 100)
        self.assertEqual(scanner_engine.normalize_strategy_score([25, 0]), 100)
        self.assertEqual(scanner_engine.normalize_strategy_score([25, 25, 25]), 100)
        self.assertEqual(scanner_engine.normalize_strategy_score([10, 25, 20]), 56)
        self.assertEqual(scanner_engine.normalize_strategy_score([]), 0)

    def test_futures_directions_match_spot_directional_logic(self):
        self.assertEqual(score_side(self.frame,"LONG"),score_side(self.frame,"BUY"))
        self.assertEqual(score_side(self.frame,"SHORT"),score_side(self.frame,"SELL"))

    def test_breakout_playbook_requires_a_real_directional_trigger(self):
        ok, reason = scanner_engine.entry_trigger(self.frame, "LONG", "breakout_volume")
        self.assertTrue(ok)
        self.assertEqual(reason, "confirmed_breakout")
        no_break = self.frame.copy()
        no_break["prior_hi"] = no_break["close"] + 1
        ok, reason = scanner_engine.entry_trigger(no_break, "LONG", "breakout_volume")
        self.assertFalse(ok)
        self.assertIsNone(reason)

    def test_futures_long_and_short_triggers_are_directional(self):
        long_ok, _ = scanner_engine.entry_trigger(self.frame, "LONG", "trend_pullback")
        short_ok, _ = scanner_engine.entry_trigger(self.frame, "SHORT", "trend_pullback")
        self.assertTrue(long_ok)
        self.assertFalse(short_ok)

    def test_failed_breakout_component_uses_correct_direction(self):
        frame = self.frame.copy()
        frame.loc[75, "low"] = frame.loc[75, "prior_lo"] - 0.2
        frame.loc[75, "close"] = frame.loc[75, "prior_lo"] + 0.1
        frame.loc[75, "open"] = frame.loc[75, "close"] - 0.1
        frame.loc[75, "high"] = frame.loc[75, "prior_hi"] - 0.05
        long_score = score_side(frame, "LONG")["failed_breakout"]
        short_score = score_side(frame, "SHORT")["failed_breakout"]
        self.assertGreater(long_score, short_score)

class PairSelectionTests(unittest.TestCase):
    @patch("candle_streams.is_fresh", return_value=True)
    @patch("candle_streams.get_rows", return_value=[["candle"] for _ in range(55)])
    @patch("scanner_engine.scan_pair")
    @patch("candle_streams.subscribe_universe")
    @patch("scanner_engine.snapshot")
    @patch("scanner_engine.get_json")
    @patch("scanner_engine.universe", return_value=["BTCUSDT", "ETHUSDT", "SOLUSDT"])
    def test_selected_pairs_limit_scan_without_changing_universe(self, mock_universe, mock_get_json, mock_snapshot, mock_ws, mock_scan, mock_rows, mock_fresh):
        mock_snapshot.return_value = (
            {s: {"lastPrice": 1, "quoteVolume": 1000000} for s in ["BTCUSDT", "ETHUSDT", "SOLUSDT"]},
            {s: {"bidPrice": 1, "askPrice": 1.001} for s in ["BTCUSDT", "ETHUSDT", "SOLUSDT"]},
            {},
        )
        mock_ws.return_value = ["BTCUSDT", "ETHUSDT"]
        mock_get_json.side_effect = AssertionError("REST must not be called")
        mock_scan.side_effect = lambda mode, quote, symbol, *args, **kwargs: [{"symbol": symbol}]
        result = scanner_engine.run_scan(
            "Spot", "USDT", ["1m"], ["trend_pullback"], 1000, .5, 3, 65,
            selected_symbols=["ethusdt", "BTCUSDT", "ETHUSDT"],
        )
        self.assertEqual(result["universe_pairs"], 3)
        self.assertEqual(result["total_pairs"], 2)
        self.assertEqual(result["processed"], 2)
        self.assertEqual({x["symbol"] for x in result["signals"]}, {"BTCUSDT", "ETHUSDT"})
        mock_get_json.assert_not_called()

    @patch("scanner_engine.universe", return_value=["BTCUSDT", "ETHUSDT"])
    def test_rejects_unknown_selected_pair(self, _universe):
        with self.assertRaisesRegex(ValueError, "not active"):
            scanner_engine.run_scan(
                "Spot", "USDT", ["1m"], ["trend_pullback"], 1000, .5, 3, 65,
                selected_symbols=["NOTREALUSDT"],
            )

if __name__ == "__main__":
    unittest.main()
