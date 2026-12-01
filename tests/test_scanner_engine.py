import unittest
import numpy as np
import pandas as pd
from scanner_engine import score_side

class ScoringTests(unittest.TestCase):
    def setUp(self):
        n=80
        close=np.linspace(100,120,n)
        self.frame=pd.DataFrame({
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
            self.assertEqual(set(scores),{
                "trend_pullback","vwap_reclaim","breakout_volume",
                "liquidity_fvg","fib_retest","momentum_flow"
            })
            self.assertTrue(all(0 <= value <= 25 for value in scores.values()))

    def test_futures_directions_match_spot_directional_logic(self):
        self.assertEqual(score_side(self.frame,"LONG"),score_side(self.frame,"BUY"))
        self.assertEqual(score_side(self.frame,"SHORT"),score_side(self.frame,"SELL"))

if __name__ == "__main__":
    unittest.main()
