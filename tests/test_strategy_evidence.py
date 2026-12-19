import unittest
from unittest.mock import patch
import pandas as pd
import scanner_engine


class StrategyEvidenceTests(unittest.TestCase):
    def test_only_real_strategy_triggers_are_labelled_triggered(self):
        frame = pd.DataFrame([{"close": 100.0}])
        selected = ["vwap_reclaim", "breakout_volume", "trend_pullback"]
        parts = {"vwap_reclaim": 18, "breakout_volume": 12, "trend_pullback": 0}

        def trigger(_frame, _side, strategy):
            return {
                "vwap_reclaim": (True, "confirmed_vwap_reclaim"),
                "breakout_volume": (False, None),
                "trend_pullback": (False, None),
            }[strategy]

        with patch("scanner_engine.entry_trigger", side_effect=trigger):
            evidence = scanner_engine.strategy_evidence_for(frame, "BUY", selected, parts)

        self.assertEqual([x["strategy"] for x in evidence if x["triggered"]], ["vwap_reclaim"])
        self.assertEqual(evidence[0]["classification"], "TRIGGERED")
        self.assertEqual(evidence[1]["classification"], "SCORING EVIDENCE")
        self.assertEqual(evidence[2]["classification"], "NO CURRENT EVIDENCE")
        self.assertFalse(evidence[1]["triggered"])
        self.assertIsNone(evidence[1]["trigger_reason"])


if __name__ == "__main__":
    unittest.main()
