import unittest
from unittest.mock import patch
from fastapi import HTTPException

import app


class ScannerApiGuardrailTests(unittest.TestCase):
    def test_rest_block_is_reported_before_pair_validation(self):
        blocked = {
            "blocked": True,
            "status": 418,
            "retry_in_seconds": 3600,
        }
        payload = {
            "mode": "Spot",
            "quote_asset": "USDT",
            "session": "full-spot",
            "timeframes": ["1m"],
            "strategies": ["trend_pullback"],
            "symbols": ["BTCUSDT"],
        }
        with patch.object(app.intraday_engine, "rest_health", return_value=blocked), \
             patch.object(app.intraday_engine, "universe", side_effect=AssertionError("must not call Binance metadata")):
            with self.assertRaises(HTTPException) as raised:
                app.v2_scan_start(payload)
        self.assertEqual(raised.exception.status_code, 503)
        self.assertIn("temporarily paused", str(raised.exception.detail))


if __name__ == "__main__":
    unittest.main()
