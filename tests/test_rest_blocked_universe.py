import unittest
from unittest.mock import patch
import app


class UniverseRestBlockTests(unittest.TestCase):
    def setUp(self):
        self.blocked = {
            "blocked": True, "status": 418, "retry_in_seconds": 1234,
            "reason": "test ban", "blocked_until": 9999999999999,
        }

    def test_universe_returns_503_when_blocked_without_cache(self):
        with patch.object(app.intraday_engine, "rest_health", return_value=self.blocked), \
             patch.dict(app.intraday_engine.CACHE, {}, clear=True):
            with self.assertRaises(app.HTTPException) as caught:
                app.v2_universe("Spot", "USDT")
        self.assertEqual(caught.exception.status_code, 503)
        self.assertEqual(caught.exception.detail["code"], "BINANCE_REST_BLOCKED")
        self.assertFalse(caught.exception.detail["scan_available"])
        self.assertEqual(caught.exception.detail["retry_in_seconds"], 1234)

    def test_universe_serves_cached_symbols_as_stale_not_scan_ready(self):
        with patch.object(app.intraday_engine, "rest_health", return_value=self.blocked), \
             patch.dict(app.intraday_engine.CACHE, {("Spot", "USDT"): (0, ["BTCUSDT", "ETHUSDT"])}, clear=True):
            result = app.v2_universe("Spot", "USDT")
        self.assertEqual(result["symbols"], ["BTCUSDT", "ETHUSDT"])
        self.assertTrue(result["stale"])
        self.assertFalse(result["scan_available"])
        self.assertEqual(result["count"], 2)


if __name__ == "__main__":
    unittest.main()
