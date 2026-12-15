import unittest
from unittest.mock import patch
import app


class UniverseWebSocketTests(unittest.TestCase):
    def test_universe_uses_live_websocket_cache_even_when_rest_is_blocked(self):
        with patch.object(app.intraday_engine, "rest_health", return_value={
            "blocked": True, "status": 418, "retry_in_seconds": 1234
        }), patch.object(app.intraday_engine, "universe", return_value=["BTCUSDT", "ETHUSDT"]):
            result = app.v2_universe("Spot", "USDT")
        self.assertEqual(result["symbols"], ["BTCUSDT", "ETHUSDT"])
        self.assertEqual(result["source"], "public_websocket")
        self.assertEqual(result["rest_requests"], 0)
        self.assertTrue(result["scan_available"])


if __name__ == "__main__":
    unittest.main()
