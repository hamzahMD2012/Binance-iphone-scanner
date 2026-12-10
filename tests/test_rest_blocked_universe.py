import time
import unittest
from unittest.mock import patch

import app
import market_streams


class WebsocketUniverseTests(unittest.TestCase):
    def test_universe_uses_live_ticker_cache_even_when_rest_is_blocked(self):
        now = int(time.time() * 1000)
        with patch.object(app.intraday_engine, "universe", return_value=["BTCUSDT", "ETHUSDT"]), \
             patch.object(market_streams, "snapshot", return_value={
                 "connected": True, "updated_at": now
             }), \
             patch.object(app.intraday_engine, "rest_health", side_effect=AssertionError("REST health must not gate pair discovery")):
            result = app.v2_universe("Spot", "USDT")

        self.assertEqual(result["symbols"], ["BTCUSDT", "ETHUSDT"])
        self.assertTrue(result["scan_available"])
        self.assertTrue(result["rest_independent"])
        self.assertEqual(result["market_data_source"], "public all-market WebSocket ticker cache")


if __name__ == "__main__":
    unittest.main()
