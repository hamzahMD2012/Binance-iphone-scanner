import unittest
import candle_streams

class CandleStreamSafetyTests(unittest.TestCase):
    def test_futures_health_has_connection_counter(self):
        health = candle_streams.health("Futures")
        self.assertIn("connected_shards", health)
        self.assertEqual(health["connections"], 0)

    def test_kline_update_marks_only_received_symbol_timeframe_fresh(self):
        payload = {
            "s": "BTCUSDT",
            "k": {
                "i": "1m", "t": 1700000000000, "o": "1", "h": "2",
                "l": "0.5", "c": "1.5", "v": "10", "T": 1700000059999,
                "q": "15", "n": 10, "V": "6", "Q": "9"
            }
        }
        candle_streams._update("Futures", payload)
        self.assertTrue(candle_streams.is_fresh("Futures", "BTCUSDT", "1m"))
        self.assertFalse(candle_streams.is_fresh("Futures", "ETHUSDT", "1m"))
        rows = candle_streams.get_rows("Futures", "BTCUSDT", "1m")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], 1700000000000)

    def test_unrecognized_interval_is_ignored(self):
        payload = {"s":"BTCUSDT","k":{"i":"1s","t":1700000000000}}
        candle_streams._update("Spot", payload)
        self.assertIsNone(candle_streams.get_rows("Spot", "BTCUSDT", "1s"))

if __name__ == "__main__":
    unittest.main()
