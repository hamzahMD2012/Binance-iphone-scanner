import unittest
import time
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

    def test_rest_seed_can_mark_history_fresh_for_initial_scoring(self):
        key=("Spot","SEEDTESTUSDT","5m")
        with candle_streams.LOCK:
            candle_streams.CACHE.pop(key,None)
            candle_streams.LAST_WS.pop(key,None)
        candle_streams.seed(*key, [[1700000000000,"1","2","0.5","1.5","10",1700000299999,"15",10,"6","9","0"]]*60)
        self.assertFalse(candle_streams.is_fresh(*key))
        candle_streams.mark_seeded(*key)
        self.assertTrue(candle_streams.is_fresh(*key))
        with candle_streams.LOCK:
            candle_streams.CACHE.pop(key,None)
            candle_streams.LAST_WS.pop(key,None)

    def test_live_feed_symbol_ranking_uses_cached_quote_volume_without_rest(self):
        now=int(time.time()*1000)
        feed={"prices":[
            {"symbol":"LOWUSDT","quote_volume_24h":"100","received_at":now},
            {"symbol":"HIGHUSDT","quote_volume_24h":"900","received_at":now},
            {"symbol":"STALEUSDT","quote_volume_24h":"9999","received_at":now-120000},
        ]}
        symbols,priorities=candle_streams.symbols_from_live_feed(feed)
        self.assertEqual(symbols,["HIGHUSDT","LOWUSDT"])
        self.assertEqual(priorities["HIGHUSDT"],900)

    def test_live_feed_ranking_excludes_unsupported_quote_assets_and_leveraged_tokens(self):
        now=int(time.time()*1000)
        feed={"prices":[
            {"symbol":"BTCUSDT","quote_volume_24h":"100","received_at":now},
            {"symbol":"BTCTRY","quote_volume_24h":"9000","received_at":now},
            {"symbol":"BTCFDUSD","quote_volume_24h":"8000","received_at":now},
            {"symbol":"BTCUPUSDT","quote_volume_24h":"7000","received_at":now},
            {"symbol":"BTCUSDC","quote_volume_24h":"200","received_at":now},
        ]}
        spot, _=candle_streams.symbols_from_live_feed(feed, mode="Spot")
        futures, _=candle_streams.symbols_from_live_feed(feed, mode="Futures")
        self.assertEqual(spot,["BTCUSDC","BTCUSDT"])
        self.assertEqual(futures,["BTCUSDC","BTCUSDT"])

    def test_unrecognized_interval_is_ignored(self):
        payload = {"s":"BTCUSDT","k":{"i":"1s","t":1700000000000}}
        candle_streams._update("Spot", payload)
        self.assertIsNone(candle_streams.get_rows("Spot", "BTCUSDT", "1s"))

if __name__ == "__main__":
    unittest.main()
