import unittest
from unittest.mock import patch
import time

import scanner_engine
import candle_streams


def make_rows(count=100):
    rows=[]
    for i in range(count):
        price=100+i*0.1
        rows.append([
            1_700_000_000_000+i*60_000, str(price), str(price+1),
            str(price-1), str(price+0.2), "100", 1_700_000_059_999+i*60_000,
            "10000", 20, "60", "6000", "0"
        ])
    return rows


class CandleCacheRoutingTests(unittest.TestCase):
    def setUp(self):
        self.key=("Spot","BTCUSDT","1m")
        with candle_streams.LOCK:
            candle_streams.CACHE.pop(self.key,None)
            candle_streams.LAST_WS.pop(self.key,None)

    def tearDown(self):
        with candle_streams.LOCK:
            candle_streams.CACHE.pop(self.key,None)
            candle_streams.LAST_WS.pop(self.key,None)

    def test_fresh_websocket_candles_are_used_without_rest(self):
        candle_streams.seed(*self.key, make_rows())
        with candle_streams.LOCK:
            candle_streams.LAST_WS[self.key]=int(time.time()*1000)
        with patch.object(scanner_engine, "get_json") as rest:
            frame=scanner_engine.candles("Spot","BTCUSDT","1m")
        rest.assert_not_called()
        self.assertIsNotNone(frame)
        self.assertGreaterEqual(len(frame), 50)

    def test_stale_websocket_candles_use_shared_rest_fallback(self):
        candle_streams.seed(*self.key, make_rows())
        with candle_streams.LOCK:
            candle_streams.LAST_WS[self.key]=int(time.time()*1000)-120_000
        with patch.object(scanner_engine, "get_json", return_value=make_rows()) as rest:
            frame=scanner_engine.candles("Spot","BTCUSDT","1m")
        rest.assert_called_once()
        self.assertIsNotNone(frame)
        self.assertGreaterEqual(len(frame), 50)

    def test_stale_websocket_candles_are_not_scored_without_rest_permission(self):
        candle_streams.seed(*self.key, make_rows())
        with candle_streams.LOCK:
            candle_streams.LAST_WS[self.key]=int(time.time()*1000)-120_000
        with patch.object(scanner_engine, "get_json") as rest:
            frame=scanner_engine.candles("Spot","BTCUSDT","1m",allow_rest=False)
        rest.assert_not_called()
        self.assertIsNone(frame)

    def test_open_rest_circuit_propagates_without_network_fallback(self):
        with patch.object(scanner_engine, "get_json",
                          side_effect=scanner_engine.BinanceRestBlocked("blocked")) as rest:
            with self.assertRaises(scanner_engine.BinanceRestBlocked):
                scanner_engine.candles("Spot","BTCUSDT","1m",allow_rest=True)
        rest.assert_called_once()


if __name__ == "__main__":
    unittest.main()
