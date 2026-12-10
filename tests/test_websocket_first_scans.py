import unittest
from unittest.mock import patch
import time

import scanner_engine as engine


class WebsocketFirstScanTests(unittest.TestCase):
    def test_snapshot_uses_websocket_tickers_books_and_funding_without_rest(self):
        import market_streams
        feed = {
            "connected": True,
            "updated_at": int(time.time() * 1000),
            "prices": [{
                "symbol": "BTCUSDT",
                "price": "50000",
                "open_price": "49000",
                "price_change_percent": None,
                "quote_volume_24h": "1000000",
            }],
            "books": {"BTCUSDT": {"bidPrice": "49999", "askPrice": "50001"}},
            "premiums": {"BTCUSDT": {"lastFundingRate": "0.0001", "markPrice": "50010", "indexPrice": "50000"}},
        }
        with patch.object(market_streams, "snapshot", return_value=feed), \
             patch.object(engine, "get_json") as rest:
            ticks, books, premiums = engine.snapshot("Futures")

        self.assertEqual(set(ticks), {"BTCUSDT"})
        self.assertAlmostEqual(float(ticks["BTCUSDT"]["priceChangePercent"]), (50000 / 49000 - 1) * 100)
        self.assertIn("BTCUSDT", books)
        self.assertEqual(premiums["BTCUSDT"]["lastFundingRate"], "0.0001")
        rest.assert_not_called()

    def test_snapshot_fails_closed_when_websocket_feed_is_stale(self):
        import market_streams
        feed = {"connected": False, "updated_at": None, "prices": []}
        with patch.object(market_streams, "snapshot", return_value=feed), \
             patch.object(engine, "get_json") as rest:
            with self.assertRaisesRegex(RuntimeError, "refusing all REST fallback"):
                engine.snapshot("Spot")
        rest.assert_not_called()

    def test_universe_uses_live_websocket_tickers_without_rest(self):
        import market_streams
        now = int(time.time() * 1000)
        feed = {
            "connected": True,
            "updated_at": now,
            "prices": [
                {"symbol": "BTCUSDT", "received_at": now},
                {"symbol": "ETHUSDC", "received_at": now},
                {"symbol": "BTCBULLUSDT", "received_at": now},
                {"symbol": "BTCUSDT_260627", "received_at": now},
            ],
        }
        with patch.object(market_streams, "snapshot", return_value=feed), \
             patch.object(engine, "get_json") as rest:
            pairs = engine.universe("Spot", "USDT")
        self.assertEqual(pairs, ["BTCUSDT"])
        rest.assert_not_called()

    def test_full_market_scan_does_not_issue_per_symbol_rest_or_oi_requests(self):
        import market_streams
        import candle_streams
        with patch.object(engine, "universe", return_value=["BTCUSDT"]), \
             patch.object(engine, "snapshot", return_value=(
                 {"BTCUSDT": {"lastPrice": "50000", "quoteVolume": "1000000"}},
                 {"BTCUSDT": {"bidPrice": "49999", "askPrice": "50001"}},
                 {}
             )), \
             patch.object(market_streams, "snapshot", return_value={"connected": False, "updated_at": None, "prices": []}), \
             patch.object(candle_streams, "subscribe_universe"), \
             patch.object(candle_streams, "get_rows", return_value=[[0]*12 for _ in range(55)]), \
             patch.object(candle_streams, "is_fresh", return_value=True), \
             patch.object(engine, "get_json") as rest, \
             patch.object(engine, "scan_pair", return_value=[]) as pair_scan:
            result = engine.run_scan(
                "Futures", "USDT", ["1m", "5m"], ["oi_price_confirmation"],
                1000, 0.5, 3, 65, selected_symbols=["BTCUSDT"]
            )

        rest.assert_not_called()
        self.assertFalse(pair_scan.call_args.kwargs["allow_rest"])
        self.assertIn("no live OI confirmation", result["open_interest_data"])
        self.assertIn("zero REST requests during scans", result["market_data_source"])


if __name__ == "__main__":
    unittest.main()
