import json
import unittest

import market_streams


class MarketStreamParsingTests(unittest.TestCase):
    def setUp(self):
        with market_streams._LOCK:
            market_streams._PRICE_MAP["Futures"].clear()
            market_streams._BOOK_MAP["Futures"].clear()
            market_streams._PREMIUM_MAP["Futures"].clear()
            market_streams.FEEDS["Futures"].update(
                connected=False, updated_at=None, symbols=0, error=None,
                book_connected=False, book_error=None
            )

    def test_futures_combined_ticker_mark_and_public_book_payloads(self):
        market_streams._merge_payload("Futures", json.dumps({
            "stream": "!ticker@arr",
            "data": [{
                "e": "24hrTicker", "s": "BTCUSDT", "c": "50000",
                "o": "49000", "P": "2.04", "q": "1000000", "E": 123
            }]
        }))
        market_streams._merge_payload("Futures", json.dumps({
            "stream": "!markPrice@arr@1s",
            "data": [{
                "e": "markPriceUpdate", "s": "BTCUSDT", "p": "50010",
                "i": "50000", "r": "0.0001", "T": 456
            }]
        }))
        market_streams._merge_payload("Futures", json.dumps({
            "e": "bookTicker", "s": "BTCUSDT", "u": 12,
            "b": "49999", "B": "2", "a": "50001", "A": "3"
        }))

        snapshot = market_streams.snapshot("Futures")
        self.assertEqual(snapshot["prices"][0]["price"], "50000")
        self.assertEqual(snapshot["books"]["BTCUSDT"]["bidPrice"], "49999")
        self.assertEqual(snapshot["premiums"]["BTCUSDT"]["lastFundingRate"], "0.0001")
        self.assertEqual(snapshot["premiums"]["BTCUSDT"]["nextFundingTime"], 456)

    def test_spot_mini_ticker_payload_populates_pair_discovery_fields(self):
        with market_streams._LOCK:
            market_streams._PRICE_MAP["Spot"].clear()
        market_streams._merge_payload("Spot", json.dumps([{
            "e": "24hrMiniTicker", "s": "ETHUSDT", "c": "3000",
            "o": "2900", "q": "2000000", "E": 789
        }]))
        snapshot = market_streams.snapshot("Spot")
        self.assertEqual(snapshot["prices"][0]["symbol"], "ETHUSDT")
        self.assertEqual(snapshot["prices"][0]["open_price"], "2900")
        self.assertEqual(snapshot["prices"][0]["quote_volume_24h"], "2000000")


if __name__ == "__main__":
    unittest.main()
