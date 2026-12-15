import time
import unittest
from unittest.mock import Mock, patch

import scanner_engine


class WebSocketOnlyScannerTests(unittest.TestCase):
    def _feed(self):
        now = int(time.time() * 1000)
        return {
            "connected": True,
            "updated_at": now,
            "prices": [{
                "symbol": "BTCUSDT", "price": "50000", "open_price": "49000",
                "quote_volume_24h": "1000000", "received_at": now,
            }],
            "books": {},
            "premiums": {},
        }

    def test_universe_uses_ticker_websocket_and_never_rest(self):
        with patch("market_streams.snapshot", return_value=self._feed()), \
             patch("candle_streams.symbols_from_live_feed", return_value=(["BTCUSDT"], {"BTCUSDT": 1})), \
             patch.object(scanner_engine, "get_json", side_effect=AssertionError("REST must not be called")):
            self.assertEqual(scanner_engine.universe("Spot", "USDT"), ["BTCUSDT"])

    def test_snapshot_normalizes_websocket_data_without_rest(self):
        with patch("market_streams.snapshot", return_value=self._feed()), \
             patch.object(scanner_engine, "get_json", side_effect=AssertionError("REST must not be called")):
            ticks, books, premiums = scanner_engine.snapshot("Spot")
        self.assertEqual(ticks["BTCUSDT"]["lastPrice"], 50000)
        self.assertAlmostEqual(ticks["BTCUSDT"]["priceChangePercent"], (50000 / 49000 - 1) * 100)
        self.assertEqual(books, {})
        self.assertEqual(premiums, {})

    def test_candle_rest_fallback_is_rejected_even_if_requested(self):
        with patch.object(scanner_engine, "get_json", side_effect=AssertionError("REST must not be called")):
            with self.assertRaisesRegex(RuntimeError, "REST candle fallback is disabled"):
                scanner_engine.candles("Spot", "BTCUSDT", "1m", allow_rest=True)

    def test_full_scan_uses_websocket_only_inputs(self):
        rows = [["candle"] for _ in range(55)]
        with patch.object(scanner_engine, "universe", return_value=["BTCUSDT"]), \
             patch.object(scanner_engine, "snapshot", return_value=(
                 {"BTCUSDT": {"quoteVolume": 1000, "lastPrice": 50000}},
                 {}, {}
             )), \
             patch("candle_streams.subscribe_universe", return_value=["BTCUSDT"]), \
             patch("candle_streams.get_rows", return_value=rows), \
             patch("candle_streams.is_fresh", return_value=True), \
             patch.object(scanner_engine, "scan_pair", return_value=[{"symbol": "BTCUSDT", "score": 60}]), \
             patch.object(scanner_engine, "get_json", side_effect=AssertionError("REST must not be called")):
            result = scanner_engine.run_scan(
                "Spot", "USDT", ["1m"], ["trend_pullback"], 1000, 0.5, 1, 65
            )
        self.assertEqual(result["processed"], 1)
        self.assertEqual(result["signals"][0]["symbol"], "BTCUSDT")


class RestRecoveryGateTests(unittest.TestCase):
    def test_expired_ban_still_blocks_until_probe_is_verified(self):
        with patch.object(scanner_engine, "rest_health", return_value={"blocked": False}), \
             patch.object(scanner_engine, "REST_BLOCKED_AT", 123), \
             patch.object(scanner_engine, "REST_RECOVERY_VERIFIED", False):
            with self.assertRaisesRegex(scanner_engine.BinanceRestBlocked, "recovery probe"):
                scanner_engine._assert_rest_available()

    def test_explicit_recovery_probe_is_single_low_weight_request(self):
        response = Mock(status_code=200, headers={})
        response.json.return_value = {"serverTime": 123456789}
        with patch.object(scanner_engine, "rest_health", return_value={"blocked": False}), \
             patch.object(scanner_engine, "REST_BLOCKED_AT", 123), \
             patch.object(scanner_engine, "REST_RECOVERY_VERIFIED", False), \
             patch.object(scanner_engine, "_persist_rest_block"), \
             patch.object(scanner_engine.SESSION, "get", return_value=response) as send:
            result = scanner_engine.verify_rest_recovery()
            self.assertTrue(scanner_engine.REST_RECOVERY_VERIFIED)
        self.assertTrue(result["verified"])
        self.assertTrue(result["probe_sent"])
        send.assert_called_once()


if __name__ == "__main__":
    unittest.main()
