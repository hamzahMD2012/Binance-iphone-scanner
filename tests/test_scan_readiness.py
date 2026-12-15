import unittest
from unittest.mock import patch
import scanner_engine

class ScanReadinessTests(unittest.TestCase):
    def _run(self, mode="Spot", ticks=None, covered=None, rows=None, fresh=None, tfs=None):
        symbols = ["BTCUSDT", "ETHUSDT"]
        ticks = ticks if ticks is not None else {s: {"lastPrice": 100, "quoteVolume": 1_000_000} for s in symbols}
        covered = covered if covered is not None else symbols
        rows = rows or {}
        fresh = fresh or {}
        def get_rows(_mode, symbol, tf):
            return rows.get((symbol, tf))
        def is_fresh(_mode, symbol, tf):
            return fresh.get((symbol, tf), False)
        with patch("scanner_engine.universe", return_value=symbols), \
             patch("scanner_engine.snapshot", return_value=(ticks, {}, {})), \
             patch("scanner_engine.get_json", side_effect=AssertionError("REST must not be called")), \
             patch("candle_streams.subscribe_universe", return_value=covered), \
             patch("candle_streams.get_rows", side_effect=get_rows), \
             patch("candle_streams.is_fresh", side_effect=is_fresh), \
             patch("candle_streams.health", return_value={"connected": True}), \
             patch("scanner_engine.scan_pair", return_value=[{"qualified": False}]) as scan_pair:
            result = scanner_engine.run_scan(
                mode, "USDT", tfs or ["1m"], ["trend_pullback"],
                1000, .5, 1, 65, warmup_timeout_seconds=0
            )
            return result, scan_pair

    def test_zero_ticker_candidates_are_counted_before_coverage(self):
        result, scan_pair = self._run(ticks={})
        self.assertEqual(result["ticker_candidates"], 0)
        self.assertEqual(result["candle_coverage_pairs"], 0)
        self.assertEqual(result["candle_ready_pairs"], 0)
        self.assertIn("0 ticker candidates", result["error"])
        scan_pair.assert_not_called()

    def test_zero_candle_coverage_reports_actual_ticker_candidates(self):
        result, scan_pair = self._run(covered=[])
        self.assertEqual(result["ticker_candidates"], 2)
        self.assertEqual(result["candle_coverage_pairs"], 0)
        self.assertIn("2 ticker candidates, 0 candle-covered", result["error"])
        self.assertEqual(len(result["momentum_candidates"]), 2)
        self.assertTrue(all(x["classification"].startswith("MOMENTUM WATCHLIST") for x in result["momentum_candidates"]))
        self.assertTrue(all(x["momentum_score"] >= 0 for x in result["momentum_candidates"]))
        scan_pair.assert_not_called()

    def test_stale_candles_are_not_scan_ready(self):
        rows = {(s, "1m"): [[i] for i in range(55)] for s in ("BTCUSDT", "ETHUSDT")}
        result, scan_pair = self._run(rows=rows, fresh={})
        self.assertEqual(result["candle_readiness"]["1m"]["with_rows"], 2)
        self.assertEqual(result["candle_readiness"]["1m"]["fresh"], 0)
        self.assertEqual(result["candle_ready_pairs"], 0)
        scan_pair.assert_not_called()

    def test_partial_timeframe_readiness_scans_only_ready_symbol(self):
        rows = {
            ("BTCUSDT", "1m"): [[i] for i in range(55)],
            ("ETHUSDT", "1m"): [[i] for i in range(20)],
            ("BTCUSDT", "5m"): [[i] for i in range(10)],
            ("ETHUSDT", "5m"): [[i] for i in range(55)],
        }
        fresh = {
            ("BTCUSDT", "1m"): True, ("ETHUSDT", "1m"): True,
            ("BTCUSDT", "5m"): True, ("ETHUSDT", "5m"): False,
        }
        result, scan_pair = self._run(rows=rows, fresh=fresh, tfs=["1m", "5m"])
        self.assertEqual(result["ticker_candidates"], 2)
        self.assertEqual(result["candle_coverage_pairs"], 2)
        self.assertEqual(result["candle_ready_pairs"], 1)
        self.assertEqual(result["candle_readiness"]["1m"]["ready"], 1)
        self.assertEqual(result["candle_readiness"]["5m"]["ready"], 0)
        self.assertEqual(scan_pair.call_count, 1)
        self.assertEqual(scan_pair.call_args.args[2], "BTCUSDT")

    def test_futures_readiness_uses_same_rest_free_gate(self):
        rows = {("BTCUSDT", "1m"): [[i] for i in range(55)]}
        fresh = {("BTCUSDT", "1m"): True}
        result, scan_pair = self._run("Futures", rows=rows, fresh=fresh)
        self.assertEqual(result["mode"], "Futures")
        self.assertEqual(result["candle_ready_pairs"], 1)
        self.assertEqual(scan_pair.call_count, 1)

    def test_live_scan_never_waits_for_historical_collection_or_warmup(self):
        symbols = ["BTCUSDT"]
        ticks = {"BTCUSDT": {"lastPrice": 100, "quoteVolume": 1_000_000}}
        with patch("scanner_engine.universe", return_value=symbols), \
             patch("scanner_engine.snapshot", return_value=(ticks, {}, {})), \
             patch("scanner_engine.get_json", side_effect=AssertionError("REST must not be called")), \
             patch("candle_streams.subscribe_universe", return_value=symbols), \
             patch("candle_streams.get_rows", return_value=None), \
             patch("candle_streams.is_fresh", return_value=False), \
             patch("candle_streams.health", return_value={"connected": True}), \
             patch("scanner_engine.time.sleep", side_effect=AssertionError("Live Scan must not wait")), \
             patch("scanner_engine.scan_pair") as scan_pair:
            result = scanner_engine.run_scan(
                "Spot", "USDT", ["1m"], ["trend_pullback"], 1000, .5, 1, 65,
                warmup_timeout_seconds=3600
            )
        self.assertEqual(result["candle_ready_pairs"], 0)
        self.assertEqual(result["processed"], 0)
        self.assertIsNotNone(result["error"])
        scan_pair.assert_not_called()


    def test_short_lookback_strategy_can_start_before_50_candles(self):
        self.assertEqual(scanner_engine.strategy_min_bars(["vwap_reclaim"]), 20)
        self.assertEqual(scanner_engine.strategy_min_bars(["liquidity_fvg"]), 6)
        self.assertEqual(scanner_engine.strategy_min_bars(["trend_pullback"]), 50)

    def test_short_lookback_strategy_uses_its_completed_bar_requirement(self):
        rows = {("BTCUSDT", "1m"): [[i] for i in range(21)]}
        fresh = {("BTCUSDT", "1m"): True}
        result, scan_pair = self._run(rows=rows, fresh=fresh)
        self.assertEqual(result["candle_ready_pairs"], 0)  # trend_pullback needs 50 closed bars
        scan_pair.assert_not_called()

    def test_oi_only_selection_is_not_misrepresented_as_candle_ready(self):
        self.assertIsNone(scanner_engine.strategy_min_bars(["oi_acceleration", "oi_flush_reversal"]))

if __name__ == "__main__":
    unittest.main()
