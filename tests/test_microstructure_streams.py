import unittest
import microstructure_streams as feed

class MicrostructureSafetyTests(unittest.TestCase):
    def setUp(self):
        with feed.LOCK:
            for mode in ("Spot","Futures"):
                feed.STATE[mode]["depth"].pop("TESTUSDT",None)
                feed.STATE[mode]["trades"].pop("TESTUSDT",None)
            feed.STATE["Futures"]["liquidations"].clear()

    def test_depth_updates_are_stored_as_read_only_book_levels(self):
        feed._process("Spot", {"e":"depthUpdate","s":"TESTUSDT",
            "b":[["100","2"],["99","0"]],"a":[["101","3"]]})
        snap=feed.snapshot("Spot","TESTUSDT")
        self.assertEqual(snap["status"],"ok")
        self.assertEqual(snap["book"]["best_bid"],100)
        self.assertEqual(snap["book"]["best_ask"],101)

    def test_aggregate_trade_signed_volume_uses_maker_side_flag(self):
        feed._process("Spot", {"e":"aggTrade","s":"TESTUSDT","p":"100","q":"2","m":True,"T":feed._now_ms()})
        with feed.LOCK:
            row=feed.STATE["Spot"]["trades"]["TESTUSDT"][-1]
        self.assertEqual(row[3],-2)

    def test_futures_force_order_is_only_recorded_as_public_snapshot(self):
        feed._process("Futures", {"e":"forceOrder","o":{"s":"TESTUSDT","S":"SELL","ap":"100","q":"3","T":feed._now_ms()}})
        with feed.LOCK:
            item=feed.STATE["Futures"]["liquidations"][-1]
        self.assertEqual(item["notional"],300)
        self.assertEqual(item["side"],"SELL")

    def test_trade_profile_reports_observed_coverage_not_assumed_full_window(self):
        now=feed._now_ms()
        rows=[(now-60_000,100,1,1),(now,101,1,1)]
        profile=feed._profile(rows,15*60*1000)
        self.assertEqual(profile["trades"],2)
        self.assertLess(profile["observed_window_pct"],20)
        self.assertFalse(profile["sample_complete"])

    def test_futures_liquidation_buffer_capacity_is_bounded(self):
        self.assertEqual(feed.STATE["Futures"]["liquidations"].maxlen,5000)

if __name__ == "__main__":
    unittest.main()
