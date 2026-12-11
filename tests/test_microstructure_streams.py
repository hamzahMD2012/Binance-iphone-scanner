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
        self.assertEqual(snap["status"],"waiting_for_depth")
        with feed.LOCK:
            book=feed.STATE["Spot"]["depth"]["TESTUSDT"]
        self.assertEqual(book["bids"][0],[100.0,2.0])
        self.assertEqual(book["asks"][0],[101.0,3.0])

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

if __name__ == "__main__":
    unittest.main()
