import json
import multiprocessing
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import scanner_engine as engine


class FakeResponse:
    def __init__(self, status_code=418, headers=None, payload=None, text=""):
        self.status_code = status_code
        self.headers = headers or {}
        self._payload = payload or {}
        self.text = text

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def _reserve_slot_in_child(queue):
    queue.put(engine._reserve_global_request_slot(0.2))


class RestSchedulerGuardrailTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.paths = {
            "REST_STATE_PATH": engine.REST_STATE_PATH,
            "REST_STATE_LOCK_PATH": engine.REST_STATE_LOCK_PATH,
            "REST_AUDIT_PATH": engine.REST_AUDIT_PATH,
            "REST_AUDIT_LOCK_PATH": engine.REST_AUDIT_LOCK_PATH,
        }
        engine.REST_STATE_PATH = root / "rest-state.json"
        engine.REST_STATE_LOCK_PATH = root / "rest-state.lock"
        engine.REST_AUDIT_PATH = root / "rest-audit.jsonl"
        engine.REST_AUDIT_LOCK_PATH = root / "rest-audit.lock"
        self.globals = {
            "REST_BLOCKED_UNTIL": engine.REST_BLOCKED_UNTIL,
            "REST_BLOCK_STATUS": engine.REST_BLOCK_STATUS,
            "REST_BLOCK_REASON": engine.REST_BLOCK_REASON,
            "REST_BLOCKED_AT": engine.REST_BLOCKED_AT,
            "REST_LAST_ENDPOINT": engine.REST_LAST_ENDPOINT,
            "REST_LAST_STATUS": engine.REST_LAST_STATUS,
            "REST_LAST_REQUEST_AT": engine.REST_LAST_REQUEST_AT,
            "NEXT_REQUEST_AT": engine.NEXT_REQUEST_AT,
            "RATE_LIMIT_UNTIL": engine.RATE_LIMIT_UNTIL,
        }
        engine.REST_BLOCKED_UNTIL = 0
        engine.REST_BLOCK_STATUS = None
        engine.REST_BLOCK_REASON = None
        engine.REST_BLOCKED_AT = None
        engine.REST_LAST_ENDPOINT = None
        engine.REST_LAST_STATUS = None
        engine.REST_LAST_REQUEST_AT = None
        engine.NEXT_REQUEST_AT = 0
        engine.RATE_LIMIT_UNTIL = 0
        with engine.HTTP_CACHE_LOCK:
            engine.HTTP_CACHE.clear()

    def tearDown(self):
        for key, value in self.paths.items():
            setattr(engine, key, value)
        for key, value in self.globals.items():
            setattr(engine, key, value)
        self.tmp.cleanup()

    def test_rest_budget_is_conservative_for_shared_egress(self):
        self.assertEqual(engine.TARGET_WEIGHT_PER_MINUTE, 60)
        self.assertEqual(engine.WEIGHT_HEADER_PAUSE_AT, 300)

    def test_endpoint_weights_match_documented_tiers(self):
        futures = "https://fapi.binance.com/fapi/v1/klines"
        spot = "https://api.binance.com/api/v3/klines"
        self.assertEqual(engine._request_weight(futures, {"limit": 99}), 1)
        self.assertEqual(engine._request_weight(futures, {"limit": 100}), 2)
        self.assertEqual(engine._request_weight(futures, {"limit": 499}), 2)
        self.assertEqual(engine._request_weight(futures, {"limit": 500}), 5)
        self.assertEqual(engine._request_weight(futures, {"limit": 1000}), 5)
        self.assertEqual(engine._request_weight(futures, {"limit": 1500}), 10)
        self.assertEqual(engine._request_weight(spot, {"limit": 1000}), 2)
        self.assertEqual(engine._request_weight("https://api.binance.com/api/v3/exchangeInfo"), 20)
        self.assertEqual(engine._request_weight("https://fapi.binance.com/fapi/v1/exchangeInfo"), 1)
        self.assertEqual(engine._request_weight("https://api.binance.com/api/v3/time"), 1)
        self.assertEqual(engine._request_weight("https://api.binance.com/api/v3/ticker/price"), 4)
        self.assertEqual(engine._request_weight("https://api.binance.com/api/v3/ticker/price", {"symbol": "BTCUSDT"}), 2)
        self.assertEqual(engine._request_weight("https://fapi.binance.com/fapi/v1/unclassified"), 200)

    def test_spot_24hr_ticker_weights_include_symbol_count_tiers(self):
        url = "https://api.binance.com/api/v3/ticker/24hr"
        self.assertEqual(engine._request_weight(url), 80)
        self.assertEqual(engine._request_weight(url, {"symbol": "BTCUSDT"}), 2)
        self.assertEqual(engine._request_weight(url, {"symbols": ["BTCUSDT"] * 20}), 2)
        self.assertEqual(engine._request_weight(url, {"symbols": ["BTCUSDT"] * 21}), 40)
        self.assertEqual(engine._request_weight(url, {"symbols": ["BTCUSDT"] * 101}), 80)

    def test_weighted_scheduler_serializes_two_processes(self):
        context = multiprocessing.get_context("fork")
        queue = context.Queue()
        workers = [context.Process(target=_reserve_slot_in_child, args=(queue,)) for _ in range(2)]
        for worker in workers:
            worker.start()
        slots = [queue.get(timeout=4) for _ in workers]
        for worker in workers:
            worker.join(timeout=4)
            self.assertEqual(worker.exitcode, 0)
        self.assertGreaterEqual(abs(slots[0] - slots[1]), 200)

    def test_corrupt_shared_state_fails_closed_without_http(self):
        engine.REST_STATE_PATH.write_text("{invalid", encoding="utf-8")
        with patch.object(engine.SESSION, "get") as mocked_get:
            with self.assertRaisesRegex(RuntimeError, "refusing to send REST"):
                engine.get_json("https://fapi.binance.com/fapi/v1/time")
        mocked_get.assert_not_called()

    def test_weighted_slots_are_reserved_in_shared_state(self):
        with patch.object(engine.time, "time", return_value=1000.0), \
             patch.object(engine.time, "sleep", return_value=None):
            first = engine._reserve_global_request_slot(0.1)
            second = engine._reserve_global_request_slot(0.1)
        self.assertEqual(first, 1_000_000)
        self.assertEqual(second, 1_000_100)
        saved = json.loads(engine.REST_STATE_PATH.read_text(encoding="utf-8"))
        self.assertEqual(saved["scheduler_next_request_at_ms"], 1_000_200)

    def test_418_is_persisted_and_visible_to_a_fresh_process_state(self):
        response = FakeResponse(
            status_code=418,
            headers={"Retry-After": "120", "X-MBX-USED-WEIGHT-1M": "1900"},
            payload={"msg": "IP banned due to excessive requests"},
            text="IP banned due to excessive requests",
        )
        with patch.object(engine.SESSION, "get", return_value=response) as mocked_get, \
             patch.object(engine.time, "sleep", return_value=None):
            with self.assertRaises(engine.BinanceRestBlocked):
                engine.get_json("https://fapi.binance.com/fapi/v1/klines",
                                {"symbol": "BTCUSDT", "interval": "1m", "limit": 1500})
            self.assertEqual(mocked_get.call_count, 1)

            # Simulate the parent web process not having the child's memory state.
            engine.REST_BLOCKED_UNTIL = 0
            engine.REST_BLOCK_STATUS = None
            health = engine.rest_health()
            self.assertTrue(health["blocked"])
            self.assertEqual(health["status"], 418)
            self.assertGreaterEqual(health["retry_in_seconds"], 119)

            with self.assertRaises(engine.BinanceRestBlocked):
                engine.get_json("https://fapi.binance.com/fapi/v1/klines",
                                {"symbol": "ETHUSDT", "interval": "1m", "limit": 1500})
            self.assertEqual(mocked_get.call_count, 1)

        saved = json.loads(engine.REST_STATE_PATH.read_text(encoding="utf-8"))
        self.assertEqual(saved["status"], 418)
        audit = engine.rest_diagnostics(limit=10)["recent_requests"]
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[0]["estimated_weight"], 10)
        self.assertEqual(audit[0]["params"]["symbol"], "BTCUSDT")
        self.assertEqual(audit[0]["status"], 418)


if __name__ == "__main__":
    unittest.main()
