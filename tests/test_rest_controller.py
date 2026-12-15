import unittest
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch, Mock

import scanner_engine


class RestControllerTests(unittest.TestCase):
    def setUp(self):
        self.original = (
            scanner_engine.REST_BLOCKED_UNTIL,
            scanner_engine.REST_BLOCK_STATUS,
            scanner_engine.REST_BLOCK_REASON,
            scanner_engine.REST_BLOCKED_AT,
            scanner_engine.REST_RECOVERY_VERIFIED,
        )
        with scanner_engine.REST_CIRCUIT_LOCK:
            scanner_engine.REST_BLOCKED_UNTIL = 0
            scanner_engine.REST_BLOCK_STATUS = None
            scanner_engine.REST_BLOCK_REASON = None
            scanner_engine.REST_BLOCKED_AT = None
            scanner_engine.REST_RECOVERY_VERIFIED = False
        with scanner_engine.REQUEST_LOCK:
            scanner_engine.NEXT_REQUEST_AT = 0.0
            scanner_engine.RATE_LIMIT_UNTIL = 0.0
        with scanner_engine.REQUEST_AUDIT_LOCK:
            scanner_engine.REQUEST_AUDIT.clear()
            for key in scanner_engine.REQUEST_METRICS:
                scanner_engine.REQUEST_METRICS[key] = 0

    def tearDown(self):
        with scanner_engine.REST_CIRCUIT_LOCK:
            (scanner_engine.REST_BLOCKED_UNTIL,
             scanner_engine.REST_BLOCK_STATUS,
             scanner_engine.REST_BLOCK_REASON,
             scanner_engine.REST_BLOCKED_AT,
             scanner_engine.REST_RECOVERY_VERIFIED) = self.original

    def test_successful_request_is_audited(self):
        response = Mock(status_code=200, headers={"X-MBX-USED-WEIGHT-1M": "12"})
        response.json.return_value = {"serverTime": 123}
        with patch.object(scanner_engine.SESSION, "get", return_value=response):
            result = scanner_engine.get_json(
                "https://api.binance.com/api/v3/time", cache_ttl=0
            )
        self.assertEqual(result, {"serverTime": 123})
        diagnostics = scanner_engine.rest_diagnostics()
        self.assertEqual(diagnostics["metrics"]["sent"], 1)
        self.assertEqual(diagnostics["recent_requests"][-1]["status"], 200)
        self.assertEqual(diagnostics["recent_requests"][-1]["market"], "Spot")

    def test_open_circuit_prevents_http_send(self):
        with scanner_engine.REST_CIRCUIT_LOCK:
            scanner_engine.REST_BLOCKED_UNTIL = scanner_engine.time.time() + 600
            scanner_engine.REST_BLOCK_STATUS = 418
            scanner_engine.REST_BLOCK_REASON = "test"
        with patch.object(scanner_engine.SESSION, "get") as send:
            with self.assertRaises(scanner_engine.BinanceRestBlocked):
                scanner_engine.get_json("https://fapi.binance.com/fapi/v1/time")
        send.assert_not_called()
        self.assertGreaterEqual(
            scanner_engine.rest_diagnostics()["metrics"]["blocked_before_send"], 1
        )


if __name__ == "__main__":
    unittest.main()
