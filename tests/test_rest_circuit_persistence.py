import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import scanner_engine


class RestCircuitPersistenceTests(unittest.TestCase):
    def test_active_ban_survives_process_state_reload(self):
        with tempfile.TemporaryDirectory() as directory:
            state_path = Path(directory) / "rest-circuit.json"
            future_ms = int((scanner_engine.time.time() + 1800) * 1000)
            with patch.object(scanner_engine, "REST_STATE_PATH", state_path):
                with scanner_engine.REST_CIRCUIT_LOCK:
                    scanner_engine.REST_BLOCKED_UNTIL = future_ms / 1000
                    scanner_engine.REST_BLOCK_STATUS = 418
                    scanner_engine.REST_BLOCK_REASON = "test ban"
                    scanner_engine.REST_BLOCKED_AT = 123456
                    scanner_engine.REST_RECOVERY_VERIFIED = False
                    scanner_engine.REST_LAST_ENDPOINT = "https://api.binance.com/api/v3/klines"
                    scanner_engine.REST_LAST_STATUS = 418
                    scanner_engine.REST_LAST_REQUEST_AT = 123457
                    scanner_engine._persist_rest_block()

                saved = json.loads(state_path.read_text(encoding="utf-8"))
                self.assertEqual(saved["blocked_until_ms"], future_ms)

                with scanner_engine.REST_CIRCUIT_LOCK:
                    scanner_engine.REST_BLOCKED_UNTIL = 0
                    scanner_engine.REST_BLOCK_STATUS = None
                    scanner_engine.REST_BLOCK_REASON = None
                    scanner_engine.REST_BLOCKED_AT = None
                    scanner_engine.REST_RECOVERY_VERIFIED = False
                    scanner_engine.REST_LAST_ENDPOINT = None
                    scanner_engine.REST_LAST_STATUS = None
                    scanner_engine.REST_LAST_REQUEST_AT = None
                    scanner_engine._load_rest_block()

                health = scanner_engine.rest_health()
                self.assertTrue(health["blocked"])
                self.assertEqual(health["status"], 418)
                self.assertEqual(health["reason"], "test ban")
                self.assertEqual(health["last_status"], 418)

    def test_expired_ban_still_requires_manual_recovery_probe(self):
        with tempfile.TemporaryDirectory() as directory:
            state_path = Path(directory) / "rest-circuit.json"
            state_path.write_text(json.dumps({
                "blocked_until_ms": int((scanner_engine.time.time() - 60) * 1000),
                "status": 418,
                "reason": "expired",
            }), encoding="utf-8")
            with patch.object(scanner_engine, "REST_STATE_PATH", state_path):
                with scanner_engine.REST_CIRCUIT_LOCK:
                    scanner_engine.REST_BLOCKED_UNTIL = 0
                    scanner_engine.REST_BLOCK_STATUS = None
                    scanner_engine.REST_BLOCK_REASON = None
                    scanner_engine.REST_BLOCKED_AT = None
                    scanner_engine.REST_RECOVERY_VERIFIED = False
                    scanner_engine._load_rest_block()
                health = scanner_engine.rest_health()
                self.assertFalse(health["blocked"])
                self.assertTrue(health["recovery_required"])
                self.assertFalse(health["rest_available"])

    def test_corrupt_state_fails_closed_until_recovery_probe(self):
        with tempfile.TemporaryDirectory() as directory:
            state_path = Path(directory) / "rest-circuit.json"
            state_path.write_text("not-json", encoding="utf-8")
            with patch.object(scanner_engine, "REST_STATE_PATH", state_path):
                with scanner_engine.REST_CIRCUIT_LOCK:
                    scanner_engine.REST_BLOCKED_UNTIL = 0
                    scanner_engine.REST_BLOCK_STATUS = None
                    scanner_engine.REST_BLOCK_REASON = None
                    scanner_engine.REST_BLOCKED_AT = None
                    scanner_engine.REST_RECOVERY_VERIFIED = False
                    scanner_engine._load_rest_block()
                health = scanner_engine.rest_health()
                self.assertTrue(health["recovery_required"])
                self.assertFalse(health["rest_available"])
                self.assertIn("unreadable", health["reason"])


if __name__ == "__main__":
    unittest.main()
