import unittest
import os
import fcntl
import tempfile
from pathlib import Path
from unittest.mock import patch
from fastapi import HTTPException

import app


class ScannerApiGuardrailTests(unittest.TestCase):
    def test_global_job_gate_rejects_a_second_job(self):
        token = app._claim_global_job("test-scan")
        try:
            with self.assertRaises(HTTPException) as raised:
                app._claim_global_job("test-backtest")
            self.assertEqual(raised.exception.status_code, 409)
            self.assertIn("Only one scan or backtest", str(raised.exception.detail))
        finally:
            app._release_global_job(token)

    def test_global_job_gate_only_releases_its_own_token(self):
        token = app._claim_global_job("test-scan")
        app._release_global_job("not-the-owner")
        self.assertIsNotNone(app.GLOBAL_ACTIVE_JOB)
        app._release_global_job(token)
        self.assertIsNone(app.GLOBAL_ACTIVE_JOB)

    def test_global_job_gate_rejects_a_lock_held_by_another_process(self):
        with tempfile.TemporaryDirectory() as directory:
            lock_path = Path(directory) / "scanner.lock"
            with patch.object(app, "GLOBAL_JOB_LOCK_PATH", lock_path):
                other_worker_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    fcntl.flock(other_worker_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    with self.assertRaises(HTTPException) as raised:
                        app._claim_global_job("test-scan")
                    self.assertEqual(raised.exception.status_code, 409)
                finally:
                    fcntl.flock(other_worker_fd, fcntl.LOCK_UN)
                    os.close(other_worker_fd)

    def test_websocket_universe_remains_available_during_rest_ban(self):
        with patch.object(app.intraday_engine, "rest_health", return_value={"blocked": True}), \
             patch.object(app.intraday_engine, "universe", return_value=["BTCUSDT"]):
            result = app.v2_universe("Spot", "USDT")
        self.assertEqual(result["symbols"], ["BTCUSDT"])
        self.assertEqual(result["source"], "public_websocket")
        self.assertEqual(result["rest_requests"], 0)

    def test_scan_start_is_not_gated_by_rest_ban(self):
        payload = {
            "mode": "Spot", "quote_asset": "USDT", "session": "full-spot",
            "timeframes": ["1m"], "strategies": ["trend_pullback"],
        }
        try:
            with patch.object(app.intraday_engine, "rest_health", return_value={"blocked": True}), \
                 patch("app.threading.Thread") as thread:
                result = app._v2_scan_start_reserved(payload, "test-token")
            self.assertTrue(result["started"])
            thread.return_value.start.assert_called_once()
        finally:
            app.V2_ACTIVE_SESSION = None
            app.V2_SCAN_SESSIONS.pop("full-spot", None)
            app.V2_CANCEL_EVENTS.pop("full-spot", None)

    def test_rest_only_legacy_routes_are_disabled(self):
        with self.assertRaises(HTTPException) as symbols:
            app.api_symbols("Spot", "USDT")
        self.assertEqual(symbols.exception.status_code, 410)
        with self.assertRaises(HTTPException) as connectivity:
            app.v2_binance_connectivity()
        self.assertEqual(connectivity.exception.status_code, 410)
        with self.assertRaises(HTTPException) as backtest:
            app.start_backtest({})
        self.assertEqual(backtest.exception.status_code, 410)


if __name__ == "__main__":
    unittest.main()
