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



if __name__ == "__main__":
    unittest.main()
