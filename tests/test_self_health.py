"""Tests for SmartWorker self-health, SQLite corruption auto-recovery, hang watchdog, and /metrics."""

from __future__ import annotations

import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import uvicorn

from smartworker.db import StateStore
from smartworker.self_health import SelfMetricsRegistry, check_sqlite_integrity
from smartworker.server.app import create_app


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class TestSelfHealthUnit(unittest.TestCase):
    def test_corrupted_sqlite_quarantined_reinitialized_and_resynced(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "smartworker.db"
            # Create valid DB first, then corrupt its header bytes
            store = StateStore(db_path)
            store.close()
            self.assertTrue(check_sqlite_integrity(db_path)[0])

            db_path.write_bytes(b"NOT_A_VALID_SQLITE_FILE_CORRUPTION_TEST" * 64)
            ok_before, msg_before = check_sqlite_integrity(db_path)
            self.assertFalse(ok_before)
            self.assertIn("DatabaseError", msg_before)

            resync_called = []

            def fake_bootstrap() -> tuple[bool, str]:
                resync_called.append(True)
                return True, "pulled 2 DDs and 6 workflows"

            reg = SelfMetricsRegistry()
            res = reg.run_self_check(db_path, bootstrap_resync_fn=fake_bootstrap)

            self.assertEqual(res.status, "recovered")
            self.assertTrue(res.sqlite_ok)
            self.assertTrue(res.recovered_from_corruption)
            self.assertIsNotNone(res.quarantined_path)
            self.assertTrue(Path(res.quarantined_path).exists())
            self.assertTrue(res.bootstrap_resync_ok)
            self.assertEqual(len(resync_called), 1)
            self.assertEqual(reg.db_recoveries_total, 1)
            # Verify rebuilt DB is clean and passes integrity_check
            self.assertTrue(check_sqlite_integrity(db_path)[0])

    def test_hang_watchdog_and_dead_mans_switch(self) -> None:
        reg = SelfMetricsRegistry(max_run_duration_sec=10.0, max_hours_without_success=24.0)
        # Simulate a run stuck for 30 seconds (> 10s limit)
        reg.run_in_progress = True
        reg.current_run_started_monotonic = time.monotonic() - 30.0
        reg.current_run_stage = "steering"

        res = reg.run_self_check(":memory:")
        self.assertTrue(res.run_hung)
        self.assertEqual(res.status, "unhealthy")
        prom = reg.render_prometheus()
        self.assertIn("smartworker_up 0", prom)
        self.assertIn("smartworker_run_hung 1", prom)

        # Clear hung run and test dead-man's switch (30h since last success > 24h limit)
        reg.run_in_progress = False
        reg.current_run_started_monotonic = None
        reg.last_success_at = datetime.now(timezone.utc) - timedelta(hours=30)
        res2 = reg.run_self_check(":memory:")
        self.assertFalse(res2.run_hung)
        self.assertTrue(res2.stale_since_last_success)
        self.assertEqual(res2.status, "degraded")


class TestSelfHealthApiIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmpdir.name) / "self_health_api.db")
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.app = create_app(
            db_path=self.db_path,
            default_mock=True,
            self_check_interval_sec=0.0,  # disable background timer in unit test
            max_run_duration_sec=5.0,
        )
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="error")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)
        self.thread.start()

        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(f"{self.base_url}/healthz", timeout=1) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                time.sleep(0.05)
        else:
            self.fail("Uvicorn test server failed to start")

    def tearDown(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5.0)
        self._tmpdir.cleanup()

    def _get(self, path: str) -> tuple[int, str]:
        with urllib.request.urlopen(f"{self.base_url}{path}", timeout=5) as resp:
            return resp.status, resp.read().decode("utf-8")

    def _post_json(self, path: str, body: dict) -> dict:
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def test_metrics_corruption_recovery_and_hung_healthz_503(self) -> None:
        # 1. Execute an apply run so work counters increment
        self._post_json("/api/v1/runs", {"apply": True, "mock": True})

        code, prom = self._get("/metrics")
        self.assertEqual(code, 200)
        self.assertIn("smartworker_up 1", prom)
        self.assertIn("smartworker_sqlite_integrity_ok 1", prom)
        self.assertIn("smartworker_stale_purged_total 2", prom)
        self.assertIn("smartworker_cloud_offloaded_total 2", prom)
        self.assertIn("smartworker_workflows_steered_total 2", prom)
        self.assertIn('smartworker_datadomain_used_pct{dd="dd01"}', prom)

        # 2. Simulate SQLite corruption -> automatic quarantine, reinit, and live bootstrap resync
        corrupt_res = self._post_json("/api/v1/mock/corrupt-db", {})
        sc = corrupt_res["self_check_recovery"]
        self.assertEqual(sc["status"], "recovered")
        self.assertTrue(sc["sqlite_ok"])
        self.assertTrue(sc["recovered_from_corruption"])
        self.assertTrue(sc["bootstrap_resync_ok"])
        self.assertTrue(Path(sc["quarantined_path"]).exists())

        # Verify state was automatically rebuilt from live NetWorker/DD pull!
        _, state_raw = self._get("/api/v1/state")
        state = json.loads(state_raw)
        self.assertGreaterEqual(len(state["workflows"]), 6)
        self.assertEqual(state["recent_runs"][0]["mode"], "bootstrap_resync")

        # Verify Prometheus reports recovery counter = 1
        _, prom2 = self._get("/metrics")
        self.assertIn("smartworker_db_recoveries_total 1", prom2)

        # 3. Simulate a hung run -> /healthz MUST return HTTP 503 so Docker/K8s restarts container
        ctx = self.app.state.ctx
        ctx.metrics.run_in_progress = True
        ctx.metrics.current_run_started_monotonic = time.monotonic() - 30.0
        with self.assertRaises(urllib.error.HTTPError) as http_err:
            self._get("/healthz")
        self.assertEqual(http_err.exception.code, 503)
        ctx.metrics.run_in_progress = False
        ctx.metrics.current_run_started_monotonic = None

        code_ok, _ = self._get("/healthz")
        self.assertEqual(code_ok, 200)


if __name__ == "__main__":
    unittest.main()
