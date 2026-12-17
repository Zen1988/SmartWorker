"""Integration tests for the FastAPI REST API & Web UI server."""

from __future__ import annotations

import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import uvicorn

from smartworker.server.app import create_app


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class TestApiServer(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmpdir.name) / "api_test.db")
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.app = create_app(db_path=self.db_path, default_mock=True)
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="error")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)
        self.thread.start()

        # Wait until /healthz responds
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(f"{self.base_url}/healthz", timeout=1) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                time.sleep(0.05)
        else:
            self.fail("Uvicorn test server failed to start in time")

    def tearDown(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5.0)
        self._tmpdir.cleanup()

    def _get_json(self, path: str) -> dict:
        with urllib.request.urlopen(f"{self.base_url}{path}", timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def _post_json(self, path: str, body: dict) -> dict:
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def test_health_ui_and_config_endpoints(self) -> None:
        health = self._get_json("/healthz")
        self.assertEqual(health["status"], "healthy")
        self.assertTrue(health["sqlite_ok"])
        self.assertTrue(health["default_mock"])

        cfg = self._get_json("/api/v1/config")
        self.assertEqual(cfg["steering"]["source_high_water_pct"], 85.0)
        self.assertEqual(cfg["cloud_tier"]["min_object_age_days"], 14)

        # Web UI HTML + static assets served cleanly
        with urllib.request.urlopen(f"{self.base_url}/", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            self.assertEqual(resp.status, 200)
            self.assertIn("SmartWorker", html)
            self.assertIn("/static/app.js", html)

    def test_dry_run_overrides_apply_history_and_mock_reset(self) -> None:
        # 1. Dry-run with default thresholds
        r_dry = self._post_json("/api/v1/runs", {"apply": False, "mock": True, "include_text_report": True})
        self.assertEqual(r_dry["mode"], "dry_run")
        self.assertIn("DRY-RUN SIMULATION", r_dry["text_report"])
        decisions_by_wf = {e["workflow_name"]: e["decision"] for e in r_dry["steering_evaluations"]}
        self.assertEqual(decisions_by_wf["wf_erp_oracle"], "SKIP_TARGET_CEILING")
        self.assertEqual(decisions_by_wf["wf_web_tier"], "SELECTED")

        # 2. Dry-run with raised source threshold (95%) -> steering should NOT trigger
        r_high = self._post_json(
            "/api/v1/runs",
            {"apply": False, "mock": True, "overrides": {"source_high_water_pct": 95.0}},
        )
        self.assertEqual(r_high["steering_evaluations"], [])

        # 3. Apply run persists workflows + pending reclaims in SQLite
        r_apply = self._post_json("/api/v1/runs", {"apply": True, "mock": True})
        self.assertEqual(r_apply["mode"], "apply")
        state = self._get_json("/api/v1/state")
        self.assertGreaterEqual(len(state["recent_runs"]), 3)
        self.assertEqual(len(state["pending_reclaims"]), 2)
        self.assertGreaterEqual(len(state["workflows"]), 5)

        # 4. Retrieve historical run report by ID
        stored = self._get_json(f"/api/v1/runs/{r_dry['run_id']}")
        self.assertEqual(stored["run_id"], r_dry["run_id"])
        self.assertEqual(len(stored["dd_projections"]), 2)

        # 5. Missing run returns 404
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._get_json("/api/v1/runs/run-does-not-exist")
        self.assertEqual(ctx.exception.code, 404)

        # 6. Mock reset restores initial mock world cleanly
        reset = self._post_json("/api/v1/mock/reset", {})
        self.assertEqual(reset["status"], "reset")
        self.assertEqual(reset["stale_savesets"], 3)


class TestCleanLiveDefaultBoot(unittest.TestCase):
    """Verify default container/server boot has ZERO mock data, zero fake instances, and clean live UI."""

    def test_default_create_app_boots_clean_with_zero_mock_data(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            port = _find_free_port()
            base_url = f"http://127.0.0.1:{port}"
            app = create_app(data_dir=td, self_check_interval_sec=0.0)
            server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()
            try:
                deadline = time.time() + 5.0
                while time.time() < deadline:
                    try:
                        with urllib.request.urlopen(f"{base_url}/healthz", timeout=1) as resp:
                            if resp.status == 200:
                                break
                    except Exception:
                        time.sleep(0.05)

                with urllib.request.urlopen(f"{base_url}/healthz", timeout=5) as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "awaiting_configuration")
                self.assertEqual(health["instance_count"], 0)
                self.assertFalse(health["default_mock"])

                with urllib.request.urlopen(f"{base_url}/api/v1/instances", timeout=5) as resp:
                    insts = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(insts["instances"], [])

                with urllib.request.urlopen(f"{base_url}/metrics", timeout=5) as resp:
                    metrics = resp.read().decode("utf-8")
                self.assertIn("smartworker_managed_instances 0", metrics)

                with urllib.request.urlopen(f"{base_url}/", timeout=5) as resp:
                    html = resp.read().decode("utf-8")
                self.assertNotIn("btn-reset-mock", html)
                self.assertNotIn("btn-sim-corrupt", html)
                self.assertNotIn("select-backend-mode", html)
                self.assertNotIn("Mock: Capacity Pressure", html)
            finally:
                server.should_exit = True
                thread.join(timeout=5.0)


if __name__ == "__main__":
    unittest.main()
