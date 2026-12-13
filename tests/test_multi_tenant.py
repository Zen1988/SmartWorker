"""Tests for multi-tenant NetWorker instance isolation (separate DBs, configs, recovery, and metrics)."""

from __future__ import annotations

import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.request
from pathlib import Path

import uvicorn

from smartworker.instances import InstanceManager
from smartworker.server.app import create_app


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class TestMultiTenantApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmpdir.name) / "data"
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.app = create_app(
            data_dir=str(self.data_dir),
            default_mock=True,
            multi_mock=True,
            self_check_interval_sec=0.0,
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
            self.fail("Multi-tenant uvicorn server failed to start")

    def tearDown(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5.0)
        self._tmpdir.cleanup()

    def _req(self, method: str, path: str, body: dict | None = None) -> tuple[int, str]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if body is not None else {}
        req = urllib.request.Request(f"{self.base_url}{path}", data=data, headers=headers, method=method)
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, resp.read().decode("utf-8")

    def test_isolated_dbs_fleet_run_corruption_isolation_and_dynamic_registration(self) -> None:
        # 1. Verify 2 pre-seeded isolated NetWorker instances with distinct SQLite DB paths
        _, raw_inst = self._req("GET", "/api/v1/instances")
        inst_list = json.loads(raw_inst)["instances"]
        by_id = {i["instance_id"]: i for i in inst_list}
        self.assertEqual(set(by_id.keys()), {"nw-prod-1", "nw-prod-2"})
        self.assertNotEqual(by_id["nw-prod-1"]["db_path"], by_id["nw-prod-2"]["db_path"])
        self.assertIn("nw-prod-1/smartworker.db", by_id["nw-prod-1"]["db_path"])
        self.assertIn("nw-prod-2/smartworker.db", by_id["nw-prod-2"]["db_path"])

        # 2. Fleet-wide dry-run executes both independently
        _, raw_all = self._req("POST", "/api/v1/runs/all", {"apply": False})
        all_res = json.loads(raw_all)
        self.assertEqual(all_res["instances_executed"], 2)
        self.assertEqual(len(all_res["results"]["nw-prod-1"]["incidents"]), 0)
        self.assertEqual(len(all_res["results"]["nw-prod-2"]["incidents"]), 1)
        self.assertTrue(all_res["results"]["nw-prod-2"]["incidents"][0]["suggest_networker_restart"])

        # 3. Corrupting nw-prod-1 DB must auto-recover nw-prod-1 ONLY; nw-prod-2 stays completely untouched!
        _, raw_corrupt = self._req("POST", "/api/v1/instances/nw-prod-1/mock/corrupt-db", {})
        corrupt_res = json.loads(raw_corrupt)
        self.assertEqual(corrupt_res["self_check_recovery"]["status"], "recovered")

        _, raw_m1 = self._req("GET", "/api/v1/instances/nw-prod-1/metrics")
        _, raw_m2 = self._req("GET", "/api/v1/instances/nw-prod-2/metrics")
        self.assertEqual(json.loads(raw_m1)["db_recoveries_total"], 1)
        self.assertEqual(json.loads(raw_m2)["db_recoveries_total"], 0)

        # 4. Register a 3rd isolated NetWorker instance dynamically via API
        code_create, raw_create = self._req(
            "POST",
            "/api/v1/instances",
            {
                "instance_id": "nw-prod-eu",
                "display_name": "NetWorker EU License Pool",
                "mock": True,
                "mock_scenario": "default",
                "networker_host": "nw-eu.corp.local",
                "source_high_water_pct": 88.0,
            },
        )
        self.assertEqual(code_create, 201)
        created = json.loads(raw_create)["instance"]
        self.assertEqual(created["instance_id"], "nw-prod-eu")
        self.assertIn("nw-prod-eu/smartworker.db", created["db_path"])

        # Verify custom per-instance threshold is isolated to nw-prod-eu
        _, raw_eu_cfg = self._req("GET", "/api/v1/instances/nw-prod-eu/config")
        self.assertEqual(json.loads(raw_eu_cfg)["steering"]["source_high_water_pct"], 88.0)

        # 5. Prometheus /metrics labels every instance separately
        _, prom = self._req("GET", "/metrics")
        self.assertIn("smartworker_managed_instances 3", prom)
        self.assertIn('smartworker_up{instance="nw-prod-1"} 1', prom)
        self.assertIn('smartworker_networker_restart_suggested{instance="nw-prod-2"} 1', prom)
        self.assertIn('smartworker_up{instance="nw-prod-eu"} 1', prom)

        # 6. Delete nw-prod-eu cleanly
        code_del, _ = self._req("DELETE", "/api/v1/instances/nw-prod-eu")
        self.assertEqual(code_del, 200)

    def test_load_instances_from_toml_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_dir = Path(tmpdir) / "instances"
            cfg_dir.mkdir()
            data_dir = Path(tmpdir) / "data"
            (cfg_dir / "nw-apac.toml").write_text(
                '[networker]\nbackend = "mock"\nhost = "nw-apac.corp.local"\n',
                encoding="utf-8",
            )
            (cfg_dir / "nw-emea.toml").write_text(
                '[networker]\nbackend = "mock"\nhost = "nw-emea.corp.local"\n[steering]\nsource_high_water_pct = 90.0\n',
                encoding="utf-8",
            )
            mgr = InstanceManager(data_dir=data_dir)
            loaded = mgr.load_instances_dir(cfg_dir)
            self.assertEqual(loaded, 2)
            self.assertEqual({c.instance_id for c in mgr.list_instances()}, {"nw-apac", "nw-emea"})
            self.assertNotEqual(mgr.get("nw-apac").base_config.db_path, mgr.get("nw-emea").base_config.db_path)
            self.assertEqual(mgr.get("nw-emea").base_config.steering.source_high_water_pct, 90.0)


if __name__ == "__main__":
    unittest.main()
