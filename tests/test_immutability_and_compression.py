"""Comprehensive unit & API tests for Immutability (MTree Retention Lock),
Compression Inconsistency Detection (e.g., 1x vs 30x peers), and Stalled MTree Cleanup Resolution.
"""

from __future__ import annotations

import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import uvicorn

from smartworker.adapters.datadomain_ssh import (
    parse_dd_duration_days,
    parse_dd_mtree_compression,
    parse_dd_mtree_retention_lock,
    parse_dd_mtree_snapshots,
)
from smartworker.adapters.mock import MockDataDomainAdapter, MockEnvironment, MockNetWorkerAdapter
from smartworker.cli_wrapper import execute_wrapped_cli
from smartworker.config import ImmutabilityAuditConfig, SmartWorkerConfig, load_config
from smartworker.db import StateStore
from smartworker.engines.immutability_engine import (
    audit_compression_consistency,
    audit_immutability_and_cleanup,
    collect_mtree_telemetry,
    resolve_all_immutability_findings,
    resolve_immutability_finding,
)
from smartworker.models import (
    DataDomainStatus,
    MTreeTelemetry,
    SavesetRecord,
    StaleSaveset,
    WorkflowTree,
)
from smartworker.orchestrator import SmartWorkerOrchestrator
from smartworker.reporting import render_text_report
from smartworker.server.app import create_app


class TestDdSshImmutabilityParsers(unittest.TestCase):
    def test_parse_dd_duration_days(self) -> None:
        self.assertAlmostEqual(parse_dd_duration_days("12 hours") or 0.0, 0.5)
        self.assertAlmostEqual(parse_dd_duration_days("14 days") or 0.0, 14.0)
        self.assertAlmostEqual(parse_dd_duration_days("1 year") or 0.0, 365.0)
        self.assertAlmostEqual(parse_dd_duration_days("30d") or 0.0, 30.0)
        self.assertIsNone(parse_dd_duration_days("none"))

    def test_parse_mtree_compression_and_retention_lock_and_snapshots(self) -> None:
        comp_txt = """
        Total:
          Pre-Comp (GiB): 30,000.0
          Post-Comp (GiB): 1,000.0
          Global-Comp Factor: 15.0x
          Local-Comp Factor: 2.0x
          Total-Comp Factor: 30.0x
        """
        comp = parse_dd_mtree_compression(comp_txt)
        self.assertAlmostEqual(comp["pre_comp_gib"] or 0.0, 30000.0)
        self.assertAlmostEqual(comp["post_comp_gib"] or 0.0, 1000.0)
        self.assertAlmostEqual(comp["total_comp_ratio"] or 0.0, 30.0)

        rl_txt = """
        Retention-lock status: enabled
        Mode: governance
        Minimum retention period: 30 days
        Maximum retention period: 90 days
        Automatic retention period: 30 days
        Automatic retention lock: enabled
        """
        rl = parse_dd_mtree_retention_lock(rl_txt)
        self.assertTrue(rl["retention_lock_enabled"])
        self.assertEqual(rl["retention_lock_mode"], "governance")
        self.assertAlmostEqual(rl["min_retention_days"], 30.0)  # type: ignore[arg-type]
        self.assertAlmostEqual(rl["max_retention_days"], 90.0)  # type: ignore[arg-type]
        self.assertTrue(rl["automatic_retention_lock"])

        snap_txt = """
        Snapshot Name                  Pre-Comp (GiB)   Status
        ----------------------------   --------------   --------
        snap-active-20261222                  1200.0    active
        snap-old-20261101                     1800.0    expired
        snap-stale-20261015                    900.0    stale
        """
        stale = parse_dd_mtree_snapshots(snap_txt)
        self.assertEqual(stale, ["snap-old-20261101", "snap-stale-20261015"])


class TestCompressionConsistencyEngine(unittest.TestCase):
    def test_flags_1x_mtree_against_30x_peers_and_marks_immutable_critical(self) -> None:
        cfg = ImmutabilityAuditConfig()
        dds = [
            DataDomainStatus(
                name="dd01",
                total_gib=100_000.0,
                used_gib=50_000.0,
                cleanable_gib=500.0,
                mtrees=[
                    MTreeTelemetry(
                        dd_name="dd01",
                        mtree_path="/data/col1/good_a",
                        pre_comp_gib=30_000.0,
                        post_comp_gib=1_000.0,
                        global_comp_factor=15.0,
                        local_comp_factor=2.0,
                        total_comp_ratio=30.0,
                    ),
                    MTreeTelemetry(
                        dd_name="dd01",
                        mtree_path="/data/col1/good_b",
                        pre_comp_gib=30_000.0,
                        post_comp_gib=1_000.0,
                        global_comp_factor=15.0,
                        local_comp_factor=2.0,
                        total_comp_ratio=30.0,
                    ),
                    MTreeTelemetry(
                        dd_name="dd01",
                        mtree_path="/data/col1/bad_1x_imm",
                        pre_comp_gib=10_000.0,
                        post_comp_gib=10_000.0,
                        global_comp_factor=1.0,
                        local_comp_factor=1.0,
                        total_comp_ratio=1.0,
                        retention_lock_enabled=True,
                        retention_lock_mode="compliance",
                    ),
                ],
            )
        ]
        mtrees_by_dd = collect_mtree_telemetry(dds)
        anomalies = audit_compression_consistency(dds, mtrees_by_dd, [], [], cfg)

        self.assertEqual(len(anomalies), 1)
        a = anomalies[0]
        self.assertEqual(a.mtree_path, "/data/col1/bad_1x_imm")
        self.assertEqual(a.issue_code, "IMMUTABLE_UNCOMPRESSED_BLOAT")
        self.assertEqual(a.severity, "CRITICAL")
        self.assertAlmostEqual(a.actual_comp_ratio, 1.0)
        self.assertAlmostEqual(a.peer_median_comp_ratio, 30.0)
        self.assertGreater(a.wasted_post_comp_gib, 9_500.0)

    def test_flags_saveset_peer_inconsistency_even_without_mtrees(self) -> None:
        now = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
        cfg = ImmutabilityAuditConfig()
        savesets = [
            SavesetRecord("ss1", "db01", "/oradata", "full", now, logical_gib=3000.0, post_comp_gib=100.0, target_dd="dd01"),
            SavesetRecord("ss2", "db02", "/oradata", "full", now, logical_gib=3000.0, post_comp_gib=100.0, target_dd="dd01"),
            SavesetRecord("ss3", "db03-tde", "/oradata", "full", now, logical_gib=3000.0, post_comp_gib=2950.0, target_dd="dd01"),
        ]
        anomalies = audit_compression_consistency([], {}, savesets, [], cfg)
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].client, "db03-tde")
        self.assertEqual(anomalies[0].issue_code, "COMPRESSION_NOT_HAPPENING_1X")
        self.assertAlmostEqual(anomalies[0].peer_median_comp_ratio, 30.0)


class TestImmutabilityMismatchAndStalledCleanupEngine(unittest.TestCase):
    def test_detects_policy_mismatches_and_match_but_stalled_blockers(self) -> None:
        now = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
        cfg = ImmutabilityAuditConfig()
        dd = DataDomainStatus(
            name="dd01",
            total_gib=100_000.0,
            used_gib=70_000.0,
            cleanable_gib=800.0,
            last_clean_at=now - timedelta(days=10),
            mtrees=[
                # 1. NW 14d < MTree min 30d (MISMATCH_NW_BELOW_MTREE_MIN)
                MTreeTelemetry(
                    dd_name="dd01",
                    mtree_path="/data/col1/mt_min_mismatch",
                    pre_comp_gib=5000.0,
                    post_comp_gib=200.0,
                    retention_lock_enabled=True,
                    retention_lock_mode="governance",
                    min_retention_days=30.0,
                    max_retention_days=90.0,
                    expired_unreclaimed_gib=300.0,
                ),
                # 2. NW 60d > MTree max 30d (MISMATCH_NW_ABOVE_MTREE_MAX)
                MTreeTelemetry(
                    dd_name="dd01",
                    mtree_path="/data/col1/mt_max_mismatch",
                    pre_comp_gib=5000.0,
                    post_comp_gib=200.0,
                    retention_lock_enabled=True,
                    retention_lock_mode="compliance",
                    min_retention_days=14.0,
                    max_retention_days=30.0,
                ),
                # 3. Policy MATCHES (14d within 7d..90d) YET Compliance lock + Replication lag + Dependency chain!
                MTreeTelemetry(
                    dd_name="dd01",
                    mtree_path="/data/col1/mt_comp_stalled",
                    pre_comp_gib=8000.0,
                    post_comp_gib=400.0,
                    retention_lock_enabled=True,
                    retention_lock_mode="compliance",
                    min_retention_days=7.0,
                    max_retention_days=90.0,
                    dd_default_retention_days=14.0,
                    expired_locked_files_count=12,
                    expired_unreclaimed_gib=650.0,
                    earliest_unlock_at=now + timedelta(days=5),
                    replication_lag_hours=48.0,
                    dd_clean_enabled=False,
                ),
            ],
        )
        workflows = [
            WorkflowTree("P1", "wf_min", "backup", "Pool1", "dd01", ["c1"], 14, 500, 20, 200, mtree_name="/data/col1/mt_min_mismatch", immutability_enabled=True),
            WorkflowTree("P2", "wf_max", "backup", "Pool1", "dd01", ["c2"], 60, 500, 20, 200, mtree_name="/data/col1/mt_max_mismatch", immutability_enabled=True),
            WorkflowTree("P3", "wf_stalled", "backup", "Pool1", "dd01", ["c3"], 14, 500, 20, 200, mtree_name="/data/col1/mt_comp_stalled", immutability_enabled=True),
        ]
        stale = [
            StaleSaveset(
                ssid="ss-full-dep",
                cloneid="1",
                client="c3",
                saveset_name="/data",
                target_dd="dd01",
                volume="vol1",
                pool_name="Pool1",
                created_at=now - timedelta(days=20),
                state="expired",
                logical_gib=500.0,
                estimated_post_comp_gib=150.0,
                retention_expires_at=now - timedelta(days=2),
                mtree_name="/data/col1/mt_comp_stalled",
                dependent_child_ssids=["ss-incr-child-1", "ss-incr-child-2"],
            ),
        ]

        findings = audit_immutability_and_cleanup([dd], {"dd01": dd.mtrees}, workflows, [], stale, cfg, now=now)
        codes = {f.issue_code for f in findings}
        self.assertIn("MISMATCH_NW_BELOW_MTREE_MIN", codes)
        self.assertIn("MISMATCH_NW_ABOVE_MTREE_MAX", codes)
        self.assertIn("MATCH_STALLED_COMPLIANCE_LOCK", codes)
        self.assertIn("MATCH_STALLED_DEPENDENCY_CHAIN", codes)
        self.assertIn("MATCH_STALLED_REPLICATION_LAG", codes)
        self.assertIn("MATCH_STALLED_DD_CLEAN_OVERDUE", codes)

        # Compliance lock finding MUST NEVER allow auto-revert!
        comp_finding = next(f for f in findings if f.issue_code == "MATCH_STALLED_COMPLIANCE_LOCK")
        self.assertFalse(comp_finding.can_auto_resolve)
        self.assertEqual(comp_finding.resolution_action, "WAIT_COMPLIANCE_UNLOCK")

        # Even if explicitly forced with strategy_override, Compliance revert is strictly REFUSED
        env = MockEnvironment(now=now)
        res = resolve_immutability_finding(
            finding=comp_finding,
            nw=MockNetWorkerAdapter(env),
            dd_adapters_by_name={"dd01": MockDataDomainAdapter(env, "dd01")},
            workflows=workflows,
            schedules=[],
            stale_savesets=stale,
            cfg=cfg,
            now=now,
            apply=True,
            strategy_override="REVERT_GOVERNANCE_LOCK_AND_CLEAN",
        )
        self.assertFalse(res.ok)
        self.assertFalse(res.executed)
        self.assertIn("REFUSED", res.summary)

    def test_mock_environment_full_resolution_clears_all_auto_resolvable_issues(self) -> None:
        now = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
        env = MockEnvironment(now=now)
        nw = MockNetWorkerAdapter(env)
        dd1 = MockDataDomainAdapter(env, "dd01")
        dd2 = MockDataDomainAdapter(env, "dd02")
        dd_map = {"dd01": dd1, "dd02": dd2}
        cfg = ImmutabilityAuditConfig()

        dd_statuses = [dd1.get_status(), dd2.get_status()]
        mtrees = collect_mtree_telemetry(dd_statuses, dd_map)

        comp = audit_compression_consistency(dd_statuses, mtrees, nw.list_recent_full_savesets(now - timedelta(days=45)), nw.list_workflow_trees(), cfg)
        self.assertTrue(any(c.mtree_path == "/data/col1/nw_dd01_vm" and c.issue_code == "IMMUTABLE_UNCOMPRESSED_BLOAT" for c in comp))

        findings = audit_immutability_and_cleanup(
            dd_statuses, mtrees, nw.list_workflow_trees(), nw.list_workflow_schedules(), nw.list_stale_savesets(), cfg, now=now
        )
        categories = {f.category for f in findings}
        self.assertEqual(categories, {"POLICY_MISMATCH", "MATCH_CLEANUP_STALLED"})

        # Dry-run preview must not mutate state
        dry_results = resolve_all_immutability_findings(
            findings, nw, dd_map, nw.list_workflow_trees(), nw.list_workflow_schedules(), nw.list_stale_savesets(), cfg, now=now, apply=False
        )
        self.assertGreaterEqual(len(dry_results), 4)
        self.assertTrue(all(not r.executed and r.ok for r in dry_results))

        # Apply resolves all mismatches + stale snapshots + Governance lock + orphans + DD clean
        apply_results = resolve_all_immutability_findings(
            findings, nw, dd_map, nw.list_workflow_trees(), nw.list_workflow_schedules(), nw.list_stale_savesets(), cfg, now=now, apply=True
        )
        self.assertTrue(all(r.executed and r.ok for r in apply_results))

        # Re-audit: every policy mismatch & stalled cleanup on the mock MTrees is now resolved!
        post_statuses = [dd1.get_status(), dd2.get_status()]
        post_mtrees = collect_mtree_telemetry(post_statuses, dd_map)
        post_findings = audit_immutability_and_cleanup(
            post_statuses, post_mtrees, nw.list_workflow_trees(), nw.list_workflow_schedules(), nw.list_stale_savesets(), cfg, now=now
        )
        self.assertEqual(post_findings, [])

    def test_orchestrator_report_cli_wrapper_and_example_toml(self) -> None:
        cfg_example = load_config(Path(__file__).resolve().parents[1] / "config" / "smartworker.example.toml")
        self.assertTrue(cfg_example.immutability_audit.enabled)
        self.assertAlmostEqual(cfg_example.immutability_audit.min_acceptable_comp_ratio, 2.0)

        now = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
        env = MockEnvironment(now=now)
        cfg = SmartWorkerConfig(db_path=":memory:")
        store = StateStore(":memory:")
        try:
            orch = SmartWorkerOrchestrator(
                cfg=cfg,
                store=store,
                nw=MockNetWorkerAdapter(env),
                dd_adapters=[MockDataDomainAdapter(env, "dd01"), MockDataDomainAdapter(env, "dd02")],
            )
            report = orch.run(apply=False, now=now)
            self.assertGreaterEqual(len(report.compression_anomalies), 1)
            self.assertGreaterEqual(len(report.immutability_findings), 3)

            text = render_text_report(report)
            self.assertIn("[11] COMPRESSION CONSISTENCY AUDIT", text)
            self.assertIn("[12] IMMUTABILITY & MTREE CLEANUP AUDIT", text)
        finally:
            store.close()

        # Test new allowlisted DD immutability CLI commands + Compliance safety guard
        res_comp = execute_wrapped_cli("dd-mtree-compression", "dd01 /data/col1/nw_dd01_vm", "viewer", cfg, mock=True, mock_env=env)
        self.assertTrue(res_comp["ok"])
        self.assertIn("1.05x", res_comp["output"])

        res_rl = execute_wrapped_cli("dd-mtree-rl-show", "dd01 /data/col1/nw_dd01_web", "viewer", cfg, mock=True, mock_env=env)
        self.assertTrue(res_rl["ok"])
        self.assertIn("Min: 30.0d", res_rl["output"])

        res_comp_revert = execute_wrapped_cli("dd-mtree-rl-revert", "dd02 /data/col1/nw_dd02_archive", "admin", cfg, mock=True, mock_env=env)
        self.assertFalse(res_comp_revert["ok"])
        self.assertIn("Compliance", res_comp_revert["output"])


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class TestImmutabilityApiEndpoints(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.app = create_app(
            data_dir=self._tmpdir.name,
            db_path=str(Path(self._tmpdir.name) / "imm.db"),
            default_mock=True,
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

    def test_audit_resolve_and_prometheus_metrics_api(self) -> None:
        # 1. GET audit
        body = self._get_json("/api/v1/immutability/audit")
        self.assertGreaterEqual(body["compression_anomalies_count"], 1)
        self.assertGreaterEqual(body["policy_mismatches_count"], 2)
        self.assertGreaterEqual(body["stalled_cleanups_count"], 2)

        # 2. Dry-run resolve single mismatch with strategy_override (align NetWorker instead of DD MTree)
        mismatch = next(f for f in body["immutability_findings"] if f["issue_code"] == "MISMATCH_NW_BELOW_MTREE_MIN")
        dry_data = self._post_json(
            "/api/v1/immutability/resolve",
            {
                "finding_id": mismatch["finding_id"],
                "apply": False,
                "strategy_override": "ALIGN_NW_RETENTION_TO_MTREE",
            },
        )
        self.assertEqual(dry_data["mode"], "dry_run")
        self.assertEqual(dry_data["resolutions"][0]["action"], "ALIGN_NW_RETENTION_TO_MTREE")

        # 3. Apply resolve_all -> clears all auto-resolvable findings
        apply_data = self._post_json(
            "/api/v1/immutability/resolve",
            {"resolve_all": True, "apply": True},
        )
        self.assertTrue(apply_data["all_ok"])
        self.assertEqual(apply_data["post_audit"]["policy_mismatches_count"], 0)
        self.assertEqual(apply_data["post_audit"]["stalled_cleanups_count"], 0)

        # 4. Run pipeline & verify Prometheus metrics expose new gauges
        run_data = self._post_json("/api/v1/runs", {"apply": False, "mock": True})
        self.assertIn("compression_anomalies", run_data)
        self.assertIn("immutability_findings", run_data)
        with urllib.request.urlopen(f"{self.base_url}/metrics", timeout=5) as resp:
            prom_text = resp.read().decode("utf-8")
        self.assertIn("smartworker_compression_anomalies_active", prom_text)
        self.assertIn("smartworker_immutability_findings_active", prom_text)


if __name__ == "__main__":
    unittest.main()
