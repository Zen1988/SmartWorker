"""Unit & integration tests for Schedule Conflict detection, Merge Advisor, False-Positive suppression, and >=2 Full Retention Gaps."""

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

from smartworker.adapters import build_adapters
from smartworker.adapters.mock import MockEnvironment
from smartworker.adapters.networker_cli import parse_nsradmin_schedules
from smartworker.config import ScheduleAuditConfig, SmartWorkerConfig
from smartworker.db import StateStore
from smartworker.engines.schedule_engine import audit_schedules
from smartworker.models import FailedJob, SavesetRecord, WorkflowSchedule
from smartworker.orchestrator import SmartWorkerOrchestrator
from smartworker.reporting import render_text_report
from smartworker.server.app import create_app


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class TestScheduleEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)
        self.cfg = ScheduleAuditConfig()

    def test_hourly_daily_weekly_collision_correlates_false_positive_and_suggests_blackout_merge(self) -> None:
        schedules = [
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_db_weekly",
                action_name="backup",
                clients=["db01.corp.local"],
                saveset_scope="RMAN:/oradata",
                workload_type="database",
                cadence="weekly",
                start_time="22:00",
                estimated_duration_min=180,
                day_levels={"sun": "full", "mon": "skip", "tue": "skip", "wed": "skip", "thu": "skip", "fri": "skip", "sat": "skip"},
                retention_days=14,
            ),
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_db_daily",
                action_name="backup",
                clients=["db01.corp.local"],
                saveset_scope="RMAN:/oradata",
                workload_type="database",
                cadence="daily",
                start_time="22:00",
                estimated_duration_min=60,
                day_levels={"sun": "incr", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "incr"},
                retention_days=14,
            ),
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_db_hourly_logs",
                action_name="backup",
                clients=["db01.corp.local"],
                saveset_scope="RMAN:ARCHIVELOG",
                workload_type="db_logs",
                cadence="hourly",
                start_time="00:00",
                interval_hours=1.0,
                estimated_duration_min=15,
                day_levels={d: "logs" for d in ("sun", "mon", "tue", "wed", "thu", "fri", "sat")},
                blackout_windows=[],
                retention_days=14,
            ),
        ]
        failed = [
            FailedJob(
                job_id="job-fp-1",
                policy_name="Prod_DB",
                workflow_name="wf_db_hourly_logs",
                action_name="backup",
                client="db01.corp.local",
                failed_at=self.now - timedelta(hours=1),
                exit_code=1,
                error_message="Cannot start backup: workflow 'wf_db_weekly' is already running for client db01.corp.local",
            )
        ]

        conflicts, merges, gaps = audit_schedules(schedules, failed, [], self.cfg, self.now)

        # Must detect Daily+Weekly Sunday collision AND Hourly collisions
        ctypes = {c.conflict_type for c in conflicts}
        self.assertIn("DAILY_WEEKLY_COLLISION", ctypes)
        self.assertIn("HOURLY_WINDOW_COLLISION", ctypes)
        # False-positive job must be correlated to the conflict
        all_fp = {jid for c in conflicts for jid in c.false_positive_job_ids}
        self.assertIn("job-fp-1", all_fp)

        # Must generate ONE consolidated merge blueprint covering Hourly + Daily + Weekly with blackout!
        self.assertEqual(len(merges), 1)
        m = merges[0]
        self.assertEqual(m.strategy, "MERGE_WITH_HOURLY_BLACKOUT")
        self.assertIsNotNone(m.hourly_cadence)
        self.assertIn("22:00-01:30", m.hourly_cadence)
        self.assertGreaterEqual(m.proposed_retention_days, 15)
        self.assertEqual(m.eliminated_conflicts, len(conflicts))
        # Verify the proposed blackout actually eliminates collisions when re-audited!
        merged_schedules = [
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_db_unified",
                action_name="backup",
                clients=["db01.corp.local"],
                saveset_scope="RMAN:/oradata",
                workload_type="database",
                cadence="daily",
                start_time="22:00",
                estimated_duration_min=180,
                day_levels={"sun": "full", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "incr"},
                retention_days=m.proposed_retention_days,
                browse_days=m.proposed_browse_days,
            ),
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_db_hourly_logs",
                action_name="backup",
                clients=["db01.corp.local"],
                saveset_scope="RMAN:ARCHIVELOG",
                workload_type="db_logs",
                cadence="hourly",
                start_time="00:00",
                interval_hours=1.0,
                estimated_duration_min=15,
                day_levels={d: "logs" for d in ("sun", "mon", "tue", "wed", "thu", "fri", "sat")},
                blackout_windows=["22:00-01:30"],
                retention_days=m.proposed_retention_days,
                browse_days=m.proposed_browse_days,
            ),
        ]
        post_conflicts, post_merges, post_gaps = audit_schedules(merged_schedules, [], [], self.cfg, self.now)
        self.assertEqual(post_conflicts, [])
        self.assertEqual(post_merges, [])
        self.assertEqual(post_gaps, [])

    def test_seven_day_retention_fails_two_full_backup_rule_and_detects_gaps(self) -> None:
        """7-day retention on a weekly full CANNOT keep >=2 fulls to jump back to previous week incrementally."""
        schedules = [
            WorkflowSchedule(
                policy_name="Prod_FS",
                workflow_name="wf_7day_risky",
                action_name="backup",
                clients=["app01.corp.local"],
                saveset_scope="/data",
                cadence="daily",
                start_time="23:00",
                estimated_duration_min=90,
                day_levels={"sun": "full", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "skip"},
                retention_days=7,
                browse_days=7,
            ),
            # Valid retention (15d) but browse policy too short (7d) -> BROWSE_WINDOW_GAP
            WorkflowSchedule(
                policy_name="Prod_FS",
                workflow_name="wf_browse_short",
                action_name="backup",
                clients=["app02.corp.local"],
                saveset_scope="/data",
                cadence="daily",
                start_time="23:00",
                estimated_duration_min=60,
                day_levels={"sun": "full", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "incr"},
                retention_days=15,
                browse_days=7,
            ),
            # Incremental-only with zero fulls -> NO_FULL_BACKUP
            WorkflowSchedule(
                policy_name="Prod_Fin",
                workflow_name="wf_incr_only",
                action_name="backup",
                clients=["fin01.corp.local"],
                saveset_scope="/fin",
                cadence="daily",
                start_time="03:00",
                day_levels={d: "incr" for d in ("sun", "mon", "tue", "wed", "thu", "fri", "sat")},
                retention_days=14,
            ),
        ]
        # Only 1 valid full saveset on disk for app02 -> BELOW_MIN_FULL_COPIES!
        live_fulls = [
            SavesetRecord(
                ssid="ss-only-1",
                client="app02.corp.local",
                saveset_name="/data",
                level="full",
                completed_at=self.now - timedelta(days=2),
                logical_gib=250.0,
            )
        ]

        _conflicts, _merges, gaps = audit_schedules(schedules, [], live_fulls, self.cfg, self.now)
        by_type_client = {(g.gap_type, g.client): g for g in gaps}

        # 1. 7-day retention on app01 must be CRITICAL INSUFFICIENT_FULL_RETENTION recommending >= 15d!
        ret_gap = by_type_client[("INSUFFICIENT_FULL_RETENTION", "app01.corp.local")]
        self.assertEqual(ret_gap.severity, "CRITICAL")
        self.assertEqual(ret_gap.current_retention_days, 7)
        self.assertEqual(ret_gap.recommended_retention_days, 15)
        self.assertEqual(ret_gap.guaranteed_full_copies, 1)
        self.assertEqual(ret_gap.required_full_copies, 2)
        self.assertIn("previous week", ret_gap.summary.lower())

        # 2. Uncovered Saturday on app01
        cov_gap = by_type_client[("UNCOVERED_DAYS", "app01.corp.local")]
        self.assertEqual(cov_gap.uncovered_days, ["sat"])

        # 3. Browse window gap + only 1 full copy on disk on app02
        self.assertIn(("BROWSE_WINDOW_GAP", "app02.corp.local"), by_type_client)
        disk_gap = by_type_client[("BELOW_MIN_FULL_COPIES", "app02.corp.local")]
        self.assertEqual(disk_gap.actual_full_copies_on_disk, 1)

        # 4. Incremental-only chain on fin01
        self.assertEqual(by_type_client[("NO_FULL_BACKUP", "fin01.corp.local")].severity, "CRITICAL")

    def test_parse_nsradmin_schedules_cli_output(self) -> None:
        actions_out = """
policy name: Prod_FS;
workflow name: wf_app_files;
name: backup;
action type: backup;
start time: 23:00;
schedule activities: full, incr, incr, incr, incr, incr, skip;
retention period: 7 days;
browse period: 7 days;
destination pool: DD01_Backup_Pool;
clients: app01.corp.local;
enabled: Yes;

policy name: Prod_DB;
workflow name: wf_db_logs;
name: backup;
action type: backup;
start time: 00:00;
interval: 01:00;
schedule activities: incr, incr, incr, incr, incr, incr, incr;
retention period: 2 weeks;
destination pool: DD01_Backup_Pool;
clients: db01.corp.local;
enabled: Yes;
"""
        parsed = parse_nsradmin_schedules(actions_out, pool_to_dd={"DD01_Backup_Pool": "dd01"})
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0].workflow_name, "wf_app_files")
        self.assertEqual(parsed[0].retention_days, 7)
        self.assertEqual(parsed[0].day_levels["sun"], "full")
        self.assertEqual(parsed[0].day_levels["sat"], "skip")
        self.assertEqual(parsed[0].target_dd, "dd01")

        self.assertEqual(parsed[1].workflow_name, "wf_db_logs")
        self.assertEqual(parsed[1].cadence, "hourly")
        self.assertEqual(parsed[1].interval_hours, 1.0)
        self.assertEqual(parsed[1].retention_days, 14)

    def test_orchestrator_end_to_end_false_positive_suppression_and_reporting(self) -> None:
        env = MockEnvironment(now=self.now)
        cfg = SmartWorkerConfig(db_path=":memory:")
        store = StateStore(":memory:")
        try:
            nw, dds = build_adapters(cfg, mock=True, mock_env=env)
            orch = SmartWorkerOrchestrator(cfg, store, nw, dds)
            report = orch.run(apply=False, now=self.now)

            self.assertGreaterEqual(report.schedules_scanned, 7)
            self.assertGreaterEqual(len(report.schedule_conflicts), 3)
            self.assertGreaterEqual(len(report.schedule_merge_suggestions), 2)
            self.assertGreaterEqual(len(report.schedule_gaps), 3)

            # job-9004 must be suppressed as FALSE_POSITIVE_SCHEDULE_CONFLICT (never retried!)
            by_job = {d.job_id: d for d in report.retry_decisions}
            self.assertEqual(by_job["job-9004"].decision, "FALSE_POSITIVE_SCHEDULE_CONFLICT")
            self.assertEqual(by_job["job-9004"].category, "schedule_conflict")

            # Persisted in SQLite
            self.assertGreaterEqual(len(store.list_recent_schedule_conflicts()), 3)
            self.assertGreaterEqual(len(store.list_recent_schedule_gaps()), 3)

            # Rendered cleanly in CLI report
            txt = render_text_report(report)
            self.assertIn("SCHEDULE AUDIT: CONFLICTS, MERGE SUGGESTIONS & RETENTION GAPS", txt)
            self.assertIn("FALSE_POSITIVE_SCHEDULE_CONFLICT", txt)
            self.assertIn("INSUFFICIENT_FULL_RETENTION", txt)
            self.assertIn("MERGE_WITH_HOURLY_BLACKOUT", txt)
        finally:
            store.close()


class TestScheduleAuditApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmpdir.name) / "sched_api.db")
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.app = create_app(db_path=self.db_path, default_mock=True)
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

    def tearDown(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5.0)
        self._tmpdir.cleanup()

    def test_schedule_audit_endpoint_and_prometheus_metrics(self) -> None:
        with urllib.request.urlopen(f"{self.base_url}/api/v1/schedules/audit", timeout=5) as resp:
            audit = json.loads(resp.read().decode("utf-8"))
        self.assertGreaterEqual(audit["schedules_scanned"], 7)
        self.assertGreaterEqual(len(audit["conflicts"]), 3)
        self.assertGreaterEqual(len(audit["merge_suggestions"]), 2)
        self.assertTrue(any(g["gap_type"] == "INSUFFICIENT_FULL_RETENTION" for g in audit["gaps"]))

        # Trigger a run and verify Prometheus exposes schedule conflict & gap gauges
        req = urllib.request.Request(
            f"{self.base_url}/api/v1/runs",
            data=json.dumps({"apply": False, "mock": True}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            run_data = json.loads(resp.read().decode("utf-8"))
        self.assertGreaterEqual(len(run_data["schedule_conflicts"]), 3)
        self.assertGreaterEqual(len(run_data["schedule_gaps"]), 3)

        with urllib.request.urlopen(f"{self.base_url}/metrics", timeout=5) as resp:
            prom = resp.read().decode("utf-8")
        self.assertIn("smartworker_schedule_conflicts_active", prom)
        self.assertIn('smartworker_schedule_gaps_active{severity="critical"}', prom)
        self.assertIn("smartworker_schedule_merge_suggestions_active", prom)

    def test_one_click_orchestrate_and_smart_onboarding_api(self) -> None:
        # 1. 1-click Orchestrate All Schedule Fixes -> drops conflicts & gaps to 0!
        req_orch = urllib.request.Request(
            f"{self.base_url}/api/v1/schedules/orchestrate",
            data=json.dumps({"action": "all", "apply": True, "mock": True}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_orch, timeout=5) as resp:
            orch = json.loads(resp.read().decode("utf-8"))
        self.assertTrue(orch["all_ok"])
        self.assertGreaterEqual(orch["changes_count"], 4)
        self.assertEqual(orch["post_audit"]["conflicts_count"], 0)
        self.assertEqual(orch["post_audit"]["gaps_count"], 0)

        # 2. Smart Client Onboarding: user specifies ONLY 7 recovery days (+ hourly RPO)
        req_plan = urllib.request.Request(
            f"{self.base_url}/api/v1/onboarding/plan",
            data=json.dumps({
                "client": "new-pay-db-01.corp.local",
                "desired_recovery_days": 7,
                "saveset_scope": "RMAN:/oradata",
                "workload_type": "database",
                "include_hourly": True,
                "hourly_interval_hours": 1.0,
                "estimated_full_gib": 600.0,
                "mock": True,
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_plan, timeout=5) as resp:
            planned = json.loads(resp.read().decode("utf-8"))
        plan = planned["plan"]
        self.assertEqual(plan["desired_recovery_days"], 7)
        self.assertEqual(plan["effective_retention_days"], 15)
        self.assertGreaterEqual(plan["guaranteed_full_copies"], 2)
        self.assertEqual(plan["selected_dd"], "dd02")  # Auto-picked healthiest DD (68% vs dd01 88.5%)
        self.assertIsNotNone(plan["hourly_blackout_window"])
        self.assertTrue(plan["conflicts_verified_zero"])
        self.assertTrue(plan["gaps_verified_zero"])

        # 3. 1-Click Provision to NetWorker -> 0 conflicts, 0 gaps after provisioning!
        req_prov = urllib.request.Request(
            f"{self.base_url}/api/v1/onboarding/provision",
            data=json.dumps({
                "client": "new-pay-db-01.corp.local",
                "desired_recovery_days": 30,
                "saveset_scope": "RMAN:/oradata",
                "workload_type": "database",
                "include_hourly": True,
                "estimated_full_gib": 600.0,
                "mock": True,
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_prov, timeout=5) as resp:
            prov = json.loads(resp.read().decode("utf-8"))
        self.assertTrue(prov["change"]["executed"])
        self.assertTrue(prov["change"]["ok"])
        self.assertEqual(prov["plan"]["effective_retention_days"], 38)  # 30d + 7d full cycle + 1d buffer
        self.assertEqual(prov["post_audit"]["conflicts_count"], 0)
        self.assertEqual(prov["post_audit"]["gaps_count"], 0)


if __name__ == "__main__":
    unittest.main()
