"""Unit & integration tests for DD read-only + stuck/zombie jobs + failure storm incident detection."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from smartworker.adapters import build_adapters
from smartworker.adapters.mock import MockEnvironment
from smartworker.config import IncidentConfig, SmartWorkerConfig
from smartworker.db import StateStore
from smartworker.engines.incident_engine import detect_incidents
from smartworker.models import ActiveJob, DataDomainStatus, NetWorkerDevice, RetryDecision
from smartworker.orchestrator import SmartWorkerOrchestrator
from smartworker.reporting import render_text_report


class TestIncidentEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)

    def test_readonly_storm_scenario_suggests_networker_restart_without_quiet_window_abort(self) -> None:
        """Zombie jobs must NOT cause quiet-window abort; full read-only cascade must suggest NW restart."""
        env = MockEnvironment(now=self.now, scenario="readonly_storm")
        cfg = SmartWorkerConfig(db_path=":memory:", require_quiet_window=True)
        store = StateStore(":memory:")
        try:
            nw, dds = build_adapters(cfg, mock=True, mock_env=env)
            orch = SmartWorkerOrchestrator(cfg, store, nw, dds)
            report = orch.run(apply=False, force=False, now=self.now)

            # Must NOT abort even though 2 zombie jobs are active!
            self.assertIsNone(report.aborted_reason)
            self.assertEqual(len(report.stuck_jobs), 2)
            self.assertEqual(len(report.readonly_devices), 2)
            self.assertEqual(len(report.incidents), 1)

            inc = report.incidents[0]
            self.assertEqual(inc.severity, "CRITICAL")
            self.assertEqual(inc.incident_code, "READONLY_ZOMBIE_CASCADE")
            self.assertEqual(inc.recommended_action, "SUGGEST_RESTART_NETWORKER_SERVICE")
            self.assertTrue(inc.suggest_networker_restart)
            self.assertGreaterEqual(inc.cascade_failure_count, 4)
            # Because DD01 is 98.2% full, runbook step 1 must warn to free space BEFORE restarting NetWorker
            self.assertIn("FIRST free space", inc.runbook_steps[0])
            self.assertTrue(any("systemctl restart networker" in s for s in inc.runbook_steps))

            # All 4 read-only failed jobs must be BLOCK_CAPACITY (never blind-retried!)
            ro_decisions = [d for d in report.retry_decisions if d.job_id.startswith("job-ro-")]
            self.assertEqual(len(ro_decisions), 4)
            self.assertTrue(all(d.decision == "BLOCK_CAPACITY" for d in ro_decisions))

            # Transient failures targeting read-only dd01 must also be held (BLOCK_DD_READONLY)
            trans_on_ro = [d for d in report.retry_decisions if d.job_id in ("job-9001", "job-9003")]
            self.assertTrue(all(d.decision == "BLOCK_DD_READONLY" for d in trans_on_ro))

            # Incident persisted in SQLite & rendered in text report
            self.assertEqual(len(store.list_recent_incidents()), 1)
            txt = render_text_report(report)
            self.assertIn("SUGGEST_RESTART_NETWORKER_SERVICE", txt)
            self.assertIn("READONLY_ZOMBIE_CASCADE", txt)
        finally:
            store.close()

    def test_readonly_failure_storm_even_without_zombie_jobs_suggests_restart(self) -> None:
        dd_statuses = [
            DataDomainStatus(name="dd01", total_gib=100_000.0, used_gib=72_000.0, cleanable_gib=0.0, status="healthy")
        ]
        devices = [
            NetWorkerDevice(name="dd01_dev1", pool_name="DD01_Pool", target_dd="dd01", read_only=True)
        ]
        retries = [
            RetryDecision(
                job_id=f"j-{i}",
                tree_id="P/W/A",
                client=f"c-{i}",
                category="capacity_full",
                matched_rule_id="CAP_DD_READONLY",
                matched_pattern="read-only",
                decision="BLOCK_CAPACITY",
                reason="read-only device",
            )
            for i in range(3)
        ]
        incidents, ro_devs, stuck = detect_incidents(
            dd_statuses, devices, [], retries, IncidentConfig(failure_storm_threshold=3), self.now
        )
        self.assertEqual(len(ro_devs), 1)
        self.assertEqual(len(stuck), 0)
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0].incident_code, "DD_READONLY_STORM")
        self.assertTrue(incidents[0].suggest_networker_restart)
        # Since DD01 is 72% (< 95%), step 1 goes straight to restarting NetWorker service
        self.assertIn("Restart NetWorker", incidents[0].runbook_steps[0])

    def test_healthy_recent_active_job_is_not_flagged_as_stuck(self) -> None:
        dd_statuses = [
            DataDomainStatus(name="dd01", total_gib=100_000.0, used_gib=50_000.0, cleanable_gib=0.0, status="healthy")
        ]
        recent_job = ActiveJob(
            job_id="j-ok",
            policy_name="P",
            workflow_name="W",
            action_name="A",
            client="c1",
            started_at=self.now - timedelta(hours=2),
            state="ACTIVE",
        )
        incidents, ro_devs, stuck = detect_incidents(
            dd_statuses, [], [recent_job], [], IncidentConfig(stuck_job_hours=12.0), self.now
        )
        self.assertEqual(incidents, [])
        self.assertEqual(ro_devs, [])
        self.assertEqual(stuck, [])


if __name__ == "__main__":
    unittest.main()
