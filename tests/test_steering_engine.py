"""Unit tests for deterministic DD steering, elephant-job skipping, drift, and pending reclaims."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from smartworker.adapters.mock import MockDataDomainAdapter, MockEnvironment, MockNetWorkerAdapter
from smartworker.config import GrowthConfig, SteeringConfig
from smartworker.db import StateStore
from smartworker.engines.growth_engine import detect_growth_anomalies
from smartworker.engines.reconciler import reconcile_state
from smartworker.engines.steering_engine import evaluate_and_steer


class TestSteeringAndReconciler(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)
        self.env = MockEnvironment(now=self.now)
        self.nw = MockNetWorkerAdapter(self.env)
        self.dd_adapters = [MockDataDomainAdapter(self.env, k) for k in self.env.data_domains]
        self.store = StateStore(":memory:")
        self.steering_cfg = SteeringConfig(
            source_high_water_pct=85.0,
            source_target_after_move_pct=78.0,
            target_eligible_max_pct=70.0,
            target_max_after_move_pct=80.0,
            pool_map_by_dd={"dd01": "DD01_Backup_Pool", "dd02": "DD02_Backup_Pool"},
        )

    def tearDown(self) -> None:
        self.store.close()

    def test_elephant_skipped_clone_blocked_bloat_blocked_and_clean_jobs_selected(self) -> None:
        dd_statuses = [d.get_status() for d in self.dd_adapters]
        workflows = self.nw.list_workflow_trees()
        anomalies = detect_growth_anomalies(
            self.nw, self.store, self.env.savesets, GrowthConfig(), apply=False
        )

        evals, projections, _notes = evaluate_and_steer(
            nw=self.nw,
            store=self.store,
            dd_statuses=dd_statuses,
            workflows=workflows,
            active_pending_reclaim_by_dd={"dd01": 0.0, "dd02": 0.0},
            anomalies=anomalies,
            cfg=self.steering_cfg,
            now=self.now,
            apply=False,
        )

        by_wf = {e.workflow_name: e for e in evals}
        # 1) wf_erp_oracle is too huge for dd02 ceiling (80%) -> skipped!
        self.assertEqual(by_wf["wf_erp_oracle"].decision, "SKIP_TARGET_CEILING")
        # 2) wf_core_ccr clones to dd02 -> skipped!
        self.assertEqual(by_wf["wf_core_ccr"].decision, "SKIP_CLONE_CONFLICT")
        # 3) wf_app_files had abnormal dump spike -> skipped!
        self.assertEqual(by_wf["wf_app_files"].decision, "SKIP_ANOMALY_BLOAT")
        # 4) wf_web_tier (14d) + wf_vm_branch (21d) are clean and fit safely <= 80% -> SELECTED!
        self.assertEqual(by_wf["wf_web_tier"].decision, "SELECTED")
        self.assertEqual(by_wf["wf_vm_branch"].decision, "SELECTED")

        proj_by_dd = {p.name: p for p in projections}
        # DD02 projected immediate usage must stay strictly <= 80.0%
        self.assertLessEqual(proj_by_dd["dd02"].projected_immediate_pct, 80.0)
        # DD01 projected after reclaim drops <= 78.0%
        self.assertLessEqual(proj_by_dd["dd01"].projected_after_reclaim_pct, 78.0)
        # Dry-run must NOT mutate mock NetWorker
        self.assertEqual(self.nw.steered_actions, [])

    def test_pending_reclaim_prevents_day2_over_evacuation_and_matures_after_clean(self) -> None:
        dd_statuses = [d.get_status() for d in self.dd_adapters]
        workflows = self.nw.list_workflow_trees()
        anomalies = detect_growth_anomalies(
            self.nw, self.store, self.env.savesets, GrowthConfig(), apply=True
        )

        # Day 1 APPLY: moves wf_web_tier (5200 GiB, 14d) and wf_vm_branch (4500 GiB, 21d)
        reconcile_state(self.store, "r1", self.now, dd_statuses, workflows, apply=True)
        evals1, _, _ = evaluate_and_steer(
            self.nw, self.store, dd_statuses, workflows, {"dd01": 0.0, "dd02": 0.0},
            anomalies, self.steering_cfg, self.now, apply=True,
        )
        selected1 = [e for e in evals1 if e.decision == "SELECTED"]
        self.assertEqual(len(selected1), 2)
        self.assertEqual(len(self.store.list_pending_reclaims(source_dd="dd01")), 2)

        # Day 2: DD01 physical used_gib is STILL 88.5% (no expiry/cleaning yet!),
        # but effective usage subtracts 1500 cleanable + 9700 pending = 77.3% (< 85%) -> NO extra moves!
        day2 = self.now + timedelta(days=1)
        drift, matured, pending_map = reconcile_state(
            self.store, "r2", day2, dd_statuses, self.nw.list_workflow_trees(), apply=True
        )
        self.assertEqual(drift, [])
        self.assertEqual(matured, 0)
        self.assertAlmostEqual(pending_map["dd01"], 9700.0, places=1)

        evals2, _, _ = evaluate_and_steer(
            self.nw, self.store, dd_statuses, self.nw.list_workflow_trees(),
            pending_map, anomalies, self.steering_cfg, day2, apply=True,
        )
        self.assertEqual(evals2, [])

        # Day 25: Savesets expired and DD01 cleaning ran on Day 24 -> pending reclaims resolve!
        day25 = self.now + timedelta(days=25)
        self.env.data_domains["dd01"].last_clean_at = self.now + timedelta(days=24)
        self.env.data_domains["dd01"].used_gib = 78_000.0
        _drift3, matured3, pending_map3 = reconcile_state(
            self.store, "r3", day25, [d.get_status() for d in self.dd_adapters],
            self.nw.list_workflow_trees(), apply=True,
        )
        self.assertEqual(matured3, 2)
        self.assertAlmostEqual(pending_map3["dd01"], 0.0, places=1)

    def test_out_of_band_admin_drift_detected(self) -> None:
        dd_statuses = [d.get_status() for d in self.dd_adapters]
        reconcile_state(self.store, "r1", self.now, dd_statuses, self.nw.list_workflow_trees(), apply=True)

        # Simulate a human admin manually moving wf_web_tier to dd02 in NetWorker
        for wf in self.env.workflows:
            if wf.workflow_name == "wf_web_tier":
                wf.target_dd = "dd02"
                wf.pool_name = "DD02_Backup_Pool"

        drift, _, _ = reconcile_state(
            self.store, "r2", self.now + timedelta(days=1), dd_statuses, self.nw.list_workflow_trees(), apply=True
        )
        self.assertEqual(len(drift), 1)
        self.assertEqual(drift[0].previous_dd, "dd01")
        self.assertEqual(drift[0].live_dd, "dd02")


if __name__ == "__main__":
    unittest.main()
