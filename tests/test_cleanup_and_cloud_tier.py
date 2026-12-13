"""Unit & integration tests for Tier 1 stale cleanup, Tier 2 Cloud Tier offload, and 3-tier relief ladder."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from smartworker.adapters import build_adapters
from smartworker.adapters.mock import MockDataDomainAdapter, MockEnvironment, MockNetWorkerAdapter
from smartworker.config import CleanupConfig, CloudTierConfig, SmartWorkerConfig
from smartworker.db import StateStore
from smartworker.engines.cleanup_engine import evaluate_and_cleanup
from smartworker.engines.cloud_tier_engine import evaluate_and_offload_to_cloud_tier
from smartworker.models import CloudTierCandidate, StaleSaveset
from smartworker.orchestrator import SmartWorkerOrchestrator


class TestCleanupAndCloudTier(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)
        self.env = MockEnvironment(now=self.now)
        self.nw = MockNetWorkerAdapter(self.env)
        self.dd_adapters = {k: MockDataDomainAdapter(self.env, k) for k in self.env.data_domains}

    def test_stale_cleanup_grace_period_and_unexpired_safety_guard(self) -> None:
        # Add an erroneously flagged "expired" saveset whose retention is still in the future
        self.env.stale_savesets.append(
            StaleSaveset(
                ssid="ss-still-valid",
                cloneid="1004",
                client="finance-db",
                saveset_name="/fin",
                target_dd="dd01",
                volume="DD01_Backup_Pool.001",
                pool_name="DD01_Backup_Pool",
                created_at=self.now - timedelta(days=10),
                retention_expires_at=self.now + timedelta(days=20),
                state="expired",
                logical_gib=500.0,
                estimated_post_comp_gib=200.0,
            )
        )
        dd_statuses = [a.get_status() for a in self.dd_adapters.values()]
        cfg = CleanupConfig(aborted_grace_hours=48, dd_clean_min_cleanable_gib=1000.0)

        # Dry-run: verifies exact decisions without mutating NetWorker or DD
        decisions, maint, reclaim = evaluate_and_cleanup(
            self.nw, self.dd_adapters, dd_statuses, self.nw.list_stale_savesets(), cfg, self.now, apply=False
        )
        by_ssid = {d.ssid: d for d in decisions}
        self.assertEqual(by_ssid["ss-stale-exp-1"].decision, "PURGE")
        self.assertEqual(by_ssid["ss-stale-abt-old"].decision, "PURGE")
        self.assertEqual(by_ssid["ss-stale-abt-recent"].decision, "SKIP_GRACE_PERIOD")
        self.assertEqual(by_ssid["ss-still-valid"].decision, "SKIP_UNEXPIRED")
        self.assertAlmostEqual(reclaim["dd01"], 750.0, places=1)
        self.assertEqual(self.nw.purged_ssids, [])
        self.assertEqual(self.nw.nsrim_runs, 0)
        self.assertEqual(self.dd_adapters["dd01"].clean_started, 0)

        maint_types = {m.action_type for m in maint}
        self.assertIn("NSRIM_EXPIRE", maint_types)
        self.assertIn("DD_FILESYS_CLEAN", maint_types)

        # Apply: executes purges, nsrim -X, and DD filesys clean start
        evaluate_and_cleanup(
            self.nw, self.dd_adapters, dd_statuses, self.nw.list_stale_savesets(), cfg, self.now, apply=True
        )
        self.assertEqual(set(self.nw.purged_ssids), {"ss-stale-exp-1", "ss-stale-abt-old"})
        self.assertEqual(self.nw.nsrim_runs, 1)
        self.assertEqual(self.dd_adapters["dd01"].clean_started, 1)

    def test_cloud_tier_offloads_oldest_first_and_respects_age_and_cloud_ceiling(self) -> None:
        dd_statuses = [a.get_status() for a in self.dd_adapters.values()]
        # Tighten Cloud Tier ceiling to test SKIP_CLOUD_CEILING too (80,000 + 800 = 80,800 <= 81,000; +450 = 81,250 > 81,000)
        self.env.data_domains["dd01"].cloud_total_gib = 100_000.0
        self.env.data_domains["dd01"].cloud_used_gib = 80_000.0  # 80.0%
        cfg = CloudTierConfig(
            trigger_active_pct=82.0,
            target_active_after_offload_pct=78.0,
            min_object_age_days=14,
            cloud_max_after_move_pct=81.0,
            mode="dd_data_movement",
        )

        decisions, maint, relief, cloud_add = evaluate_and_offload_to_cloud_tier(
            nw=self.nw,
            dd_adapters_by_name=self.dd_adapters,
            dd_statuses=dd_statuses,
            candidates=self.nw.list_cloud_tier_candidates(),
            active_pending_reclaim_by_dd={"dd01": 0.0, "dd02": 0.0},
            cleanup_reclaim_by_dd={"dd01": 750.0, "dd02": 0.0},
            cfg=cfg,
            now=self.now,
            apply=True,
        )
        by_ssid = {d.ssid: d for d in decisions}
        # Oldest 45d (800 GiB) fits under 81% Cloud Tier ceiling -> MOVE_TO_CLOUD
        self.assertEqual(by_ssid["ss-ct-old-45d"].decision, "MOVE_TO_CLOUD")
        # Next oldest 22d (450 GiB) would push Cloud Tier to 81.25% > 81.0% -> SKIP_CLOUD_CEILING
        self.assertEqual(by_ssid["ss-ct-old-22d"].decision, "SKIP_CLOUD_CEILING")
        # Recent 5d (< 14d) -> SKIP_TOO_RECENT
        self.assertEqual(by_ssid["ss-ct-recent-5d"].decision, "SKIP_TOO_RECENT")
        self.assertAlmostEqual(relief["dd01"], 800.0, places=1)
        self.assertAlmostEqual(cloud_add["dd01"], 800.0, places=1)
        self.assertEqual(self.dd_adapters["dd01"].data_movement_started, 1)
        self.assertEqual(len(maint), 1)
        self.assertEqual(maint[0].action_type, "DD_DATA_MOVEMENT")

    def test_nw_stage_mode_stages_oldest_savesets_to_cloud_pool(self) -> None:
        dd_statuses = [a.get_status() for a in self.dd_adapters.values()]
        cfg = CloudTierConfig(
            mode="nw_stage",
            min_object_age_days=14,
            cloud_pool_map_by_dd={"dd01": "DD01_CloudTier_Pool"},
        )
        decisions, maint, relief, _ = evaluate_and_offload_to_cloud_tier(
            nw=self.nw,
            dd_adapters_by_name=self.dd_adapters,
            dd_statuses=dd_statuses,
            candidates=self.nw.list_cloud_tier_candidates(),
            active_pending_reclaim_by_dd={"dd01": 0.0, "dd02": 0.0},
            cleanup_reclaim_by_dd={"dd01": 750.0, "dd02": 0.0},
            cfg=cfg,
            now=self.now,
            apply=True,
        )
        moved = [d.ssid for d in decisions if d.decision == "MOVE_TO_CLOUD"]
        self.assertEqual(moved, ["ss-ct-old-45d", "ss-ct-old-22d"])
        self.assertEqual(
            self.nw.staged_to_cloud,
            [("ss-ct-old-45d", "DD01_CloudTier_Pool"), ("ss-ct-old-22d", "DD01_CloudTier_Pool")],
        )
        self.assertEqual(maint, [])
        self.assertAlmostEqual(relief["dd01"], 1250.0, places=1)

    def test_tier1_and_tier2_avoid_unnecessary_tier3_cross_dd_steering(self) -> None:
        """If cleanup + Cloud Tier offload bring DD01 below 85%, Tier 3 should NOT move any workflows."""
        env = MockEnvironment(now=self.now)
        # Add one more large old archive (3,000 GiB, 60d old) on DD01 -> Tier 1 (750) + Tier 2 (4,250) = 5,000 GiB
        # DD01 eff drops from 87.0% -> 82.0% (< 85% trigger) -> Tier 3 does ZERO moves!
        env.cloud_candidates.append(
            CloudTierCandidate(
                ssid="ss-ct-old-60d",
                cloneid="2000",
                client="archive-srv",
                saveset_name="/cold_archive",
                target_dd="dd01",
                pool_name="DD01_Backup_Pool",
                mtree_name="/data/col1/nw_dd01_erp",
                created_at=self.now - timedelta(days=60),
                logical_gib=9_000.0,
                estimated_post_comp_gib=3_000.0,
            )
        )
        cfg = SmartWorkerConfig(db_path=":memory:")
        store = StateStore(":memory:")
        try:
            nw, dds = build_adapters(cfg, mock=True, mock_env=env)
            orch = SmartWorkerOrchestrator(cfg, store, nw, dds)
            report = orch.run(apply=False, now=self.now)

            self.assertEqual(sum(1 for c in report.cleanup_decisions if c.decision == "PURGE"), 2)
            self.assertEqual(sum(1 for c in report.cloud_tier_decisions if c.decision == "MOVE_TO_CLOUD"), 3)
            # Tier 3 Cross-DD Steering should NOT trigger because DD01 effective usage is now 82.0% (< 85%)!
            self.assertEqual(report.steering_evaluations, [])
            proj_dd01 = next(p for p in report.dd_projections if p.name == "dd01")
            self.assertAlmostEqual(proj_dd01.projected_after_reclaim_pct, 82.0, places=1)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
