"""Unit tests for full backup growth anomaly detection and VM/CFI drill-down."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from smartworker.adapters.mock import MockEnvironment, MockNetWorkerAdapter
from smartworker.config import GrowthConfig
from smartworker.db import StateStore
from smartworker.engines.growth_engine import detect_growth_anomalies
from smartworker.models import SavesetRecord


class TestGrowthEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)
        self.env = MockEnvironment(now=self.now)
        self.nw = MockNetWorkerAdapter(self.env)
        self.store = StateStore(":memory:")

    def tearDown(self) -> None:
        self.store.close()

    def test_linear_growth_ignored_and_jumps_pinpointed(self) -> None:
        cfg = GrowthConfig(min_history_points=3, jump_pct_threshold=20.0, jump_abs_gib_threshold=50.0)
        anomalies = detect_growth_anomalies(self.nw, self.store, self.env.savesets, cfg, apply=False)
        by_key = {a.object_key: a for a in anomalies}

        # Steady linear web-01:/var/www (300->305->310->315->320) must NOT be flagged
        self.assertNotIn("web-01.corp.local:/var/www", by_key)

        # Filesystem jump on app01:/data MUST be flagged with exact file contributors
        self.assertIn("app01.corp.local:/data", by_key)
        fs_anom = by_key["app01.corp.local:/data"]
        self.assertEqual(fs_anom.anomaly_type, "SIZE_JUMP")
        self.assertGreater(fs_anom.delta_gib, 200.0)
        self.assertTrue(len(fs_anom.top_contributors) >= 2)
        self.assertEqual(fs_anom.top_contributors[0].path, "/data/dumps/prod_debug_20261212.tar")
        self.assertAlmostEqual(fs_anom.top_contributors[0].delta_gib, 228.0, places=1)
        self.assertEqual(fs_anom.top_contributors[0].status, "new")

        # VMware jump on prod-analytics-02 MUST be flagged with VMDK + CBT reset drill-down
        self.assertIn("vm:prod-analytics-02", by_key)
        vm_anom = by_key["vm:prod-analytics-02"]
        self.assertEqual(vm_anom.anomaly_type, "SIZE_JUMP")
        statuses = {c.status for c in vm_anom.top_contributors}
        self.assertIn("vmdk_grown", statuses)
        self.assertIn("cbt_reset", statuses)

    def test_dedup_collapse_detected_even_when_logical_flat(self) -> None:
        cfg = GrowthConfig(min_history_points=3, dedup_drop_pct_threshold=35.0)
        savesets = []
        for idx, days_ago in enumerate([21, 14, 7, 0]):
            # Logical stays flat at 500 GiB, but post-comp jumps from 100 GiB (5x) to 450 GiB (1.11x)!
            post_comp = 100.0 if idx < 3 else 450.0
            savesets.append(
                SavesetRecord(
                    ssid=f"ss-enc-{idx}",
                    client="filesrv01",
                    saveset_name="/shares",
                    level="full",
                    completed_at=self.now - timedelta(days=days_ago),
                    logical_gib=500.0,
                    post_comp_gib=post_comp,
                    workflow_name="wf_shares",
                    target_dd="dd01",
                )
            )
        anomalies = detect_growth_anomalies(self.nw, self.store, savesets, cfg, apply=False)
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].anomaly_type, "DEDUP_DROP")

    def test_new_vm_flagged_after_baseline_exists(self) -> None:
        cfg = GrowthConfig(min_history_points=3, jump_abs_gib_threshold=50.0)
        # Seed baseline history
        self.store.upsert_savesets(self.env.savesets[:3])
        new_vm = SavesetRecord(
            ssid="ss-new-vm-1",
            client="vcenter01.corp.local",
            saveset_name="vm:new-big-vm:vcenter01.corp.local",
            level="full",
            completed_at=self.now,
            logical_gib=450.0,
            workflow_name="wf_vm_branch",
            target_dd="dd01",
            saveset_type="vmware",
            vm_name="new-big-vm",
        )
        anomalies = detect_growth_anomalies(self.nw, self.store, [new_vm], cfg, apply=False)
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].anomaly_type, "NEW_OBJECT")
        self.assertEqual(anomalies[0].object_key, "vm:new-big-vm")


if __name__ == "__main__":
    unittest.main()
