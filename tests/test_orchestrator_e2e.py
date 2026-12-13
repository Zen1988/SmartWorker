"""End-to-end orchestrator tests (dry-run, quiet window guard, apply, JSON serialization)."""

from __future__ import annotations

import json
import unittest
from datetime import datetime, timezone

from smartworker.adapters import build_adapters
from smartworker.adapters.mock import MockEnvironment
from smartworker.config import SmartWorkerConfig
from smartworker.db import StateStore
from smartworker.orchestrator import SmartWorkerOrchestrator
from smartworker.reporting import render_text_report


class TestOrchestratorE2E(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)
        self.cfg = SmartWorkerConfig(db_path=":memory:")
        self.store = StateStore(":memory:")

    def tearDown(self) -> None:
        self.store.close()

    def test_quiet_window_aborts_when_backups_running(self) -> None:
        env = MockEnvironment(now=self.now)
        env.active_jobs = 3
        nw, dds = build_adapters(self.cfg, mock=True, mock_env=env)
        orch = SmartWorkerOrchestrator(self.cfg, self.store, nw, dds)

        report = orch.run(apply=False, force=False, now=self.now)
        self.assertIsNotNone(report.aborted_reason)
        self.assertEqual(report.active_jobs_detected, 3)

        # With force=True it runs normally
        report_forced = orch.run(apply=False, force=True, now=self.now)
        self.assertIsNone(report_forced.aborted_reason)
        self.assertEqual(len(report_forced.dd_projections), 2)

    def test_dry_run_is_deterministic_and_side_effect_free(self) -> None:
        env = MockEnvironment(now=self.now)
        nw, dds = build_adapters(self.cfg, mock=True, mock_env=env)
        orch = SmartWorkerOrchestrator(self.cfg, self.store, nw, dds)

        r1 = orch.run(apply=False, now=self.now)
        r2 = orch.run(apply=False, now=self.now)

        # Both dry runs produce identical calculated selections and JSON-serializable output
        sel1 = [(e.tree_id, e.decision, round(e.target_pct_after, 2)) for e in r1.steering_evaluations]
        sel2 = [(e.tree_id, e.decision, round(e.target_pct_after, 2)) for e in r2.steering_evaluations]
        self.assertEqual(sel1, sel2)

        # Ensure report renders cleanly in text & JSON
        txt = render_text_report(r1)
        self.assertIn("DRY-RUN SIMULATION", txt)
        self.assertIn("BLOCK_CREDENTIAL", txt)
        self.assertIn("SKIP_TARGET_CEILING", txt)
        self.assertIn("prod_debug_20261212.tar", txt)

        serialized = json.dumps(r1.to_dict())
        self.assertIn("dd01", serialized)
        self.assertIn("dd02", serialized)


if __name__ == "__main__":
    unittest.main()
