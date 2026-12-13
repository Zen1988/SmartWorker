"""Unit tests for failure classification and smart auto-retry engine."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from smartworker.adapters.mock import MockEnvironment, MockNetWorkerAdapter
from smartworker.config import DEFAULT_RETRY_RULES, RetryConfig
from smartworker.db import StateStore
from smartworker.engines.retry_engine import classify_failure, evaluate_and_retry_jobs
from smartworker.models import FailedJob


class TestRetryEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)
        self.env = MockEnvironment(now=self.now)
        self.nw = MockNetWorkerAdapter(self.env)
        self.store = StateStore(":memory:")

    def tearDown(self) -> None:
        self.store.close()

    def test_credential_precedence_over_timeout(self) -> None:
        # Even if a log also mentions a timeout, credential_auth MUST win and block retry.
        job = FailedJob(
            job_id="j-cred-1",
            policy_name="Prod_DB",
            workflow_name="wf_oracle",
            action_name="backup",
            client="db01",
            failed_at=self.now - timedelta(hours=1),
            exit_code=1,
            error_message="Connection timed out after ORA-01017: invalid username/password",
        )
        cat, rule = classify_failure(job, DEFAULT_RETRY_RULES)
        self.assertEqual(cat, "credential_auth")
        self.assertIsNotNone(rule)
        self.assertEqual(rule.rule_id, "CRED_ORACLE_AUTH")

    def test_retry_decisions_and_daily_cap(self) -> None:
        cfg = RetryConfig(max_retries_per_job_per_day=1)
        jobs = [
            FailedJob(
                job_id="j-trans",
                policy_name="Prod_Web",
                workflow_name="wf_web",
                action_name="backup",
                client="web01",
                failed_at=self.now - timedelta(hours=2),
                exit_code=1,
                error_message="RPC error: connection reset by peer",
            ),
            FailedJob(
                job_id="j-cred",
                policy_name="Prod_DB",
                workflow_name="wf_db",
                action_name="backup",
                client="db01",
                failed_at=self.now - timedelta(hours=2),
                exit_code=1,
                error_message="Logon failure: unknown user name or bad password",
            ),
            FailedJob(
                job_id="j-cap",
                policy_name="Prod_FS",
                workflow_name="wf_fs",
                action_name="backup",
                client="fs01",
                failed_at=self.now - timedelta(hours=2),
                exit_code=1,
                error_message="No space left on device on dd01",
            ),
            FailedJob(
                job_id="j-unk",
                policy_name="Prod_Misc",
                workflow_name="wf_misc",
                action_name="backup",
                client="misc01",
                failed_at=self.now - timedelta(hours=2),
                exit_code=1,
                error_message="Weird custom script exit 42",
            ),
        ]

        # Dry-run: nothing executed
        dry = evaluate_and_retry_jobs(self.nw, self.store, jobs, cfg, DEFAULT_RETRY_RULES, self.now, apply=False)
        by_id = {d.job_id: d for d in dry}
        self.assertEqual(by_id["j-trans"].decision, "RETRY")
        self.assertFalse(by_id["j-trans"].executed)
        self.assertEqual(by_id["j-cred"].decision, "BLOCK_CREDENTIAL")
        self.assertEqual(by_id["j-cap"].decision, "BLOCK_CAPACITY")
        self.assertEqual(by_id["j-unk"].decision, "ALERT_UNKNOWN")
        self.assertEqual(self.nw.restarted_jobs, [])

        # Apply run: only j-trans executed
        applied = evaluate_and_retry_jobs(self.nw, self.store, jobs, cfg, DEFAULT_RETRY_RULES, self.now, apply=True)
        self.store.record_retry_decisions("run-1", "apply", self.now, applied)
        self.assertEqual(self.nw.restarted_jobs, ["j-trans"])

        # Second run same day: j-trans hits daily retry cap
        second = evaluate_and_retry_jobs(self.nw, self.store, [jobs[0]], cfg, DEFAULT_RETRY_RULES, self.now + timedelta(hours=1), apply=True)
        self.assertEqual(second[0].decision, "SKIP_MAX_RETRIES")
        self.assertFalse(second[0].executed)

    def test_outside_allowed_window_skips_retry(self) -> None:
        cfg = RetryConfig(allowed_hours_start=2, allowed_hours_end=6)
        job = FailedJob(
            job_id="j-win",
            policy_name="Prod",
            workflow_name="wf",
            action_name="backup",
            client="c1",
            failed_at=self.now - timedelta(hours=1),
            exit_code=1,
            error_message="RPC error timed out",
        )
        # self.now is 14:00 UTC -> outside 02:00-06:00
        res = evaluate_and_retry_jobs(self.nw, self.store, [job], cfg, DEFAULT_RETRY_RULES, self.now, apply=True)
        self.assertEqual(res[0].decision, "SKIP_OUTSIDE_WINDOW")
        self.assertEqual(self.nw.restarted_jobs, [])


if __name__ == "__main__":
    unittest.main()
