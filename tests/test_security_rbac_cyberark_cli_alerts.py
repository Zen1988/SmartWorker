"""Comprehensive tests for Encrypted Vault, Multi-User RBAC, CyberArk PAM, Break-Glass Recovery, Direct CLI Wrapper, and Genuine-Failure Email Alerts."""

from __future__ import annotations

import io
import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

import uvicorn

from smartworker.cli import main as cli_main
from smartworker.config import AlertConfig
from smartworker.models import RetryDecision, RunReport
from smartworker.notifications import build_alert_evaluation
from smartworker.security import AuthVaultStore
from smartworker.server.app import create_app


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class TestEncryptedVaultAndBreakGlass(unittest.TestCase):
    def test_vault_encrypts_secrets_at_rest_and_never_stores_plaintext(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            auth_db = Path(tmp) / "auth_vault.db"
            store = AuthVaultStore(auth_db)
            secret_plain = "SuperSecretNetWorkerPassword!2026#"
            try:
                meta = store.put_vault_secret(
                    secret_key="nw-prod-1:networker",
                    secret_value=secret_plain,
                    category="networker",
                    instance_id="nw-prod-1",
                    username="administrator",
                    cyberark_safe="BACKUP-PROD-SAFE",
                )
                self.assertEqual(meta["version"], 1)
                self.assertEqual(store.get_vault_secret_plaintext("nw-prod-1:networker"), secret_plain)
                # Metadata listing NEVER exposes plaintext or ciphertext
                listing = store.list_vault_secrets_metadata()
                self.assertEqual(len(listing), 1)
                self.assertNotIn("ciphertext", listing[0])
                self.assertNotIn("secret_value", listing[0])
            finally:
                store.close()

            # Inspect raw SQLite file bytes on disk: plaintext MUST NOT appear!
            raw_bytes = auth_db.read_bytes()
            self.assertNotIn(secret_plain.encode("utf-8"), raw_bytes)

    def test_lockout_and_local_breakglass_cli_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            auth_db = str(Path(tmp) / "auth_vault.db")
            store = AuthVaultStore(auth_db, max_failed_logins=3)
            try:
                store.ensure_bootstrap_admin(username="admin", initial_password="InitialAdmin#2026")
                # 3 bad logins -> account locks out!
                for _ in range(3):
                    ok, _msg, _tok, _p = store.authenticate("admin", "WrongPassword123")
                    self.assertFalse(ok)
                # Even right password is now blocked while locked
                ok_locked, msg_locked, _tok, _p = store.authenticate("admin", "InitialAdmin#2026")
                self.assertFalse(ok_locked)
                self.assertIn("locked", msg_locked.lower())
            finally:
                store.close()

            # Local sysadmin runs break-glass CLI on host/container
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(["reset-admin-password", "--auth-db", auth_db, "--username", "admin", "--json"])
            self.assertEqual(rc, 0)
            out = json.loads(buf.getvalue())
            self.assertEqual(out["status"], "recovered")
            new_pwd = out["generated_password"]
            self.assertGreaterEqual(len(new_pwd), 20)

            # Admin is immediately unlocked and can authenticate with generated password
            store2 = AuthVaultStore(auth_db)
            try:
                ok_after, _msg, tok, principal = store2.authenticate("admin", new_pwd)
                self.assertTrue(ok_after)
                self.assertIsNotNone(tok)
                self.assertEqual(principal.role, "admin")
                self.assertTrue(principal.must_change_password)
            finally:
                store2.close()


class TestEmailAlertFiltering(unittest.TestCase):
    def test_suppresses_false_positive_schedule_conflicts_and_deduplicates_daily(self) -> None:
        now = datetime(2026, 12, 16, 8, 0, tzinfo=timezone.utc)
        cfg = AlertConfig(
            enabled=True,
            to_addrs=["backup-admin@corp.local"],
            daily_once=True,
            only_send_on_genuine_failures=True,
            suppress_false_positives=True,
        )

        # Report with ONLY a false-positive schedule conflict -> should NOT spam admin!
        fp_only_report = RunReport(
            run_id="run-fp-only",
            started_at=now,
            completed_at=now,
            mode="dry_run",
            active_jobs_detected=0,
            aborted_reason=None,
            dd_statuses=[],
            drift_events=[],
            reclaimed_pending_count=0,
            retry_decisions=[
                RetryDecision(
                    job_id="job-9004",
                    tree_id="Prod_DB/wf_hourly/backup",
                    client="erp-db-01",
                    category="schedule_conflict",
                    matched_rule_id="SCHED_ALREADY_RUNNING",
                    matched_pattern="already running",
                    decision="FALSE_POSITIVE_SCHEDULE_CONFLICT",
                    reason="Overlapping schedule",
                )
            ],
            growth_anomalies=[],
            steering_evaluations=[],
            dd_projections=[],
        )
        ev_fp = build_alert_evaluation(fp_only_report, cfg, instance_id="nw-prod-1", already_sent_today=False)
        self.assertFalse(ev_fp.should_send)
        self.assertEqual(ev_fp.genuine_failures_count, 0)
        self.assertEqual(ev_fp.suppressed_false_positives_count, 1)

        # Report with a genuine credential failure -> SHOULD send!
        genuine_report = RunReport(
            run_id="run-genuine",
            started_at=now,
            completed_at=now,
            mode="dry_run",
            active_jobs_detected=0,
            aborted_reason=None,
            dd_statuses=[],
            drift_events=[],
            reclaimed_pending_count=0,
            retry_decisions=[
                RetryDecision(
                    job_id="job-9002",
                    tree_id="Prod_DB/wf_erp_oracle/backup",
                    client="erp-db-01",
                    category="credential_auth",
                    matched_rule_id="CRED_ORACLE_AUTH",
                    matched_pattern="ORA-01017",
                    decision="BLOCK_CREDENTIAL",
                    reason="ORA-01017 invalid password",
                ),
                fp_only_report.retry_decisions[0],
            ],
            growth_anomalies=[],
            steering_evaluations=[],
            dd_projections=[],
        )
        ev_gen = build_alert_evaluation(genuine_report, cfg, instance_id="nw-prod-1", already_sent_today=False)
        self.assertTrue(ev_gen.should_send)
        self.assertEqual(ev_gen.genuine_failures_count, 1)
        self.assertEqual(ev_gen.suppressed_false_positives_count, 1)
        self.assertIn("job-9002", ev_gen.text_body)
        self.assertNotIn("job-9004", ev_gen.text_body)

        # Daily-once deduplication: second check same day does NOT re-send
        ev_dup = build_alert_evaluation(genuine_report, cfg, instance_id="nw-prod-1", already_sent_today=True)
        self.assertFalse(ev_dup.should_send)
        self.assertIn("already sent today", ev_dup.reason.lower())


class TestRbacCyberArkCliAndAlertsApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmpdir.name) / "rbac_api.db")
        self.auth_db = str(Path(self._tmpdir.name) / "auth_vault.db")
        self.cyberark_token = "ca-secret-cpm-token-2026"
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"

        self.app = create_app(
            db_path=self.db_path,
            default_mock=True,
            auth_enabled=True,
            auth_db_path=self.auth_db,
            cyberark_cpm_token=self.cyberark_token,
        )
        # Set deterministic admin password for test login
        self.app.state.auth_store.set_user_password("admin", "AdminSecret!2026", unlock=True)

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

    def _req(self, method: str, path: str, body: dict | None = None, headers: dict | None = None) -> dict:
        hdrs = {"Content-Type": "application/json", **(headers or {})}
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(f"{self.base_url}{path}", data=data, headers=hdrs, method=method)
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def test_rbac_enforcement_cli_wrapper_cyberark_and_alerts_end_to_end(self) -> None:
        # 1. Unauthenticated request is blocked (401) when auth_enabled=True
        with self.assertRaises(urllib.error.HTTPError) as unauth:
            self._req("GET", "/api/v1/instances")
        self.assertEqual(unauth.exception.code, 401)

        # 2. Admin signs in and creates least-privilege viewer & operator users
        admin_login = self._req("POST", "/api/v1/auth/login", {"username": "admin", "password": "AdminSecret!2026"})
        admin_hdr = {"Authorization": f"Bearer {admin_login['token']}"}

        self._req(
            "POST",
            "/api/v1/admin/users",
            {"username": "auditor_bob", "password": "ViewerPass!2026", "role": "viewer"},
            headers=admin_hdr,
        )
        self._req(
            "POST",
            "/api/v1/admin/users",
            {"username": "ops_alice", "password": "OperatorPass!2026", "role": "operator", "cyberark_managed": True},
            headers=admin_hdr,
        )

        viewer_login = self._req("POST", "/api/v1/auth/login", {"username": "auditor_bob", "password": "ViewerPass!2026"})
        viewer_hdr = {"Authorization": f"Bearer {viewer_login['token']}"}

        ops_login = self._req("POST", "/api/v1/auth/login", {"username": "ops_alice", "password": "OperatorPass!2026"})
        ops_hdr = {"Authorization": f"Bearer {ops_login['token']}"}

        # 3. Viewer can run read-only CLI (mminfo) & schedule audit, but gets 403 on mutations/admin/nsradmin-update
        cli_ok = self._req("POST", "/api/v1/cli/execute", {"command_id": "mminfo", "args": "-avot"}, headers=viewer_hdr)
        self.assertTrue(cli_ok["ok"])
        self.assertIn("ss-app01", cli_ok["output"])

        for method, path, body in (
            ("POST", "/api/v1/schedules/orchestrate", {"action": "all", "apply": True}),
            ("POST", "/api/v1/onboarding/provision", {"client": "c1", "desired_recovery_days": 7}),
            ("POST", "/api/v1/cli/execute", {"command_id": "nsrworkflow-restart", "args": "-p P -w W -R most_recent"}),
            ("POST", "/api/v1/cli/execute", {"command_id": "nsradmin-print", "args": "update read only: No"}),
            ("GET", "/api/v1/admin/users", None),
        ):
            with self.assertRaises(urllib.error.HTTPError) as forbidden:
                self._req(method, path, body, headers=viewer_hdr)
            self.assertEqual(forbidden.exception.code, 403, f"Viewer should be blocked on {method} {path}")

        # 4. Shell injection is strictly blocked (400) even for admin
        with self.assertRaises(urllib.error.HTTPError) as inj:
            self._req("POST", "/api/v1/cli/execute", {"command_id": "mminfo", "args": "-avot; rm -rf /"}, headers=admin_hdr)
        self.assertEqual(inj.exception.code, 400)

        # 5. Operator can orchestrate schedules, onboard clients, and run nsrworkflow-restart — but NOT nsrmm-delete or user admin!
        op_cli = self._req(
            "POST",
            "/api/v1/cli/execute",
            {"command_id": "nsrworkflow-restart", "args": "-p Prod_Web -w wf_web_tier -R most_recent"},
            headers=ops_hdr,
        )
        self.assertTrue(op_cli["ok"])

        with self.assertRaises(urllib.error.HTTPError) as op_del:
            self._req("POST", "/api/v1/cli/execute", {"command_id": "nsrmm-delete", "args": "-y -d -S 1/1"}, headers=ops_hdr)
        self.assertEqual(op_del.exception.code, 403)

        # 6. CyberArk PAM: PSM single-use launch token + CPM Verify / Rotate User / Rotate Vaulted NetWorker Cred / Reconcile
        ca_hdr = {"X-CyberArk-Token": self.cyberark_token}
        launch = self._req(
            "POST",
            "/api/v1/cyberark/launch-token",
            {"username": "ops_alice", "target_instance": "nw-prod-1", "ttl_seconds": 60},
            headers=ca_hdr,
        )
        redeemed = self._req("GET", f"/api/v1/cyberark/launch?token={launch['launch_token']}")
        self.assertTrue(redeemed["authenticated"])
        self.assertEqual(redeemed["user"]["username"], "ops_alice")
        # Replay of single-use CyberArk token MUST fail (401)!
        with self.assertRaises(urllib.error.HTTPError) as replay:
            self._req("GET", f"/api/v1/cyberark/launch?token={launch['launch_token']}")
        self.assertEqual(replay.exception.code, 401)

        # CyberArk CPM verify + rotate ops_alice password
        ver = self._req("POST", "/api/v1/cyberark/verify", {"username": "ops_alice", "password": "OperatorPass!2026"}, headers=ca_hdr)
        self.assertTrue(ver["verified"])
        rot = self._req(
            "POST",
            "/api/v1/cyberark/rotate-password",
            {
                "target_type": "smartworker_user",
                "username": "ops_alice",
                "current_password": "OperatorPass!2026",
                "new_password": "CyberArkRotated!2026",
            },
            headers=ca_hdr,
        )
        self.assertEqual(rot["status"], "rotated")
        # New CyberArk-rotated password works immediately!
        new_login = self._req("POST", "/api/v1/auth/login", {"username": "ops_alice", "password": "CyberArkRotated!2026"})
        self.assertTrue(new_login["authenticated"])

        # CyberArk CPM rotates vaulted NetWorker service credential live (encrypted in SQLite!)
        rot_nw = self._req(
            "POST",
            "/api/v1/cyberark/rotate-password",
            {
                "target_type": "networker_credential",
                "instance_id": "nw-prod-1",
                "username": "administrator",
                "new_password": "NW-CyberArk-Secret!999",
                "cyberark_safe": "NW-PROD-SAFE",
                "cyberark_object": "nw-prod-1-admin",
            },
            headers=ca_hdr,
        )
        self.assertEqual(rot_nw["status"], "rotated")
        self.assertEqual(rot_nw["secret"]["version"], 1)

        # 7. Email Alerting API: configure watchers & preview genuine-only daily alert email
        self._req(
            "PUT",
            "/api/v1/alerts/config",
            {
                "enabled": True,
                "smtp_host": "smtp.corp.local",
                "smtp_port": 587,
                "to_addrs": ["backup-admin@corp.local", "schedule-watcher@corp.local"],
                "suppress_false_positives": True,
                "daily_once": True,
            },
            headers=admin_hdr,
        )
        preview = self._req("POST", "/api/v1/alerts/send", {"dry_run": True, "mock": True}, headers=admin_hdr)
        ev = preview["evaluation"]
        self.assertTrue(ev["should_send"])
        self.assertEqual(ev["genuine_failures_count"], 1)  # job-9002 ORA-01017
        self.assertEqual(ev["suppressed_false_positives_count"], 1)  # job-9004 suppressed!
        self.assertIn("job-9002", ev["text_body"])

        # 8. Security audit log recorded all sensitive actions
        audit = self._req("GET", "/api/v1/admin/audit-log?limit=50", headers=admin_hdr)
        actions = {e["action"] for e in audit["entries"]}
        self.assertIn("USER_CREATE", actions)
        self.assertIn("CLI_EXEC:mminfo", actions)
        self.assertIn("RBAC_DENIED", actions)
        self.assertIn("CYBERARK_CPM_ROTATE_USER", actions)
        self.assertIn("VAULT_SECRET_ROTATE", actions)


if __name__ == "__main__":
    unittest.main()
