"""Tests for dual-backend SQLite + HA PostgreSQL support:
  - DSN detection, normalization, password redaction, schema sanitization
  - SQLite DDL -> PostgreSQL DDL translation & `?` -> `%s` placeholder translation
  - Vault master key sentinel consistency across HA replicas (fails fast on mismatched key!)
  - Shared `managed_instances` registry persistence & restoration across stateless replicas
  - Live PostgreSQL end-to-end integration test (automatically executed whenever psycopg + PostgreSQL
    test instance or SMARTWORKER_TEST_PG_URL is available, verifying two simultaneous SmartWorker
    replicas sharing RBAC users, active sessions, encrypted vault secrets, run history, advisory locks,
    and SQLite -> PostgreSQL migration!).
"""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from smartworker.cli import migrate_sqlite_to_postgres
from smartworker.db import SCHEMA_SQL, StateStore
from smartworker.db_backend import (
    advisory_lock_key,
    check_postgres_health,
    is_postgres_dsn,
    normalize_postgres_dsn,
    redact_dsn,
    sanitize_pg_schema,
    translate_qmark_to_pyformat,
    translate_sqlite_ddl_to_postgres,
)
from smartworker.instances import InstanceManager
from smartworker.security import AUTH_SCHEMA_SQL, AuthVaultStore, VaultCrypto


class PostgresBackendUnitTests(unittest.TestCase):
    def test_dsn_detection_normalization_and_password_redaction(self) -> None:
        self.assertTrue(is_postgres_dsn("postgresql://sw:secret123@pg1:5432,pg2:5432/smartworker?target_session_attrs=read-write"))
        self.assertTrue(is_postgres_dsn("postgres://sw:secret@localhost/db"))
        self.assertTrue(is_postgres_dsn("postgresql+psycopg://sw:secret@localhost/db"))
        self.assertFalse(is_postgres_dsn("/data/smartworker.db"))
        self.assertFalse(is_postgres_dsn(":memory:"))

        norm = normalize_postgres_dsn("postgres://sw:secret@pg1:5432/smartworker")
        self.assertEqual(norm, "postgresql://sw:secret@pg1:5432/smartworker")

        redacted = redact_dsn("postgresql://sw:SuperSecret!@pg1:5432,pg2:5432/smartworker?sslmode=require")
        self.assertNotIn("SuperSecret!", redacted)
        self.assertEqual(redacted, "postgresql://sw:***@pg1:5432,pg2:5432/smartworker?sslmode=require")
        self.assertEqual(redact_dsn("/data/smartworker.db"), "/data/smartworker.db")

    def test_schema_sanitization_and_advisory_lock_key_determinism(self) -> None:
        self.assertEqual(sanitize_pg_schema("nw-prod-1"), "sw_nw_prod_1")
        self.assertEqual(sanitize_pg_schema("NW.DC2/Prod"), "sw_nw_dc2_prod")
        self.assertEqual(sanitize_pg_schema("sw_auth"), "sw_auth")

        k1 = advisory_lock_key("sw_poll:nw-prod-1")
        k2 = advisory_lock_key("sw_poll:nw-prod-1")
        k3 = advisory_lock_key("sw_poll:nw-prod-2")
        self.assertEqual(k1, k2)
        self.assertNotEqual(k1, k3)
        self.assertTrue(-(2**63) <= k1 < 2**63)

    def test_ddl_and_qmark_translation(self) -> None:
        pg_stmts = translate_sqlite_ddl_to_postgres(SCHEMA_SQL)
        self.assertGreater(len(pg_stmts), 15)
        joined = "\n".join(pg_stmts)
        self.assertNotIn("PRAGMA", joined.upper())
        self.assertNotIn("AUTOINCREMENT", joined.upper())
        self.assertIn("BIGSERIAL PRIMARY KEY", joined)

        auth_stmts = translate_sqlite_ddl_to_postgres(AUTH_SCHEMA_SQL)
        auth_joined = "\n".join(auth_stmts)
        self.assertIn("CREATE TABLE IF NOT EXISTS auth_users", auth_joined)
        self.assertIn("CREATE TABLE IF NOT EXISTS managed_instances", auth_joined)
        self.assertIn("BIGSERIAL PRIMARY KEY", auth_joined)

        # `?` outside quotes becomes `%s`, `?` inside quotes stays `?`, literal `%` becomes `%%`
        sql = "SELECT * FROM runs WHERE mode = ? AND note LIKE '%?%' AND id = ?"
        translated = translate_qmark_to_pyformat(sql)
        self.assertEqual(translated, "SELECT * FROM runs WHERE mode = %s AND note LIKE '%%?%%' AND id = %s")

    def test_vault_key_mismatch_fails_fast_across_replicas(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_file = Path(td) / "shared_auth.db"
            c1 = VaultCrypto(b"A" * 32)
            c2 = VaultCrypto(b"B" * 32)

            s1 = AuthVaultStore(db_file, crypto=c1)
            s1.put_vault_secret("nw-prod-1:networker", "SecretPass1!", category="networker")
            s1.close()

            # Replica 2 with SAME key succeeds and decrypts secret
            s2_ok = AuthVaultStore(db_file, crypto=c1)
            self.assertEqual(s2_ok.get_vault_secret_plaintext("nw-prod-1:networker"), "SecretPass1!")
            s2_ok.close()

            # Replica 3 with WRONG key fails fast on startup with actionable error!
            with self.assertRaises(ValueError) as ctx:
                AuthVaultStore(db_file, crypto=c2)
            self.assertIn("SMARTWORKER_VAULT_KEY mismatch", str(ctx.exception))

    def test_managed_instances_shared_persistence_across_restart(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            auth_db = Path(td) / "auth_vault.db"
            auth = AuthVaultStore(auth_db)
            try:
                mgr1 = InstanceManager(data_dir=td, self_check_interval_sec=0.0, auth_store=auth)
                mgr1.create_instance(
                    instance_id="nw-sg-1",
                    display_name="Singapore Prod NetWorker",
                    mock=True,
                    networker_host="nw-sg-01.corp.local",
                )
                self.assertEqual(len(auth.list_managed_instances()), 1)

                # Simulate fresh patched container spinning up against same shared auth DB
                mgr2 = InstanceManager(data_dir=td, self_check_interval_sec=0.0, auth_store=auth)
                restored = mgr2.restore_persisted_instances()
                self.assertEqual(restored, 1)
                ctx = mgr2.get("nw-sg-1")
                self.assertEqual(ctx.display_name, "Singapore Prod NetWorker")
                self.assertEqual(ctx.base_config.networker.host, "nw-sg-01.corp.local")
            finally:
                auth.close()


class LivePostgresIntegrationTests(unittest.TestCase):
    """Runs against a real PostgreSQL database when SMARTWORKER_TEST_PG_URL is set."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.pg_url = os.environ.get("SMARTWORKER_TEST_PG_URL", "").strip()
        if not cls.pg_url:
            raise unittest.SkipTest("Set SMARTWORKER_TEST_PG_URL=postgresql://... to run live PostgreSQL HA tests")

    def test_two_stateless_replicas_and_sqlite_migration_on_real_postgres(self) -> None:
        ok, msg, in_rec = check_postgres_health(self.pg_url)
        self.assertTrue(ok, msg)
        self.assertFalse(in_rec)

        shared_key = VaultCrypto(b"K" * 32)

        # 1. Seed a local SQLite install first, then migrate it to PostgreSQL!
        with tempfile.TemporaryDirectory() as td:
            sq_auth_path = Path(td) / "auth_vault.db"
            sq_state_path = Path(td) / "nw_state.db"

            sq_auth = AuthVaultStore(sq_auth_path, crypto=shared_key)
            sq_auth.ensure_bootstrap_admin("admin", "AdminPass_12345!")
            sq_auth.create_user("ops_sg", "OpsPass_12345!", role="operator", display_name="SG Operator")
            sq_auth.put_vault_secret("nw-pg-1:networker", "NwVaultedSecret99!", category="networker")
            sq_auth.close()

            sq_state = StateStore(sq_state_path)
            from datetime import datetime, timezone
            sq_state.start_run("run-migrated-001", datetime.now(timezone.utc), "dry_run", active_jobs=0)
            sq_state.finish_run("run-migrated-001", datetime.now(timezone.utc), summary={"migrated": True})
            sq_state.close()

            # Migrate SQLite -> PostgreSQL
            mig = migrate_sqlite_to_postgres(
                pg_url=self.pg_url,
                auth_db_path=sq_auth_path,
                state_db_path=sq_state_path,
                instance_id="nw-pg-1",
                crypto=shared_key,
            )
            self.assertGreaterEqual(mig["auth_tables_copied"]["auth_users"], 2)
            self.assertEqual(mig["auth_tables_copied"]["vault_secrets"], 1)
            self.assertEqual(mig["state_tables_copied"]["runs"], 1)

        # 2. Spin up Replica 1 & Replica 2 against the SAME PostgreSQL database
        auth_r1 = AuthVaultStore(self.pg_url, crypto=shared_key)
        auth_r2 = AuthVaultStore(self.pg_url, crypto=shared_key)
        try:
            # Replica 1 authenticates migrated operator -> creates session in PostgreSQL
            ok_login, _m, tok, princ = auth_r1.authenticate("ops_sg", "OpsPass_12345!")
            self.assertTrue(ok_login)
            self.assertIsNotNone(tok)

            # Replica 2 IMMEDIATELY validates Replica 1's session token (zero re-login during patching!)
            princ_r2 = auth_r2.resolve_session(tok)
            self.assertIsNotNone(princ_r2)
            self.assertEqual(princ_r2.username, "ops_sg")
            self.assertEqual(princ_r2.role, "operator")

            # Replica 2 decrypts migrated vaulted secret
            self.assertEqual(auth_r2.get_vault_secret_plaintext("nw-pg-1:networker"), "NwVaultedSecret99!")

            # Distributed PostgreSQL advisory lock prevents duplicate concurrent polling across replicas!
            self.assertTrue(auth_r1.conn.try_advisory_lock("sw_poll:nw-pg-1"))
            self.assertFalse(auth_r2.conn.try_advisory_lock("sw_poll:nw-pg-1"))
            self.assertTrue(auth_r1.conn.release_advisory_lock("sw_poll:nw-pg-1"))
            self.assertTrue(auth_r2.conn.try_advisory_lock("sw_poll:nw-pg-1"))
            self.assertTrue(auth_r2.conn.release_advisory_lock("sw_poll:nw-pg-1"))

            # Verify migrated state + execute a full dry-run on PostgreSQL schema `sw_nw_pg_1`
            mgr1 = InstanceManager(data_dir="/tmp", self_check_interval_sec=0.0, db_url=self.pg_url, auth_store=auth_r1)
            ctx1 = mgr1.create_instance("nw-pg-1", "PG Prod NetWorker", mock=True, networker_host="nw-pg.corp.local")
            run_res = ctx1.execute_run(apply=False, force=True)
            self.assertIn("run_id", run_res)

            # Replica 2 starts fresh (simulating rolling patch) and automatically restores `nw-pg-1` + all runs!
            mgr2 = InstanceManager(data_dir="/tmp", self_check_interval_sec=0.0, db_url=self.pg_url, auth_store=auth_r2)
            self.assertGreaterEqual(mgr2.restore_persisted_instances(), 1)
            snap_r2 = mgr2.get("nw-pg-1").get_state_snapshot(limit=10)
            self.assertEqual(snap_r2["db_backend"], "postgresql")
            run_ids = {r["run_id"] for r in snap_r2["recent_runs"]}
            self.assertIn("run-migrated-001", run_ids)
            self.assertIn(run_res["run_id"], run_ids)
        finally:
            auth_r1.close()
            auth_r2.close()


if __name__ == "__main__":
    unittest.main()
