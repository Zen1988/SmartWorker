"""Command-line interface for SmartWorker."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

from smartworker.adapters import build_adapters
from smartworker.config import load_config
from smartworker.db import StateStore
from smartworker.orchestrator import SmartWorkerOrchestrator
from smartworker.reporting import render_text_report


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smartworker",
        description="SmartWorker: Stateful NetWorker healthcheck, smart retry, growth anomaly detector, and Data Domain steering.",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")
    sub = parser.add_subparsers(dest="command", required=True)

    # `run` command
    p_run = sub.add_parser("run", help="Run daily scan, calculations, and optional remediation/steering")
    p_run.add_argument("-c", "--config", help="Path to smartworker.toml config file")
    p_run.add_argument("--db", help="Override SQLite DB path")
    p_run.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Simulate and show exact calculations without mutating NetWorker/DD (default)",
    )
    p_run.add_argument(
        "--apply",
        action="store_true",
        help="Execute approved retries and Data Domain steering moves",
    )
    p_run.add_argument(
        "--force",
        action="store_true",
        help="Run even if active backup jobs are detected",
    )
    p_run.add_argument(
        "--mock",
        action="store_true",
        help="Run against the built-in deterministic mock NetWorker + 2x Data Domain scenario",
    )
    p_run.add_argument(
        "--mock-scenario",
        choices=["default", "readonly_storm"],
        default="default",
        help="Mock scenario to simulate: 'default' or 'readonly_storm' (DD full/read-only + zombie jobs)",
    )
    p_run.add_argument(
        "--json",
        dest="json_out",
        action="store_true",
        help="Output structured JSON report instead of text",
    )

    # `status` command
    p_status = sub.add_parser("status", help="Inspect SmartWorker SQLite state (recent runs, workflows, pending reclaims)")
    p_status.add_argument("--db", default="smartworker.db", help="Path to SQLite DB")
    p_status.add_argument("--limit", type=int, default=10, help="Recent runs limit")

    # `init-config` command
    p_init = sub.add_parser("init-config", help="Copy example TOML config to target path")
    p_init.add_argument("-o", "--output", default="smartworker.toml", help="Output TOML path")

    # `serve` command (Web UI + REST API for local or container runs)
    p_serve = sub.add_parser("serve", help="Start SmartWorker multi-tenant Web UI & REST API server")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    p_serve.add_argument("--port", type=int, default=8080, help="Bind port (default: 8080)")
    p_serve.add_argument("-c", "--config", help="Path to single-instance smartworker.toml config file")
    p_serve.add_argument("--instances-dir", help="Directory containing one .toml config per NetWorker instance")
    p_serve.add_argument("--data-dir", help="Base directory for isolated per-instance SQLite databases")
    p_serve.add_argument("--db", help="Override SQLite DB path or PostgreSQL URL (single-instance mode)")
    p_serve.add_argument("--db-url", help="HA PostgreSQL connection URL (e.g. postgresql://user:pass@pg1:5432,pg2:5432/smartworker?target_session_attrs=read-write)")
    p_serve.add_argument(
        "--mock",
        action="store_true",
        default=None,
        help="Default API/UI runs to mock simulator mode",
    )
    p_serve.add_argument(
        "--multi-mock",
        action="store_true",
        default=None,
        help="Boot 2 isolated mock NetWorker instances (nw-prod-1 & nw-prod-2) with separate SQLite DBs or PG schemas",
    )
    p_serve.add_argument(
        "--live",
        action="store_true",
        help="Default API/UI runs to configured live NetWorker/DD server",
    )

    # `self-check` command (SQLite integrity verification + auto-recovery & live data resync)
    p_sc = sub.add_parser("self-check", help="Run DB healthcheck (SQLite integrity + auto-recovery or PostgreSQL primary check)")
    p_sc.add_argument("-c", "--config", help="Path to smartworker.toml config file")
    p_sc.add_argument("--db", help="Override SQLite DB path or PostgreSQL URL")
    p_sc.add_argument("--mock", action="store_true", help="Use mock simulator for bootstrap resync if recovery triggers")
    p_sc.add_argument("--json", dest="json_out", action="store_true", help="Print JSON output")

    # `onboard` command (Smart client onboarding from desired recovery days)
    p_onb = sub.add_parser("onboard", help="Plan or 1-click provision a new client by specifying recovery days")
    p_onb.add_argument("--client", required=True, help="Client hostname or VM name to onboard")
    p_onb.add_argument("--days", type=int, default=7, help="Desired recovery days (SmartWorker computes >=2 fulls retention)")
    p_onb.add_argument("--saveset", default="All", help="Saveset path or scope (default: All)")
    p_onb.add_argument("--workload", choices=["filesystem", "vmware", "database", "db_logs"], default="filesystem")
    p_onb.add_argument("--hourly", action="store_true", help="Include paired conflict-free hourly schedule with auto blackout")
    p_onb.add_argument("--hourly-interval", type=float, default=1.0, help="Hourly interval in hours (default: 1.0)")
    p_onb.add_argument("--full-gib", type=float, default=500.0, help="Estimated full backup size in GiB for DD placement")
    p_onb.add_argument("--apply", action="store_true", help="Provision directly into NetWorker (default is dry-run plan)")
    p_onb.add_argument("-c", "--config", help="Path to smartworker.toml config file")
    p_onb.add_argument("--db", help="Override SQLite DB path or PostgreSQL URL")
    p_onb.add_argument("--mock", action="store_true", help="Run against built-in mock NetWorker + Data Domains")
    p_onb.add_argument("--json", dest="json_out", action="store_true", help="Print structured JSON output")

    import os as _os
    default_auth_db = (
        _os.environ.get("SMARTWORKER_AUTH_DB_URL")
        or _os.environ.get("SMARTWORKER_DB_URL")
        or _os.environ.get("SMARTWORKER_AUTH_DB")
        or "/tmp/smartworker_data/auth_vault.db"
    )

    # `reset-admin-password` command (Local break-glass recovery if locked out / forgot admin login)
    p_reset = sub.add_parser(
        "reset-admin-password",
        help="Local break-glass recovery: unlock admin account, revoke sessions, and generate a new strong password",
    )
    p_reset.add_argument("--auth-db", default=default_auth_db, help="Path to auth_vault.db or PostgreSQL URL")
    p_reset.add_argument("--username", default="admin", help="Admin username to recover (default: admin)")
    p_reset.add_argument("--length", type=int, default=20, help="Generated password length (default: 20)")
    p_reset.add_argument("--json", dest="json_out", action="store_true", help="Print JSON output")

    # `create-user` command (Local CLI user provisioning with least-privilege RBAC role)
    p_cu = sub.add_parser("create-user", help="Create a SmartWorker RBAC user locally")
    p_cu.add_argument("--auth-db", default=default_auth_db, help="Path to auth_vault.db or PostgreSQL URL")
    p_cu.add_argument("--username", required=True, help="Username to create")
    p_cu.add_argument("--role", choices=["viewer", "operator", "senior_operator", "admin"], default="operator")
    p_cu.add_argument("--display-name", default="", help="Display name")
    p_cu.add_argument("--password", default=None, help="Optional password (auto-generates strong password if omitted)")

    # `unlock-user` command
    p_ul = sub.add_parser("unlock-user", help="Unlock a locked-out SmartWorker user locally")
    p_ul.add_argument("--auth-db", default=default_auth_db, help="Path to auth_vault.db or PostgreSQL URL")
    p_ul.add_argument("--username", required=True, help="Username to unlock")

    # `migrate-sqlite-to-pg` command (One-shot migration from single-node SQLite -> HA PostgreSQL cluster)
    p_mig = sub.add_parser(
        "migrate-sqlite-to-pg",
        help="Migrate existing SQLite auth_vault.db and/or instance smartworker.db data into an HA PostgreSQL database",
    )
    p_mig.add_argument("--pg-url", required=True, help="Target PostgreSQL URL (postgresql://user:pass@host:5432/smartworker)")
    p_mig.add_argument("--auth-db", help="Source SQLite auth_vault.db path (migrates RBAC users, encrypted vault secrets, audit log)")
    p_mig.add_argument("--state-db", help="Source SQLite smartworker.db path for one NetWorker instance")
    p_mig.add_argument("--instance-id", default="nw-prod-1", help="Instance ID / PG schema target for --state-db (default: nw-prod-1)")

    # `immutability-audit` command (Compression inconsistency + MTree Retention Lock mismatch & stalled cleanup)
    p_imm = sub.add_parser(
        "immutability-audit",
        help="Audit compression consistency (e.g., 1x vs 30x peers), DD MTree min/max vs NetWorker expiry, and stalled MTree cleanups",
    )
    p_imm.add_argument("-c", "--config", help="Path to smartworker.toml config file")
    p_imm.add_argument("--mock", action="store_true", help="Run against built-in mock simulator")
    p_imm.add_argument("--json", dest="json_out", action="store_true", help="Output structured JSON")

    # `immutability-resolve` command
    p_imm_res = sub.add_parser(
        "immutability-resolve",
        help="Preview (--dry-run) or execute (--apply) safe remediation for immutability mismatches & stalled MTree cleanups",
    )
    p_imm_res.add_argument("-c", "--config", help="Path to smartworker.toml config file")
    p_imm_res.add_argument("--finding-id", help="Specific finding ID (e.g. IMM-001)")
    p_imm_res.add_argument("--all", dest="resolve_all", action="store_true", help="Resolve all auto-resolvable findings")
    p_imm_res.add_argument(
        "--strategy",
        help="Optional override (e.g. ALIGN_MTREE_MIN_MAX or ALIGN_NW_RETENTION_TO_MTREE)",
    )
    p_imm_res.add_argument("--apply", action="store_true", help="Execute remediation (default is dry-run preview)")
    p_imm_res.add_argument("--mock", action="store_true", help="Run against built-in mock simulator")
    p_imm_res.add_argument("--json", dest="json_out", action="store_true", help="Output structured JSON")

    return parser


def _cmd_run(args: argparse.Namespace) -> int:
    from smartworker.adapters.mock import MockEnvironment

    cfg = load_config(args.config)
    if args.db:
        cfg.db_path = args.db

    apply_mode = bool(args.apply)
    mock_env = MockEnvironment(scenario=args.mock_scenario) if args.mock else None
    nw, dd_adapters = build_adapters(cfg, mock=args.mock, mock_env=mock_env)
    store = StateStore(cfg.db_path)
    try:
        orch = SmartWorkerOrchestrator(cfg=cfg, store=store, nw=nw, dd_adapters=dd_adapters)
        report = orch.run(apply=apply_mode, force=bool(args.force))
        if args.json_out:
            print(json.dumps(report.to_dict(), indent=2))
        else:
            print(render_text_report(report))
        return 0
    finally:
        store.close()


def _cmd_status(args: argparse.Namespace) -> int:
    store = StateStore(args.db)
    try:
        runs = store.list_recent_runs(limit=args.limit)
        reclaims = store.list_pending_reclaims(status="pending")
        wfs = store.list_workflow_states()
        print(f"SmartWorker State ({args.db})")
        print(f"\nRecent Runs ({len(runs)}):")
        for r in runs:
            print(f"  - {r['run_id']} | mode={r['mode']} | started={r['started_at']} | aborted={r['aborted_reason']}")
        print(f"\nPending Reclaims ({len(reclaims)}):")
        for rec in reclaims:
            print(
                f"  - {rec['tree_id']} | {rec['source_dd']} -> {rec['target_dd']} | "
                f"{rec['expected_reclaim_gib']:.1f} GiB | expires={rec['expected_expiry_at']}"
            )
        print(f"\nTracked Workflows ({len(wfs)}):")
        for wf in wfs:
            print(
                f"  - {wf['tree_id']} | dd={wf['target_dd']} | pool={wf['pool_name']} | "
                f"last_steered={wf['last_steered_at'] or 'never'}"
            )
        return 0
    finally:
        store.close()


def _cmd_init_config(args: argparse.Namespace) -> int:
    example = Path(__file__).resolve().parent.parent / "config" / "smartworker.example.toml"
    out = Path(args.output)
    if out.exists():
        print(f"Error: {out} already exists.", file=sys.stderr)
        return 1
    out.write_text(example.read_text(encoding="utf-8"), encoding="utf-8")
    print(f"Wrote config template to {out}")
    return 0


def _cmd_self_check(args: argparse.Namespace) -> int:
    from datetime import datetime, timedelta, timezone
    from smartworker.self_health import SelfMetricsRegistry

    cfg = load_config(args.config)
    if args.db:
        cfg.db_path = args.db

    def _bootstrap() -> tuple[bool, str]:
        nw, dds = build_adapters(cfg, mock=bool(args.mock))
        now_dt = datetime.now(timezone.utc)
        dd_statuses = [dd.get_status() for dd in dds]
        wfs = nw.list_workflow_trees()
        fulls = nw.list_recent_full_savesets(since=now_dt - timedelta(days=60))
        store = StateStore(cfg.db_path)
        try:
            run_id = f"bootstrap-{now_dt.strftime('%Y%m%d-%H%M%S')}"
            store.start_run(run_id, now_dt, mode="bootstrap_resync", active_jobs=0)
            store.record_dd_snapshots(run_id, now_dt, dd_statuses)
            for wf in wfs:
                store.upsert_workflow_state(wf, seen_at=now_dt)
            if fulls:
                store.upsert_savesets(fulls)
            store.finish_run(run_id, datetime.now(timezone.utc), summary={"dds": len(dd_statuses), "workflows": len(wfs)})
        finally:
            store.close()
        return True, f"Re-pulled {len(dd_statuses)} DD(s), {len(wfs)} workflow(s), {len(fulls)} full saveset(s)"

    reg = SelfMetricsRegistry()
    res = reg.run_self_check(cfg.db_path, bootstrap_resync_fn=_bootstrap)
    if args.json_out:
        print(json.dumps(res.to_dict(), indent=2))
    else:
        print(f"Self-Check Status: {res.status.upper()} | SQLite OK: {res.sqlite_ok} ({res.sqlite_message})")
        if res.recovered_from_corruption:
            print(f"  Quarantined Corrupt DB: {res.quarantined_path}")
            print(f"  Bootstrap Resync: ok={res.bootstrap_resync_ok} ({res.bootstrap_resync_message})")
        print(f"  DB Size: {res.db_size_bytes} bytes | Disk Free: {res.disk_free_gib:.2f} GiB")
    return 0 if res.status in ("healthy", "recovered") else 2


def _cmd_serve(args: argparse.Namespace) -> int:
    try:
        import uvicorn
        from smartworker.server.app import create_app
    except ImportError:
        print(
            "Error: server dependencies not installed. Install with: pip install '.[server]'",
            file=sys.stderr,
        )
        return 1

    default_mock: bool = bool(args.mock) and not bool(args.live)
    multi_mock = bool(args.multi_mock) if args.multi_mock is not None else False

    asgi_app = create_app(
        config_path=args.config,
        db_path=args.db,
        default_mock=default_mock,
        instances_dir=args.instances_dir,
        data_dir=args.data_dir,
        multi_mock=multi_mock,
        db_url=args.db_url,
    )
    uvicorn.run(asgi_app, host=args.host, port=args.port, log_level="info")
    return 0


def _cmd_onboard(args: argparse.Namespace) -> int:
    from dataclasses import asdict
    from datetime import datetime, timezone
    from smartworker.engines.schedule_engine import provision_client_onboarding
    from smartworker.models import OnboardingRequest

    cfg = load_config(args.config)
    if args.db:
        cfg.db_path = args.db

    nw, dd_adapters = build_adapters(cfg, mock=bool(args.mock))
    dd_statuses = [dd.get_status() for dd in dd_adapters]
    req = OnboardingRequest(
        client=args.client,
        desired_recovery_days=args.days,
        saveset_scope=args.saveset,
        workload_type=args.workload,
        include_hourly=bool(args.hourly),
        hourly_interval_hours=args.hourly_interval,
        estimated_full_gib=args.full_gib,
    )
    now_dt = datetime.now(timezone.utc)
    plan, change = provision_client_onboarding(
        nw=nw,
        req=req,
        dd_statuses=dd_statuses,
        cfg=cfg,
        now=now_dt,
        apply=bool(args.apply),
    )
    if args.apply:
        store = StateStore(cfg.db_path)
        try:
            store.record_schedule_changes(now_dt, [change])
        finally:
            store.close()

    if args.json_out:
        print(json.dumps({"plan": asdict(plan), "change": asdict(change)}, indent=2))
    else:
        mode = "PROVISIONED" if args.apply else "DRY-RUN PLAN"
        print(f"SmartWorker Smart Onboarding [{mode}] | Client: {plan.request_client}")
        print(f"  Recovery Request: {plan.desired_recovery_days}d -> NetWorker Retention & Browse: {plan.effective_retention_days}d (>= {plan.guaranteed_full_copies} Full backups)")
        print(f"  Proof: {plan.recoverability_proof}")
        print(f"  Placement: {plan.dd_selection_reason}")
        print(f"  Verified: conflicts_zero={plan.conflicts_verified_zero} | gaps_zero={plan.gaps_verified_zero}")
        for d, spec in plan.schedule_matrix.items():
            print(f"    * {d.upper():<4}: {spec}")
        for act in change.actions_taken:
            print(f"  -> {act}")
    return 0 if change.ok else 1


def _cmd_reset_admin_password(args: argparse.Namespace) -> int:
    from smartworker.db_backend import redact_dsn
    from smartworker.security import AuthVaultStore

    store = AuthVaultStore(args.auth_db)
    safe_target = redact_dsn(args.auth_db)
    try:
        pwd, user = store.local_breakglass_reset_admin(
            username=args.username,
            password_length=args.length,
        )
        if args.json_out:
            print(
                json.dumps(
                    {
                        "status": "recovered",
                        "username": user["username"],
                        "role": user["role"],
                        "generated_password": pwd,
                        "must_change_password": True,
                        "auth_db": safe_target,
                        "db_backend": store.backend,
                    },
                    indent=2,
                )
            )
        else:
            print("=" * 72)
            print(" SmartWorker LOCAL BREAK-GLASS ADMIN RECOVERY")
            print("=" * 72)
            print(f"  Auth Vault DB : {safe_target} ({store.backend})")
            print(f"  Username      : {user['username']} (role={user['role']}, unlocked=True)")
            print(f"  New Password  : {pwd}")
            print("  NOTE: All previous sessions were revoked. Store this password in CyberArk or change it on login.")
            print("=" * 72)
        return 0
    finally:
        store.close()


def _cmd_create_user(args: argparse.Namespace) -> int:
    from smartworker.security import AuthVaultStore, generate_strong_password

    store = AuthVaultStore(args.auth_db)
    try:
        pwd = args.password or generate_strong_password(18)
        user = store.create_user(
            username=args.username,
            password=pwd,
            role=args.role,
            display_name=args.display_name,
            actor="local_root_cli",
            actor_role="admin",
            source="local_cli",
            must_change_password=args.password is None,
        )
        print(f"Created user '{user['username']}' (role={user['role']})")
        if args.password is None:
            print(f"Generated temporary password: {pwd}")
        return 0
    finally:
        store.close()


def _cmd_unlock_user(args: argparse.Namespace) -> int:
    from smartworker.security import AuthVaultStore

    store = AuthVaultStore(args.auth_db)
    try:
        user = store.unlock_user(args.username, actor="local_root_cli", actor_role="admin", source="local_breakglass")
        print(f"Unlocked user '{user['username']}' (role={user['role']})")
        return 0
    finally:
        store.close()


def migrate_sqlite_to_postgres(
    pg_url: str,
    auth_db_path: str | Path | None = None,
    state_db_path: str | Path | None = None,
    instance_id: str = "nw-prod-1",
    crypto: Any | None = None,
) -> dict[str, Any]:
    """Copy SQLite auth_vault.db and/or instance smartworker.db rows into PostgreSQL schemas idempotently."""
    from smartworker.db_backend import redact_dsn, sanitize_pg_schema
    from smartworker.security import AuthVaultStore

    summary: dict[str, Any] = {
        "target_pg": redact_dsn(pg_url),
        "auth_tables_copied": {},
        "state_tables_copied": {},
    }

    if auth_db_path:
        src_auth = AuthVaultStore(auth_db_path, crypto=crypto)
        dst_auth = AuthVaultStore(pg_url, crypto=src_auth.crypto, pg_schema="sw_auth")
        try:
            for tbl, pk in (
                ("auth_users", "username"),
                ("vault_secrets", "secret_key"),
                ("managed_instances", "instance_id"),
                ("security_audit_log", None),
            ):
                rows = src_auth.conn.execute(f"SELECT * FROM {tbl}").fetchall()
                copied = 0
                for r in rows:
                    d = dict(r)
                    if pk is None and "id" in d:
                        d.pop("id", None)
                    cols = list(d.keys())
                    ph = ", ".join("?" for _ in cols)
                    col_sql = ", ".join(cols)
                    if pk:
                        updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c != pk)
                        sql = f"INSERT INTO {tbl} ({col_sql}) VALUES ({ph}) ON CONFLICT({pk}) DO UPDATE SET {updates}"
                    else:
                        sql = f"INSERT INTO {tbl} ({col_sql}) VALUES ({ph})"
                    dst_auth.conn.execute(sql, tuple(d[c] for c in cols))
                    copied += 1
                dst_auth.conn.commit()
                summary["auth_tables_copied"][tbl] = copied
        finally:
            src_auth.close()
            dst_auth.close()

    if state_db_path:
        schema = sanitize_pg_schema(instance_id)
        src_st = StateStore(state_db_path)
        dst_st = StateStore(pg_url, pg_schema=schema)
        try:
            for tbl, pk in (
                ("runs", "run_id"),
                ("workflow_state", "tree_id"),
                ("saveset_history", "ssid"),
                ("dd_snapshots", None),
                ("drift_events", None),
                ("pending_reclaims", None),
                ("steering_decisions", None),
                ("retry_history", None),
                ("growth_anomalies", None),
                ("cleanup_decisions", None),
                ("maintenance_actions", None),
                ("cloud_tier_decisions", None),
                ("incidents", None),
                ("schedule_conflicts", None),
                ("schedule_gaps", None),
                ("schedule_changes", None),
                ("alert_history", None),
            ):
                rows = src_st.conn.execute(f"SELECT * FROM {tbl}").fetchall()
                copied = 0
                for r in rows:
                    d = dict(r)
                    if pk is None and "id" in d:
                        d.pop("id", None)
                    cols = list(d.keys())
                    ph = ", ".join("?" for _ in cols)
                    col_sql = ", ".join(cols)
                    if pk:
                        updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c != pk)
                        sql = f"INSERT INTO {tbl} ({col_sql}) VALUES ({ph}) ON CONFLICT({pk}) DO UPDATE SET {updates}"
                    else:
                        sql = f"INSERT INTO {tbl} ({col_sql}) VALUES ({ph})"
                    dst_st.conn.execute(sql, tuple(d[c] for c in cols))
                    copied += 1
                dst_st.conn.commit()
                summary["state_tables_copied"][tbl] = copied
            summary["state_pg_schema"] = schema
        finally:
            src_st.close()
            dst_st.close()

    return summary


def _cmd_migrate_sqlite_to_pg(args: argparse.Namespace) -> int:
    if not args.auth_db and not args.state_db:
        print("Error: specify at least one of --auth-db or --state-db to migrate.", file=sys.stderr)
        return 1
    summary = migrate_sqlite_to_postgres(
        pg_url=args.pg_url,
        auth_db_path=args.auth_db,
        state_db_path=args.state_db,
        instance_id=args.instance_id,
    )
    print(json.dumps(summary, indent=2))
    return 0


def _cmd_immutability_audit(args: argparse.Namespace) -> int:
    from datetime import datetime, timedelta, timezone
    from smartworker.adapters.mock import MockEnvironment
    from smartworker.engines.immutability_engine import (
        audit_compression_consistency,
        audit_immutability_and_cleanup,
        collect_mtree_telemetry,
    )

    cfg = load_config(args.config)
    now_dt = datetime.now(timezone.utc)
    mock_env = MockEnvironment() if args.mock else None
    nw, dd_adapters = build_adapters(cfg, mock=bool(args.mock), mock_env=mock_env)
    dd_statuses = [dd.get_status() for dd in dd_adapters]
    dd_by_name = {s.name: a for s, a in zip(dd_statuses, dd_adapters)}
    mtrees_by_dd = collect_mtree_telemetry(dd_statuses, dd_by_name)
    workflows = nw.list_workflow_trees()
    schedules = nw.list_workflow_schedules()
    stale_savesets = nw.list_stale_savesets()
    full_savesets = nw.list_recent_full_savesets(since=now_dt - timedelta(days=45))

    comp = audit_compression_consistency(dd_statuses, mtrees_by_dd, full_savesets, workflows, cfg.immutability_audit)
    findings = audit_immutability_and_cleanup(
        dd_statuses, mtrees_by_dd, workflows, schedules, stale_savesets, cfg.immutability_audit, now=now_dt
    )

    if args.json_out:
        from dataclasses import asdict

        print(
            json.dumps(
                {
                    "compression_anomalies": [asdict(a) for a in comp],
                    "immutability_findings": [asdict(f) for f in findings],
                },
                indent=2,
                default=str,
            )
        )
        return 0

    print(f"Compression Anomalies ({len(comp)}):")
    for a in comp:
        print(
            f"  - [{a.severity}][{a.issue_code}] {a.anomaly_id} | {a.dd_name}:{a.mtree_path or a.saveset_name} | "
            f"{a.actual_comp_ratio:.2f}x vs peer {a.peer_median_comp_ratio:.1f}x (wasted ~{a.wasted_post_comp_gib:,.1f} GiB)"
        )
        print(f"      {a.summary}")
    print(f"\nImmutability & Stalled MTree Cleanup Findings ({len(findings)}):")
    for f in findings:
        print(
            f"  - [{f.severity}][{f.category}][{f.issue_code}] {f.finding_id} | {f.dd_name}:{f.mtree_path} | "
            f"mode={f.retention_lock_mode} NW={f.nw_retention_days}d DD={f.mtree_min_days}..{f.mtree_max_days}d | "
            f"action={f.resolution_action}"
        )
        print(f"      {f.summary}")
    return 0


def _cmd_immutability_resolve(args: argparse.Namespace) -> int:
    from dataclasses import asdict
    from datetime import datetime, timedelta, timezone
    from smartworker.adapters.mock import MockEnvironment
    from smartworker.engines.immutability_engine import (
        audit_immutability_and_cleanup,
        collect_mtree_telemetry,
        resolve_all_immutability_findings,
        resolve_immutability_finding,
    )

    if not args.resolve_all and not args.finding_id:
        print("Error: pass --finding-id <IMM-001> or --all.", file=sys.stderr)
        return 1

    cfg = load_config(args.config)
    now_dt = datetime.now(timezone.utc)
    mock_env = MockEnvironment() if args.mock else None
    nw, dd_adapters = build_adapters(cfg, mock=bool(args.mock), mock_env=mock_env)
    dd_statuses = [dd.get_status() for dd in dd_adapters]
    dd_by_name = {s.name: a for s, a in zip(dd_statuses, dd_adapters)}
    mtrees_by_dd = collect_mtree_telemetry(dd_statuses, dd_by_name)
    workflows = nw.list_workflow_trees()
    schedules = nw.list_workflow_schedules()
    stale_savesets = nw.list_stale_savesets()

    findings = audit_immutability_and_cleanup(
        dd_statuses, mtrees_by_dd, workflows, schedules, stale_savesets, cfg.immutability_audit, now=now_dt
    )
    if args.resolve_all:
        results = resolve_all_immutability_findings(
            findings, nw, dd_by_name, workflows, schedules, stale_savesets, cfg.immutability_audit, now=now_dt, apply=bool(args.apply)
        )
    else:
        target = next((f for f in findings if f.finding_id == args.finding_id), None)
        if target is None:
            print(f"Error: finding '{args.finding_id}' not found.", file=sys.stderr)
            return 1
        results = [
            resolve_immutability_finding(
                target, nw, dd_by_name, workflows, schedules, stale_savesets, cfg.immutability_audit,
                now=now_dt, apply=bool(args.apply), strategy_override=args.strategy
            )
        ]

    if args.json_out:
        print(json.dumps([asdict(r) for r in results], indent=2, default=str))
        return 0

    for r in results:
        tag = "APPLIED" if r.executed else "DRY-RUN"
        print(f"  - [{tag}][ok={r.ok}] {r.finding_id} -> {r.action} ({r.dd_name}:{r.mtree_path}): {r.summary}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if args.command == "run":
        return _cmd_run(args)
    if args.command == "status":
        return _cmd_status(args)
    if args.command == "init-config":
        return _cmd_init_config(args)
    if args.command == "self-check":
        return _cmd_self_check(args)
    if args.command == "serve":
        return _cmd_serve(args)
    if args.command == "onboard":
        return _cmd_onboard(args)
    if args.command == "reset-admin-password":
        return _cmd_reset_admin_password(args)
    if args.command == "create-user":
        return _cmd_create_user(args)
    if args.command == "unlock-user":
        return _cmd_unlock_user(args)
    if args.command == "migrate-sqlite-to-pg":
        return _cmd_migrate_sqlite_to_pg(args)
    if args.command == "immutability-audit":
        return _cmd_immutability_audit(args)
    if args.command == "immutability-resolve":
        return _cmd_immutability_resolve(args)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
