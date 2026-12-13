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
    p_serve.add_argument("--db", help="Override SQLite DB path (single-instance mode)")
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
        help="Boot 2 isolated mock NetWorker instances (nw-prod-1 & nw-prod-2) with separate SQLite DBs",
    )
    p_serve.add_argument(
        "--live",
        action="store_true",
        help="Default API/UI runs to configured live NetWorker/DD server",
    )

    # `self-check` command (SQLite integrity verification + auto-recovery & live data resync)
    p_sc = sub.add_parser("self-check", help="Run SQLite integrity check and auto-recover + re-pull live data if corrupted")
    p_sc.add_argument("-c", "--config", help="Path to smartworker.toml config file")
    p_sc.add_argument("--db", help="Override SQLite DB path")
    p_sc.add_argument("--mock", action="store_true", help="Use mock simulator for bootstrap resync if recovery triggers")
    p_sc.add_argument("--json", dest="json_out", action="store_true", help="Print JSON output")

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

    default_mock: bool | None = None
    if args.live:
        default_mock = False
    elif args.mock:
        default_mock = True

    multi_mock = args.multi_mock
    if multi_mock is None and default_mock and not args.config and not args.instances_dir and not args.db:
        multi_mock = True

    asgi_app = create_app(
        config_path=args.config,
        db_path=args.db,
        default_mock=default_mock,
        instances_dir=args.instances_dir,
        data_dir=args.data_dir,
        multi_mock=multi_mock,
    )
    uvicorn.run(asgi_app, host=args.host, port=args.port, log_level="info")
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
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
