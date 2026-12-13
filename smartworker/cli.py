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

    return parser


def _cmd_run(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    if args.db:
        cfg.db_path = args.db

    apply_mode = bool(args.apply)
    nw, dd_adapters = build_adapters(cfg, mock=args.mock)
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
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
