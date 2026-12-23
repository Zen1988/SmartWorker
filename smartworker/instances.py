"""Multi-tenant NetWorker Instance Manager.

Large organizations often run multiple independent NetWorker servers due to licensing,
site, or business-unit boundaries. Each managed instance owns:
  - Its own isolated SQLite database (`<data_dir>/instances/<instance_id>/smartworker.db`)
  - Its own SmartWorkerConfig (NetWorker host/creds, Data Domains, pools, thresholds, rules)
  - Its own SelfMetricsRegistry, hang watchdog, and SQLite corruption auto-recovery
  - Its own MockEnvironment (when running in mock mode)

A failure, hang, or SQLite corruption in Instance 1 never impacts Instance 2.
"""

from __future__ import annotations

import copy
import json
import logging
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from smartworker import __version__
from smartworker.adapters import build_adapters
from smartworker.adapters.mock import MockEnvironment
from smartworker.config import (
    DataDomainNodeConfig,
    NetWorkerConfig,
    SmartWorkerConfig,
    load_config,
)
from smartworker.db import StateStore
from smartworker.db_backend import is_postgres_dsn, redact_dsn, sanitize_pg_schema
from smartworker.orchestrator import SmartWorkerOrchestrator
from smartworker.reporting import render_text_report
from smartworker.self_health import SelfMetricsRegistry, quarantine_and_reinit_sqlite

log = logging.getLogger(__name__)

INSTANCE_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")


def validate_instance_id(instance_id: str) -> str:
    val = instance_id.strip()
    if not INSTANCE_ID_RE.match(val):
        raise ValueError(
            "instance_id must be 1-64 chars matching [a-zA-Z0-9_-] and start with a letter or digit."
        )
    return val


class InstanceContext:
    """Isolated runtime context for a single NetWorker server instance."""

    def __init__(
        self,
        instance_id: str,
        display_name: str,
        base_config: SmartWorkerConfig,
        default_mock: bool = False,
        mock_scenario: str = "default",
        config_path: str | None = None,
        max_run_duration_sec: float = 900.0,
        max_hours_without_success: float = 26.0,
    ) -> None:
        self.instance_id = validate_instance_id(instance_id)
        self.display_name = display_name or self.instance_id
        self.config_path = config_path
        self.base_config = base_config
        self.default_mock = default_mock
        self.mock_env = MockEnvironment(scenario=mock_scenario)
        self.metrics = SelfMetricsRegistry(
            max_run_duration_sec=max_run_duration_sec,
            max_hours_without_success=max_hours_without_success,
        )
        self._lock = threading.RLock()
        self.last_login_verified_at: datetime | None = None
        self.last_login_ok: bool | None = None
        self.last_login_message: str = ""
        self.last_poll_at: datetime | None = None
        self.last_poll_monotonic: float = 0.0
        self.poll_count: int = 0
        self.last_poll_status: str = "never"

    @property
    def pg_schema(self) -> str | None:
        return sanitize_pg_schema(self.instance_id) if is_postgres_dsn(self.base_config.db_path) else None

    def _open_store(self, db_path: str | Path | None = None) -> StateStore:
        target = str(db_path or self.base_config.db_path)
        schema = sanitize_pg_schema(self.instance_id) if is_postgres_dsn(target) else None
        return StateStore(target, pg_schema=schema)

    def _bootstrap_resync_unlocked(self, use_mock: bool | None = None) -> tuple[bool, str]:
        """Read-only bootstrap pull from this instance's NetWorker & Data Domains after DB reinit."""
        mock_flag = self.default_mock if use_mock is None else use_mock
        cfg = copy.deepcopy(self.base_config)
        now_dt = datetime.now(timezone.utc)
        run_id = f"bootstrap-{now_dt.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"

        nw, dd_adapters = build_adapters(
            cfg, mock=mock_flag, mock_env=self.mock_env if mock_flag else None
        )
        dd_statuses = [dd.get_status() for dd in dd_adapters]
        workflows = nw.list_workflow_trees()
        saveset_since = now_dt - timedelta(days=max(45, cfg.growth.lookback_fulls * 8))
        full_savesets = nw.list_recent_full_savesets(since=saveset_since)

        store = self._open_store(cfg.db_path)
        try:
            store.start_run(run_id, now_dt, mode="bootstrap_resync", active_jobs=0)
            store.record_dd_snapshots(run_id, now_dt, dd_statuses)
            for wf in workflows:
                store.upsert_workflow_state(wf, seen_at=now_dt)
            if full_savesets:
                store.upsert_savesets(full_savesets)
            summary = {
                "instance_id": self.instance_id,
                "mode": "bootstrap_resync",
                "dds_synced": len(dd_statuses),
                "workflows_synced": len(workflows),
                "savesets_synced": len(full_savesets),
            }
            store.finish_run(run_id, datetime.now(timezone.utc), aborted_reason=None, summary=summary)
            self.metrics.update_store_gauges(store)
        finally:
            store.close()

        msg = (
            f"[{self.instance_id}] Bootstrap resync complete ({run_id}): pulled "
            f"{len(dd_statuses)} DD(s), {len(workflows)} workflow(s), and {len(full_savesets)} full saveset(s)."
        )
        return True, msg

    def perform_self_check(self) -> dict[str, Any]:
        with self._lock:
            result = self.metrics.run_self_check(
                db_path=self.base_config.db_path,
                bootstrap_resync_fn=lambda: self._bootstrap_resync_unlocked(),
            )
            if result.sqlite_ok:
                try:
                    store = self._open_store()
                    try:
                        self.metrics.update_store_gauges(store)
                    finally:
                        store.close()
                except Exception:
                    pass
            data = result.to_dict()
            data["instance_id"] = self.instance_id
            return data

    def force_reinit_db_and_resync(self) -> dict[str, Any]:
        with self._lock:
            now_dt = datetime.now(timezone.utc)
            quarantined, reinit_msg = quarantine_and_reinit_sqlite(
                self.base_config.db_path, now=now_dt, pg_schema=self.instance_id
            )
            self.metrics.db_recoveries_total += 1
            self.metrics.recovery_history.append(
                {
                    "recovered_at": now_dt.isoformat(),
                    "quarantined_path": quarantined,
                    "reason": f"[{self.instance_id}] Manual/API DB reinit & bootstrap resync",
                }
            )
            ok, resync_msg = self._bootstrap_resync_unlocked()
            sc = self.perform_self_check()
            return {
                "instance_id": self.instance_id,
                "status": "reinitialized",
                "quarantined_path": quarantined,
                "reinit_message": reinit_msg,
                "bootstrap_resync_ok": ok,
                "bootstrap_resync_message": resync_msg,
                "self_check": sc,
            }

    def simulate_db_corruption_mock_only(self) -> dict[str, Any]:
        if not self.default_mock:
            raise PermissionError(
                f"Instance '{self.instance_id}' is in live mode; simulated DB corruption is only allowed in mock mode."
            )
        if is_postgres_dsn(self.base_config.db_path):
            raise ValueError("Cannot simulate SQLite file corruption when backed by a PostgreSQL cluster.")
        if self.base_config.db_path == ":memory:":
            raise ValueError("Cannot simulate file corruption on an :memory: SQLite database.")
        with self._lock:
            p = Path(self.base_config.db_path)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(b"CORRUPTED_SQLITE_HEADER_SIMULATION_0000" * 64)
            sc = self.perform_self_check()
            return {
                "instance_id": self.instance_id,
                "simulated_corruption": True,
                "self_check_recovery": sc,
            }

    def apply_overrides(self, overrides: Any | None) -> SmartWorkerConfig:
        cfg = copy.deepcopy(self.base_config)
        if overrides is None:
            return cfg
        for attr, target, key in (
            ("source_high_water_pct", cfg.steering, "source_high_water_pct"),
            ("source_target_after_move_pct", cfg.steering, "source_target_after_move_pct"),
            ("target_eligible_max_pct", cfg.steering, "target_eligible_max_pct"),
            ("target_max_after_move_pct", cfg.steering, "target_max_after_move_pct"),
            ("cloud_trigger_active_pct", cfg.cloud_tier, "trigger_active_pct"),
            ("cloud_min_object_age_days", cfg.cloud_tier, "min_object_age_days"),
            ("cloud_max_after_move_pct", cfg.cloud_tier, "cloud_max_after_move_pct"),
            ("aborted_grace_hours", cfg.cleanup, "aborted_grace_hours"),
            ("min_full_backups_retained", cfg.schedule_audit, "min_full_backups_retained"),
        ):
            val = getattr(overrides, attr, None)
            if val is not None:
                setattr(target, key, val)
        return cfg

    def execute_run(
        self,
        apply: bool = False,
        force: bool = False,
        mock: bool | None = None,
        mock_scenario: str | None = None,
        overrides: Any | None = None,
        include_text_report: bool = False,
    ) -> dict[str, Any]:
        use_mock = self.default_mock if mock is None else mock
        cfg = self.apply_overrides(overrides)
        mode = "apply" if apply else "dry_run"

        with self._lock:
            if use_mock and mock_scenario and mock_scenario != self.mock_env.scenario:
                self.mock_env = MockEnvironment(scenario=mock_scenario)

            self.metrics.run_self_check(
                db_path=cfg.db_path,
                bootstrap_resync_fn=lambda: self._bootstrap_resync_unlocked(use_mock=use_mock),
            )
            t0 = time.monotonic()
            self.metrics.mark_run_started(stage=f"{self.instance_id}:{mode}_pipeline")
            try:
                nw, dd_adapters = build_adapters(
                    cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
                )
                store = self._open_store(cfg.db_path)
                try:
                    orch = SmartWorkerOrchestrator(cfg=cfg, store=store, nw=nw, dd_adapters=dd_adapters)
                    report = orch.run(apply=apply, force=force)
                    payload = report.to_dict()
                    payload["instance_id"] = self.instance_id
                    payload["instance_name"] = self.display_name
                    payload["mock_mode"] = use_mock
                    payload["mock_scenario"] = self.mock_env.scenario if use_mock else None
                    if include_text_report:
                        payload["text_report"] = render_text_report(report)
                    self.metrics.update_store_gauges(store)
                    status = "aborted" if report.aborted_reason else "success"
                    self.metrics.mark_run_finished(mode, status, time.monotonic() - t0, report=payload)
                    return payload
                finally:
                    store.close()
            except Exception:
                self.metrics.mark_run_finished(mode, "error", time.monotonic() - t0, report=None)
                raise

    def reset_mock(self, scenario: str = "default") -> dict[str, Any]:
        with self._lock:
            self.mock_env = MockEnvironment(scenario=scenario)
            return {
                "instance_id": self.instance_id,
                "status": "reset",
                "scenario": scenario,
                "data_domains": list(self.mock_env.data_domains.keys()),
                "workflows": len(self.mock_env.workflows),
                "schedules": len(self.mock_env.schedules),
                "stale_savesets": len(self.mock_env.stale_savesets),
                "cloud_candidates": len(self.mock_env.cloud_candidates),
                "active_jobs": len(self.mock_env.active_job_records),
            }

    def run_schedule_audit(
        self,
        mock: bool | None = None,
        min_full_backups_retained: int | None = None,
    ) -> dict[str, Any]:
        """Run a fast, side-effect-free schedule conflict, merge advisor, and retention gap scan."""
        from smartworker.engines.schedule_engine import audit_schedules

        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        if min_full_backups_retained is not None:
            cfg.schedule_audit.min_full_backups_retained = min_full_backups_retained
        now_dt = datetime.now(timezone.utc)

        with self._lock:
            nw, _dds = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            schedules = nw.list_workflow_schedules()
            failed_jobs = nw.list_failed_jobs(since=now_dt - timedelta(hours=cfg.retry.retry_lookback_hours))
            full_savesets = nw.list_recent_full_savesets(since=now_dt - timedelta(days=45))
            conflicts, merges, gaps = audit_schedules(
                schedules=schedules,
                failed_jobs=failed_jobs,
                full_savesets=full_savesets,
                cfg=cfg.schedule_audit,
                now=now_dt,
            )
            return {
                "instance_id": self.instance_id,
                "audited_at": now_dt.isoformat(),
                "min_full_backups_retained": cfg.schedule_audit.min_full_backups_retained,
                "schedules_scanned": len(schedules),
                "conflicts": [asdict(c) for c in conflicts],
                "merge_suggestions": [asdict(m) for m in merges],
                "gaps": [asdict(g) for g in gaps],
            }

    def orchestrate_schedule_changes(
        self,
        action: str = "all",  # all | merge | gap
        target_id: str | None = None,
        apply: bool = True,
        mock: bool | None = None,
    ) -> dict[str, Any]:
        """Single-click orchestration for schedule merges, gap fixes, or all recommended fixes."""
        from smartworker.engines.schedule_engine import (
            apply_gap_fix,
            apply_merge_suggestion,
            audit_schedules,
            orchestrate_all_schedule_fixes,
        )

        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        now_dt = datetime.now(timezone.utc)

        with self._lock:
            nw, _dds = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            failed_jobs = nw.list_failed_jobs(since=now_dt - timedelta(hours=cfg.retry.retry_lookback_hours))
            full_savesets = nw.list_recent_full_savesets(since=now_dt - timedelta(days=45))
            schedules = nw.list_workflow_schedules()
            conflicts, merges, gaps = audit_schedules(
                schedules=schedules,
                failed_jobs=failed_jobs,
                full_savesets=full_savesets,
                cfg=cfg.schedule_audit,
                now=now_dt,
            )

            changes = []
            if action == "all":
                changes, post_conflicts, post_merges, post_gaps = orchestrate_all_schedule_fixes(
                    nw=nw,
                    failed_jobs=failed_jobs,
                    full_savesets=full_savesets,
                    cfg=cfg.schedule_audit,
                    now=now_dt,
                    apply=apply,
                )
            elif action == "merge":
                match = next((m for m in merges if m.suggestion_id == target_id), None)
                if match is None:
                    raise KeyError(f"Merge suggestion '{target_id}' not found (may already be resolved)")
                changes = [apply_merge_suggestion(nw=nw, schedules=schedules, suggestion=match, cfg=cfg.schedule_audit, apply=apply)]
                post_scheds = nw.list_workflow_schedules()
                post_conflicts, post_merges, post_gaps = audit_schedules(
                    post_scheds, failed_jobs, full_savesets, cfg.schedule_audit, now_dt
                )
            elif action == "gap":
                match_gap = next((g for g in gaps if g.gap_id == target_id), None)
                if match_gap is None:
                    raise KeyError(f"Schedule gap '{target_id}' not found (may already be resolved)")
                changes = [apply_gap_fix(nw=nw, schedules=schedules, gap=match_gap, cfg=cfg.schedule_audit, apply=apply)]
                post_scheds = nw.list_workflow_schedules()
                post_conflicts, post_merges, post_gaps = audit_schedules(
                    post_scheds, failed_jobs, full_savesets, cfg.schedule_audit, now_dt
                )
            else:
                raise ValueError(f"Unsupported orchestration action '{action}' (expected 'all', 'merge', or 'gap')")

            store = self._open_store(cfg.db_path)
            try:
                store.record_schedule_changes(now_dt, changes)
            finally:
                store.close()

            return {
                "instance_id": self.instance_id,
                "mode": "apply" if apply else "dry_run",
                "action": action,
                "target_id": target_id,
                "changes_count": len(changes),
                "all_ok": all(c.ok for c in changes),
                "changes": [asdict(c) for c in changes],
                "post_audit": {
                    "schedules_scanned": len(nw.list_workflow_schedules()),
                    "conflicts_count": len(post_conflicts),
                    "merge_suggestions_count": len(post_merges),
                    "gaps_count": len(post_gaps),
                    "conflicts": [asdict(c) for c in post_conflicts],
                    "merge_suggestions": [asdict(m) for m in post_merges],
                    "gaps": [asdict(g) for g in post_gaps],
                },
            }

    def plan_or_provision_onboarding(
        self,
        req: Any,
        apply: bool = False,
        mock: bool | None = None,
    ) -> dict[str, Any]:
        """Compute a smart recovery-guaranteed onboarding plan, and optionally 1-click provision it into NetWorker."""
        from smartworker.engines.schedule_engine import audit_schedules, provision_client_onboarding
        from smartworker.models import OnboardingRequest

        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        now_dt = datetime.now(timezone.utc)

        onb_req = (
            req
            if isinstance(req, OnboardingRequest)
            else OnboardingRequest(
                client=req.client.strip(),
                desired_recovery_days=int(req.desired_recovery_days),
                saveset_scope=req.saveset_scope or "All",
                workload_type=req.workload_type or "filesystem",
                include_hourly=bool(req.include_hourly),
                hourly_interval_hours=float(req.hourly_interval_hours or 1.0),
                estimated_full_gib=float(req.estimated_full_gib or 500.0),
                full_cadence=req.full_cadence or "auto",
                preferred_start_time=req.preferred_start_time,
                preferred_full_day=req.preferred_full_day,
                policy_name=req.policy_name,
            )
        )

        with self._lock:
            nw, dd_adapters = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            dd_statuses = [dd.get_status() for dd in dd_adapters]
            plan, change = provision_client_onboarding(
                nw=nw,
                req=onb_req,
                dd_statuses=dd_statuses,
                cfg=cfg,
                now=now_dt,
                apply=apply,
            )

            if apply:
                store = self._open_store(cfg.db_path)
                try:
                    store.record_schedule_changes(now_dt, [change])
                finally:
                    store.close()

            post_scheds = nw.list_workflow_schedules()
            failed_jobs = nw.list_failed_jobs(since=now_dt - timedelta(hours=cfg.retry.retry_lookback_hours))
            full_savesets = nw.list_recent_full_savesets(since=now_dt - timedelta(days=45))
            post_conflicts, post_merges, post_gaps = audit_schedules(
                post_scheds, failed_jobs, full_savesets, cfg.schedule_audit, now_dt
            )

            return {
                "instance_id": self.instance_id,
                "mode": "apply" if apply else "dry_run",
                "plan": asdict(plan),
                "change": asdict(change),
                "post_audit": {
                    "schedules_scanned": len(post_scheds),
                    "conflicts_count": len(post_conflicts),
                    "merge_suggestions_count": len(post_merges),
                    "gaps_count": len(post_gaps),
                },
            }

    def get_immutability_audit(self, mock: bool | None = None) -> dict[str, Any]:
        """Run a live read-only Compression Consistency + DD MTree Retention Lock & Stalled Cleanup audit."""
        from smartworker.engines.immutability_engine import (
            audit_compression_consistency,
            audit_immutability_and_cleanup,
            collect_mtree_telemetry,
        )

        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        now_dt = datetime.now(timezone.utc)

        with self._lock:
            nw, dd_adapters = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            dd_statuses = [dd.get_status() for dd in dd_adapters]
            dd_adapters_by_name = {s.name: a for s, a in zip(dd_statuses, dd_adapters)}
            mtrees_by_dd = collect_mtree_telemetry(dd_statuses, dd_adapters_by_name)
            workflows = nw.list_workflow_trees()
            schedules = nw.list_workflow_schedules()
            stale_savesets = nw.list_stale_savesets()
            full_savesets = nw.list_recent_full_savesets(since=now_dt - timedelta(days=45))

            comp_anomalies = audit_compression_consistency(
                dd_statuses=dd_statuses,
                mtrees_by_dd=mtrees_by_dd,
                savesets=full_savesets,
                workflows=workflows,
                cfg=cfg.immutability_audit,
            )
            findings = audit_immutability_and_cleanup(
                dd_statuses=dd_statuses,
                mtrees_by_dd=mtrees_by_dd,
                workflows=workflows,
                schedules=schedules,
                stale_savesets=stale_savesets,
                cfg=cfg.immutability_audit,
                now=now_dt,
            )

            def _ser(obj: Any) -> Any:
                if isinstance(obj, datetime):
                    return obj.isoformat()
                if hasattr(obj, "__dataclass_fields__"):
                    return {k: _ser(getattr(obj, k)) for k in obj.__dataclass_fields__}
                if isinstance(obj, list):
                    return [_ser(x) for x in obj]
                if isinstance(obj, dict):
                    return {k: _ser(v) for k, v in obj.items()}
                return obj

            all_mtrees = [mt for mts in mtrees_by_dd.values() for mt in mts]
            return {
                "instance_id": self.instance_id,
                "audited_at": now_dt.isoformat(),
                "mtrees_scanned": len(all_mtrees),
                "compression_anomalies_count": len(comp_anomalies),
                "policy_mismatches_count": sum(1 for f in findings if f.category == "POLICY_MISMATCH"),
                "stalled_cleanups_count": sum(1 for f in findings if f.category == "MATCH_CLEANUP_STALLED"),
                "total_blocked_gib": round(sum(f.reclaimable_or_blocked_gib for f in findings), 1),
                "mtrees": [_ser(mt) for mt in all_mtrees],
                "compression_anomalies": [_ser(a) for a in comp_anomalies],
                "immutability_findings": [_ser(f) for f in findings],
            }

    def resolve_immutability(
        self,
        finding_id: str | None = None,
        resolve_all: bool = False,
        apply: bool = False,
        strategy_override: str | None = None,
        mock: bool | None = None,
    ) -> dict[str, Any]:
        """Preview (dry-run) or execute safe resolution for one or all Immutability/Stalled Cleanup findings."""
        from smartworker.engines.immutability_engine import (
            audit_compression_consistency,
            audit_immutability_and_cleanup,
            collect_mtree_telemetry,
            resolve_all_immutability_findings,
            resolve_immutability_finding,
        )

        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        now_dt = datetime.now(timezone.utc)

        with self._lock:
            nw, dd_adapters = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            dd_statuses = [dd.get_status() for dd in dd_adapters]
            dd_adapters_by_name = {s.name: a for s, a in zip(dd_statuses, dd_adapters)}
            mtrees_by_dd = collect_mtree_telemetry(dd_statuses, dd_adapters_by_name)
            workflows = nw.list_workflow_trees()
            schedules = nw.list_workflow_schedules()
            stale_savesets = nw.list_stale_savesets()
            full_savesets = nw.list_recent_full_savesets(since=now_dt - timedelta(days=45))

            findings = audit_immutability_and_cleanup(
                dd_statuses=dd_statuses,
                mtrees_by_dd=mtrees_by_dd,
                workflows=workflows,
                schedules=schedules,
                stale_savesets=stale_savesets,
                cfg=cfg.immutability_audit,
                now=now_dt,
            )

            if resolve_all:
                results = resolve_all_immutability_findings(
                    findings=findings,
                    nw=nw,
                    dd_adapters_by_name=dd_adapters_by_name,
                    workflows=workflows,
                    schedules=schedules,
                    stale_savesets=stale_savesets,
                    cfg=cfg.immutability_audit,
                    now=now_dt,
                    apply=apply,
                )
            else:
                target = next((f for f in findings if f.finding_id == finding_id), None)
                if target is None:
                    raise KeyError(
                        f"Immutability finding '{finding_id}' not found (may already be resolved)."
                    )
                results = [
                    resolve_immutability_finding(
                        finding=target,
                        nw=nw,
                        dd_adapters_by_name=dd_adapters_by_name,
                        workflows=workflows,
                        schedules=schedules,
                        stale_savesets=stale_savesets,
                        cfg=cfg.immutability_audit,
                        now=now_dt,
                        apply=apply,
                        strategy_override=strategy_override,
                    )
                ]

            if apply and results:
                store = self._open_store(cfg.db_path)
                try:
                    store.record_immutability_resolutions(now_dt, results)
                finally:
                    store.close()

            # Re-audit post-resolution so caller immediately sees remaining findings!
            post_dd_statuses = [dd.get_status() for dd in dd_adapters]
            post_mtrees_by_dd = collect_mtree_telemetry(post_dd_statuses, dd_adapters_by_name)
            post_workflows = nw.list_workflow_trees()
            post_schedules = nw.list_workflow_schedules()
            post_stale = nw.list_stale_savesets()
            post_comp = audit_compression_consistency(
                dd_statuses=post_dd_statuses,
                mtrees_by_dd=post_mtrees_by_dd,
                savesets=full_savesets,
                workflows=post_workflows,
                cfg=cfg.immutability_audit,
            )
            post_findings = audit_immutability_and_cleanup(
                dd_statuses=post_dd_statuses,
                mtrees_by_dd=post_mtrees_by_dd,
                workflows=post_workflows,
                schedules=post_schedules,
                stale_savesets=post_stale,
                cfg=cfg.immutability_audit,
                now=now_dt,
            )

            def _ser(obj: Any) -> Any:
                if isinstance(obj, datetime):
                    return obj.isoformat()
                if hasattr(obj, "__dataclass_fields__"):
                    return {k: _ser(getattr(obj, k)) for k in obj.__dataclass_fields__}
                if isinstance(obj, list):
                    return [_ser(x) for x in obj]
                if isinstance(obj, dict):
                    return {k: _ser(v) for k, v in obj.items()}
                return obj

            return {
                "instance_id": self.instance_id,
                "mode": "apply" if apply else "dry_run",
                "resolved_count": len(results),
                "all_ok": all(r.ok for r in results),
                "resolutions": [_ser(r) for r in results],
                "post_audit": {
                    "compression_anomalies_count": len(post_comp),
                    "policy_mismatches_count": sum(1 for f in post_findings if f.category == "POLICY_MISMATCH"),
                    "stalled_cleanups_count": sum(1 for f in post_findings if f.category == "MATCH_CLEANUP_STALLED"),
                    "compression_anomalies": [_ser(a) for a in post_comp],
                    "immutability_findings": [_ser(f) for f in post_findings],
                },
            }

    def execute_cli_command(
        self,
        command_id: str,
        args: str,
        caller_role: str,
        mock: bool | None = None,
    ) -> dict[str, Any]:
        """Run a role-gated Direct NetWorker / Data Domain CLI wrapper command."""
        from smartworker.cli_wrapper import execute_wrapped_cli

        use_mock = self.default_mock if mock is None else mock
        with self._lock:
            res = execute_wrapped_cli(
                command_id=command_id,
                args_str=args,
                caller_role=caller_role,
                cfg=self.base_config,
                mock=use_mock,
                mock_env=self.mock_env if use_mock else None,
            )
            res["instance_id"] = self.instance_id
            return res

    def update_alert_config(self, updates: dict[str, Any]) -> dict[str, Any]:
        """Update email alert SMTP & recipient settings for this instance."""
        with self._lock:
            a = self.base_config.alerts
            for key in (
                "enabled",
                "smtp_host",
                "smtp_port",
                "use_starttls",
                "use_ssl",
                "smtp_username",
                "from_addr",
                "to_addrs",
                "subject_prefix",
                "daily_once",
                "daily_digest_hour_utc",
                "only_send_on_genuine_failures",
                "suppress_false_positives",
                "include_critical_incidents",
                "include_critical_schedule_gaps",
            ):
                if key in updates and updates[key] is not None:
                    setattr(a, key, updates[key])
            return asdict(a)

    def evaluate_and_send_alert(
        self,
        dry_run: bool = True,
        force: bool = False,
        to_addrs_override: list[str] | None = None,
        mock: bool | None = None,
        smtp_password_override: str | None = None,
    ) -> dict[str, Any]:
        """Run a quick read-only check and build/send a genuine-failure daily email alert."""
        from smartworker.notifications import build_alert_evaluation, send_email_alert

        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        if to_addrs_override is not None:
            cfg.alerts.to_addrs = list(to_addrs_override)
        now_dt = datetime.now(timezone.utc)

        with self._lock:
            nw, dd_adapters = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            store = self._open_store(cfg.db_path)
            try:
                orch = SmartWorkerOrchestrator(cfg=cfg, store=store, nw=nw, dd_adapters=dd_adapters)
                report = orch.run(apply=False, force=True, now=now_dt)
                already_sent = store.was_alert_sent_on_date(now_dt.strftime("%Y-%m-%d"))
                ev = build_alert_evaluation(
                    report=report,
                    cfg=cfg.alerts,
                    instance_id=self.instance_id,
                    already_sent_today=already_sent,
                    force=force,
                )
                smtp_pwd = (
                    smtp_password_override
                    if smtp_password_override is not None
                    else cfg.resolve_password(cfg.alerts.smtp_password_env)
                )
                ev = send_email_alert(ev, cfg.alerts, smtp_password=smtp_pwd, dry_run=dry_run)
                if not dry_run:
                    store.record_alert_history(
                        sent_at=now_dt,
                        run_id=report.run_id,
                        subject=ev.subject,
                        recipients=ev.recipients,
                        genuine_failures=ev.genuine_failures_count,
                        suppressed_fp=ev.suppressed_false_positives_count,
                        sent=ev.sent,
                        send_ok=ev.send_ok,
                        message=ev.send_message,
                    )
                return {
                    "instance_id": self.instance_id,
                    "run_id": report.run_id,
                    "dry_run": dry_run,
                    "already_sent_today": already_sent,
                    "evaluation": asdict(ev),
                }
            finally:
                store.close()

    def get_policy_trends(
        self,
        days: int | None = None,
        mock: bool | None = None,
    ) -> dict[str, Any]:
        """Compute 14-day (2-week) policy backup size trends and 4-quadrant backup verifications."""
        from smartworker.engines.verification_engine import compute_policy_trends, verify_backup_outcomes

        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        trend_days = max(1, min(90, int(days if days is not None else cfg.monitoring.trend_window_days)))
        now_dt = datetime.now(timezone.utc)

        with self._lock:
            nw, dd_adapters = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            schedules = nw.list_workflow_schedules()
            all_savesets = nw.list_recent_savesets_all_levels(since=now_dt - timedelta(days=trend_days))
            if not all_savesets:
                all_savesets = nw.list_recent_full_savesets(since=now_dt - timedelta(days=trend_days))
            trends = compute_policy_trends(
                savesets=all_savesets,
                schedules=schedules,
                days=trend_days,
                now=now_dt,
                default_comp_ratio=cfg.steering.cold_start_local_comp_ratio,
            )

            outcomes = nw.list_recent_backup_outcomes(
                since=now_dt - timedelta(hours=cfg.monitoring.verification_lookback_hours)
            )
            verifications = verify_backup_outcomes(nw, outcomes, now=now_dt) if outcomes else []
            dd_statuses = [dd.get_status() for dd in dd_adapters]

            total_window_logical = round(sum(t.total_window_logical_gib for t in trends), 2)
            total_window_post = round(sum(t.total_window_post_comp_gib for t in trends), 2)
            total_latest_day = round(sum(t.latest_day_logical_gib for t in trends), 2)

            return {
                "instance_id": self.instance_id,
                "display_name": self.display_name,
                "generated_at": now_dt.isoformat(),
                "days_window": trend_days,
                "policies_count": len(trends),
                "total_schedules": sum(1 for s in schedules if s.enabled),
                "total_window_logical_gib": total_window_logical,
                "total_window_post_comp_gib": total_window_post,
                "latest_day_logical_gib": total_latest_day,
                "dd_summary": [
                    {
                        "name": d.name,
                        "used_pct": round(d.used_pct, 1),
                        "used_gib": round(d.used_gib, 1),
                        "total_gib": round(d.total_gib, 1),
                        "status": d.status,
                    }
                    for d in dd_statuses
                ],
                "policy_trends": [asdict(t) for t in trends],
                "backup_verifications": [
                    {
                        **asdict(v),
                        "latest_file_timestamp": v.latest_file_timestamp.isoformat() if v.latest_file_timestamp else None,
                        "backup_timestamp": v.backup_timestamp.isoformat(),
                    }
                    for v in verifications
                ],
                "verification_counts": {
                    "total": len(verifications),
                    "confirmed_success": sum(1 for v in verifications if v.verdict == "CONFIRMED_SUCCESS"),
                    "warn_success_no_file": sum(1 for v in verifications if v.verdict == "WARN_SUCCESS_NO_FILE"),
                    "warn_fail_but_file_exists": sum(1 for v in verifications if v.verdict == "WARN_FAIL_BUT_FILE_EXISTS"),
                    "confirmed_issue": sum(1 for v in verifications if v.verdict == "CONFIRMED_ISSUE"),
                },
            }

    def update_syslog_config(self, updates: dict[str, Any]) -> dict[str, Any]:
        """Update RFC 5424 syslog forwarding settings (including toggling enabled on/off)."""
        with self._lock:
            s = self.base_config.syslog
            for key in (
                "enabled",
                "host",
                "port",
                "protocol",
                "tcp_framing",
                "facility",
                "app_name",
                "enterprise_id",
                "verify_ssl",
                "min_severity",
            ):
                if key in updates and updates[key] is not None:
                    setattr(s, key, updates[key])
            return asdict(s)

    def test_syslog(
        self,
        dry_run: bool = False,
        message: str | None = None,
        severity: str = "info",
    ) -> dict[str, Any]:
        """Format and optionally emit a test RFC 5424 syslog message."""
        from smartworker.syslog_emitter import SyslogEmitter

        with self._lock:
            emitter = SyslogEmitter(self.base_config.syslog)
            msg = message or f"SmartWorker RFC 5424 syslog connectivity test from instance '{self.instance_id}'"
            res = emitter.emit(
                message=msg,
                severity=severity,
                msgid="SYSLOG_TEST",
                structured_data={
                    "instance": self.instance_id,
                    "protocol": self.base_config.syslog.protocol,
                    "enabled": str(self.base_config.syslog.enabled).lower(),
                },
                dry_run=dry_run,
                force=True,
            )
            res["instance_id"] = self.instance_id
            res["syslog_config"] = asdict(self.base_config.syslog)
            return res

    def update_monitoring_config(self, updates: dict[str, Any]) -> dict[str, Any]:
        """Update startup login and periodic monitoring poller settings."""
        with self._lock:
            m = self.base_config.monitoring
            for key in (
                "enabled",
                "login_on_startup",
                "poll_interval_minutes",
                "trend_window_days",
                "verify_backup_files",
                "verification_lookback_hours",
                "emit_syslog_on_poll",
                "send_daily_email_on_poll",
            ):
                if key in updates and updates[key] is not None:
                    setattr(m, key, updates[key])
            return self.get_monitoring_status()

    def get_monitoring_status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "instance_id": self.instance_id,
                "config": asdict(self.base_config.monitoring),
                "state": {
                    "last_login_verified_at": self.last_login_verified_at.isoformat() if self.last_login_verified_at else None,
                    "last_login_ok": self.last_login_ok,
                    "last_login_message": self.last_login_message,
                    "last_poll_at": self.last_poll_at.isoformat() if self.last_poll_at else None,
                    "poll_count": self.poll_count,
                    "last_poll_status": self.last_poll_status,
                },
            }

    def poll_monitoring_once(
        self,
        mock: bool | None = None,
        smtp_password_override: str | None = None,
    ) -> dict[str, Any]:
        """Authenticate (login) to NetWorker at least once and poll monitoring telemetry & file verification."""
        use_mock = self.default_mock if mock is None else mock
        cfg = copy.deepcopy(self.base_config)
        now_dt = datetime.now(timezone.utc)

        with self._lock:
            nw, _dds = build_adapters(
                cfg, mock=use_mock, mock_env=self.mock_env if use_mock else None
            )
            try:
                login_ok, login_msg = nw.verify_login()
            except Exception as exc:
                login_ok, login_msg = False, f"Login verification failed: {exc}"

            self.last_login_verified_at = now_dt
            self.last_login_ok = login_ok
            self.last_login_message = login_msg

            if not login_ok:
                self.last_poll_at = now_dt
                self.last_poll_monotonic = time.monotonic()
                self.poll_count += 1
                self.last_poll_status = "login_failed"
                return {
                    "instance_id": self.instance_id,
                    "login_ok": False,
                    "login_message": login_msg,
                    "polled_at": now_dt.isoformat(),
                    "poll_count": self.poll_count,
                    "run_id": None,
                }

            report_dict = self.execute_run(apply=False, force=True, mock=use_mock)
            email_result: dict[str, Any] | None = None
            if cfg.monitoring.send_daily_email_on_poll and cfg.alerts.enabled:
                try:
                    email_result = self.evaluate_and_send_alert(
                        dry_run=False,
                        force=False,
                        mock=use_mock,
                        smtp_password_override=smtp_password_override,
                    )
                except Exception as exc:
                    email_result = {"error": str(exc)}

            self.last_poll_at = now_dt
            self.last_poll_monotonic = time.monotonic()
            self.poll_count += 1
            self.last_poll_status = "ok"

            verifs = report_dict.get("backup_verifications", []) or []
            return {
                "instance_id": self.instance_id,
                "login_ok": True,
                "login_message": login_msg,
                "polled_at": now_dt.isoformat(),
                "poll_count": self.poll_count,
                "run_id": report_dict.get("run_id"),
                "policies_trended": len(report_dict.get("policy_trends", []) or []),
                "verifications_total": len(verifs),
                "verifications_confirmed_issue": sum(1 for v in verifs if v.get("verdict") == "CONFIRMED_ISSUE"),
                "verifications_warnings": sum(1 for v in verifs if v.get("severity") == "WARNING"),
                "syslog_enabled": cfg.syslog.enabled,
                "email_evaluated": email_result is not None,
                "monitoring_status": self.get_monitoring_status(),
            }

    def get_state_snapshot(self, limit: int = 20) -> dict[str, Any]:
        with self._lock:
            try:
                store = self._open_store()
            except sqlite3.DatabaseError:
                self.perform_self_check()
                store = self._open_store()
            try:
                self.metrics.update_store_gauges(store)
                return {
                    "instance_id": self.instance_id,
                    "instance_name": self.display_name,
                    "db_backend": store.backend,
                    "db_path": redact_dsn(self.base_config.db_path),
                    "recent_runs": store.list_recent_runs(limit=limit),
                    "workflows": store.list_workflow_states(),
                    "pending_reclaims": store.list_pending_reclaims(status="pending"),
                    "drift_events": store.list_recent_drift_events(limit=limit),
                    "incidents": store.list_recent_incidents(limit=limit),
                    "schedule_conflicts": store.list_recent_schedule_conflicts(limit=limit),
                    "schedule_gaps": store.list_recent_schedule_gaps(limit=limit),
                    "schedule_changes": store.list_recent_schedule_changes(limit=limit),
                    "alert_history": store.list_recent_alerts(limit=limit),
                }
            finally:
                store.close()

    def get_run_by_id(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            store = self._open_store()
            try:
                return store.get_run_report(run_id)
            finally:
                store.close()

    def get_sanitized_config(self) -> dict[str, Any]:
        cfg = self.base_config
        return {
            "instance_id": self.instance_id,
            "display_name": self.display_name,
            "version": __version__,
            "config_path": self.config_path,
            "db_backend": "postgresql" if is_postgres_dsn(cfg.db_path) else "sqlite",
            "db_path": redact_dsn(cfg.db_path),
            "pg_schema": self.pg_schema,
            "default_mock": self.default_mock,
            "mock_scenario": self.mock_env.scenario if self.default_mock else None,
            "require_quiet_window": cfg.require_quiet_window,
            "networker": {
                "backend": cfg.networker.backend,
                "host": cfg.networker.host,
                "rest_port": cfg.networker.rest_port,
                "username": cfg.networker.username,
                "password_env": cfg.networker.password_env,
                "cli_via_ssh": cfg.networker.cli_via_ssh,
            },
            "data_domains": [
                {
                    "name": d.name,
                    "host": d.host,
                    "backend": d.backend,
                    "rest_port": d.rest_port,
                    "default_pool": d.default_pool,
                }
                for d in cfg.data_domains
            ],
            "steering": asdict(cfg.steering),
            "growth": asdict(cfg.growth),
            "retry": asdict(cfg.retry),
            "cleanup": asdict(cfg.cleanup),
            "cloud_tier": asdict(cfg.cloud_tier),
            "incidents": asdict(cfg.incidents),
            "schedule_audit": asdict(cfg.schedule_audit),
            "alerts": asdict(cfg.alerts),
            "syslog": asdict(cfg.syslog),
            "monitoring": asdict(cfg.monitoring),
            "retry_rules_count": len(cfg.retry_rules),
        }

    def summary_dict(self) -> dict[str, Any]:
        snap = self.metrics.snapshot_json()
        last_sc = snap["last_self_check"] or {}
        wd = snap["watchdog"]
        g = snap["gauges"]
        return {
            "instance_id": self.instance_id,
            "display_name": self.display_name,
            "db_backend": "postgresql" if is_postgres_dsn(self.base_config.db_path) else "sqlite",
            "db_path": redact_dsn(self.base_config.db_path),
            "pg_schema": self.pg_schema,
            "default_mock": self.default_mock,
            "mock_scenario": self.mock_env.scenario if self.default_mock else None,
            "networker_host": self.base_config.networker.host,
            "dd_count": len(self.mock_env.data_domains) if self.default_mock else len(self.base_config.data_domains),
            "health_status": last_sc.get("status", "healthy" if snap["sqlite_integrity_ok"] else "unhealthy"),
            "sqlite_ok": snap["sqlite_integrity_ok"],
            "db_recoveries_total": snap["db_recoveries_total"],
            "run_hung": wd["run_hung"],
            "last_run_at": wd["last_run_at"],
            "incidents_critical": g["incidents_critical_active"],
            "incidents_warning": g["incidents_warning_active"],
            "networker_restart_suggested": g["networker_restart_suggested"],
            "schedule_conflicts": g["schedule_conflicts_active"],
            "schedule_gaps_critical": g["schedule_gaps_critical_active"],
            "verifications_confirmed_issue": g["verifications_confirmed_issue_active"],
            "verifications_warning": g["verifications_warning_active"],
            "syslog_enabled": self.base_config.syslog.enabled,
            "last_login_ok": self.last_login_ok,
            "last_login_verified_at": self.last_login_verified_at.isoformat() if self.last_login_verified_at else None,
            "poll_count": self.poll_count,
        }


def _inject_instance_label(prom_text: str, instance_id: str) -> str:
    """Attach `instance="<instance_id>"` label to every metric sample line in Prometheus output."""
    out: list[str] = []
    for line in prom_text.splitlines():
        if not line or line.startswith("#"):
            continue
        # Metric line: `metric_name{k="v"} val` OR `metric_name val`
        parts = line.split(" ", 1)
        if len(parts) != 2:
            continue
        metric_part, val_part = parts
        if "{" in metric_part and metric_part.endswith("}"):
            name, labels = metric_part.split("{", 1)
            labeled = f'{name}{{instance="{instance_id}",{labels}'
        else:
            labeled = f'{metric_part}{{instance="{instance_id}"}}'
        out.append(f"{labeled} {val_part}")
    return "\n".join(out)


class InstanceManager:
    """Registry managing 1..N isolated NetWorker instances with background self-health monitoring."""

    def __init__(
        self,
        data_dir: str | Path = ".",
        self_check_interval_sec: float = 60.0,
        max_run_duration_sec: float = 900.0,
        db_url: str | None = None,
        auth_store: Any | None = None,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.self_check_interval_sec = self_check_interval_sec
        self.max_run_duration_sec = max_run_duration_sec
        self.db_url = db_url if (db_url and is_postgres_dsn(db_url)) else None
        self.auth_store = auth_store
        self._lock = threading.RLock()
        self._instances: dict[str, InstanceContext] = {}
        self.default_instance_id: str = ""
        self._stop_event = threading.Event()
        self._monitor_thread: threading.Thread | None = None

    def _persist_instance_to_shared_store(self, ctx: InstanceContext) -> None:
        if self.auth_store is None:
            return
        try:
            cfg = ctx.base_config
            payload = {
                "networker_host": cfg.networker.host,
                "networker_backend": cfg.networker.backend,
                "data_domains": [
                    {
                        "name": d.name,
                        "host": d.host,
                        "backend": d.backend,
                        "default_pool": d.default_pool,
                    }
                    for d in cfg.data_domains
                ],
                "source_high_water_pct": cfg.steering.source_high_water_pct,
                "target_eligible_max_pct": cfg.steering.target_eligible_max_pct,
                "target_max_after_move_pct": cfg.steering.target_max_after_move_pct,
            }
            self.auth_store.upsert_managed_instance(
                instance_id=ctx.instance_id,
                display_name=ctx.display_name,
                config_dict=payload,
                default_mock=ctx.default_mock,
                mock_scenario=ctx.mock_env.scenario if ctx.default_mock else "default",
            )
        except Exception as exc:
            log.warning("Could not persist instance '%s' to shared DB registry: %s", ctx.instance_id, exc)

    def restore_persisted_instances(self) -> int:
        """Restore previously registered NetWorker instances from shared DB (enables stateless HA replicas)."""
        if self.auth_store is None:
            return 0
        try:
            rows = self.auth_store.list_managed_instances()
        except Exception as exc:
            log.warning("Failed to read persisted instances from shared DB: %s", exc)
            return 0
        restored = 0
        for row in rows:
            iid = row["instance_id"]
            if iid in self._instances:
                continue
            cfg_meta = row.get("config") or {}
            resolved_db = self.db_url or str(self.data_dir / "instances" / iid / "smartworker.db")
            is_mock = bool(row.get("default_mock", True))
            cfg = SmartWorkerConfig(
                db_path=resolved_db,
                networker=NetWorkerConfig(
                    backend="mock" if is_mock else cfg_meta.get("networker_backend", "auto"),
                    host=cfg_meta.get("networker_host", "localhost"),
                ),
            )
            if "source_high_water_pct" in cfg_meta:
                cfg.steering.source_high_water_pct = float(cfg_meta["source_high_water_pct"])
            if "target_eligible_max_pct" in cfg_meta:
                cfg.steering.target_eligible_max_pct = float(cfg_meta["target_eligible_max_pct"])
            if "target_max_after_move_pct" in cfg_meta:
                cfg.steering.target_max_after_move_pct = float(cfg_meta["target_max_after_move_pct"])
            for dd in cfg_meta.get("data_domains") or []:
                node = DataDomainNodeConfig(
                    name=dd["name"],
                    host=dd.get("host", f"{dd['name']}.corp.local"),
                    backend=dd.get("backend", "auto"),
                    default_pool=dd.get("default_pool", ""),
                )
                cfg.data_domains.append(node)
                if node.default_pool:
                    cfg.steering.pool_map_by_dd[node.name] = node.default_pool
            ctx = InstanceContext(
                instance_id=iid,
                display_name=row.get("display_name") or iid,
                base_config=cfg,
                default_mock=is_mock,
                mock_scenario=row.get("mock_scenario", "default"),
                max_run_duration_sec=self.max_run_duration_sec,
            )
            self.register(ctx, persist=False)
            restored += 1
        return restored

    def register(
        self, ctx: InstanceContext, make_default: bool = False, persist: bool = True
    ) -> InstanceContext:
        with self._lock:
            self._instances[ctx.instance_id] = ctx
            if make_default or not self.default_instance_id:
                self.default_instance_id = ctx.instance_id
            if persist and self.db_url:
                self._persist_instance_to_shared_store(ctx)
            return ctx

    def get(self, instance_id: str | None = None) -> InstanceContext:
        with self._lock:
            if not self._instances:
                raise KeyError(
                    "No NetWorker instance configured yet. Add an instance in the UI or mount .toml files into /config/instances."
                )
            key = instance_id or self.default_instance_id
            if key not in self._instances:
                raise KeyError(f"NetWorker instance '{key}' not found")
            return self._instances[key]

    def list_instances(self) -> list[InstanceContext]:
        with self._lock:
            return list(self._instances.values())

    def remove(self, instance_id: str) -> None:
        with self._lock:
            if instance_id not in self._instances:
                raise KeyError(f"NetWorker instance '{instance_id}' not found")
            if len(self._instances) <= 1:
                raise ValueError("Cannot delete the last remaining NetWorker instance.")
            del self._instances[instance_id]
            if self.default_instance_id == instance_id:
                self.default_instance_id = next(iter(self._instances))
            if self.auth_store is not None:
                try:
                    self.auth_store.delete_managed_instance(instance_id)
                except Exception:
                    pass

    def create_instance(
        self,
        instance_id: str,
        display_name: str,
        mock: bool = False,
        mock_scenario: str = "default",
        networker_host: str = "localhost",
        networker_backend: str = "auto",
        data_domains: list[dict[str, Any]] | None = None,
        db_path: str | None = None,
        source_high_water_pct: float = 85.0,
        target_eligible_max_pct: float = 70.0,
        target_max_after_move_pct: float = 80.0,
    ) -> InstanceContext:
        iid = validate_instance_id(instance_id)
        with self._lock:
            if iid in self._instances:
                raise ValueError(f"Instance '{iid}' already exists.")

            resolved_db = db_path or self.db_url or str(self.data_dir / "instances" / iid / "smartworker.db")
            cfg = SmartWorkerConfig(
                db_path=resolved_db,
                networker=NetWorkerConfig(
                    backend="mock" if mock else networker_backend,
                    host=networker_host,
                ),
            )
            cfg.steering.source_high_water_pct = source_high_water_pct
            cfg.steering.target_eligible_max_pct = target_eligible_max_pct
            cfg.steering.target_max_after_move_pct = target_max_after_move_pct

            for dd in data_domains or []:
                node = DataDomainNodeConfig(
                    name=dd["name"],
                    host=dd.get("host", f"{dd['name']}.corp.local"),
                    backend=dd.get("backend", "auto"),
                    default_pool=dd.get("default_pool", ""),
                )
                cfg.data_domains.append(node)
                if node.default_pool:
                    cfg.steering.pool_map_by_dd[node.name] = node.default_pool

            ctx = InstanceContext(
                instance_id=iid,
                display_name=display_name or iid,
                base_config=cfg,
                default_mock=mock,
                mock_scenario=mock_scenario,
                max_run_duration_sec=self.max_run_duration_sec,
            )
            self.register(ctx, persist=True)
            self._persist_instance_to_shared_store(ctx)
            ctx.perform_self_check()
            self._persist_dynamic_registry()
            return ctx

    def load_instances_dir(self, instances_dir: str | Path) -> int:
        """Load one NetWorker instance per `.toml` file found in `instances_dir`."""
        d = Path(instances_dir)
        if not d.exists() or not d.is_dir():
            return 0
        count = 0
        for toml_file in sorted(d.glob("*.toml")):
            iid = validate_instance_id(toml_file.stem)
            cfg = load_config(toml_file)
            # Use shared PostgreSQL cluster if SMARTWORKER_DB_URL is set and TOML left default db_path
            if cfg.db_path == "smartworker.db":
                cfg.db_path = self.db_url or str(self.data_dir / "instances" / iid / "smartworker.db")
            use_mock = cfg.networker.backend.lower() == "mock"
            ctx = InstanceContext(
                instance_id=iid,
                display_name=iid,
                base_config=cfg,
                default_mock=use_mock,
                config_path=str(toml_file),
                max_run_duration_sec=self.max_run_duration_sec,
            )
            self.register(ctx)
            count += 1
        return count

    def _registry_file(self) -> Path | None:
        if str(self.data_dir) == ":memory:" or self.db_url:
            return None
        return self.data_dir / "instances_registry.json"

    def _persist_dynamic_registry(self) -> None:
        reg_path = self._registry_file()
        if reg_path is None:
            return
        try:
            reg_path.parent.mkdir(parents=True, exist_ok=True)
            entries = [
                {
                    "instance_id": c.instance_id,
                    "display_name": c.display_name,
                    "db_path": redact_dsn(c.base_config.db_path),
                    "default_mock": c.default_mock,
                    "mock_scenario": c.mock_env.scenario if c.default_mock else "default",
                    "networker_host": c.base_config.networker.host,
                    "networker_backend": c.base_config.networker.backend,
                    "config_path": c.config_path,
                }
                for c in self.list_instances()
            ]
            reg_path.write_text(json.dumps({"instances": entries}, indent=2), encoding="utf-8")
        except OSError as exc:
            log.warning("Could not persist instances_registry.json: %s", exc)

    def _poll_with_distributed_lock(self, ctx: InstanceContext) -> None:
        """Execute a background poll guarded by a PostgreSQL advisory lock when running multi-replica HA."""
        if self.auth_store is not None and getattr(self.auth_store, "is_postgres", False):
            lock_name = f"sw_poll:{ctx.instance_id}"
            with self.auth_store.conn.advisory_lock(lock_name) as acquired:
                if not acquired:
                    log.debug("[%s] Skipping poll — another SmartWorker replica holds advisory lock", ctx.instance_id)
                    return
                ctx.poll_monitoring_once()
        else:
            ctx.poll_monitoring_once()

    def start_background_monitor(self) -> None:
        for ctx in self.list_instances():
            ctx.perform_self_check()
        if self.self_check_interval_sec <= 0:
            return
        self._stop_event.clear()

        def _loop() -> None:
            # Startup login + initial monitoring poll (ensures SmartWorker logs in at least once)
            for ctx in self.list_instances():
                mcfg = ctx.base_config.monitoring
                if mcfg.enabled and mcfg.login_on_startup and ctx.poll_count == 0:
                    try:
                        self._poll_with_distributed_lock(ctx)
                    except Exception as exc:
                        log.error("[%s] Startup login & monitoring poll error: %s", ctx.instance_id, exc)

            while not self._stop_event.wait(self.self_check_interval_sec):
                now_mono = time.monotonic()
                for ctx in self.list_instances():
                    try:
                        ctx.perform_self_check()
                    except Exception as exc:
                        log.error("[%s] Background self-healthcheck error: %s", ctx.instance_id, exc)
                    mcfg = ctx.base_config.monitoring
                    if mcfg.enabled and mcfg.poll_interval_minutes > 0:
                        interval_sec = max(60.0, float(mcfg.poll_interval_minutes) * 60.0)
                        if ctx.last_poll_monotonic == 0.0 or (now_mono - ctx.last_poll_monotonic) >= interval_sec:
                            try:
                                self._poll_with_distributed_lock(ctx)
                            except Exception as exc:
                                log.error("[%s] Periodic monitoring poll error: %s", ctx.instance_id, exc)

        self._monitor_thread = threading.Thread(
            target=_loop, name="smartworker-fleet-self-health", daemon=True
        )
        self._monitor_thread.start()

    def get_fleet_tenant_trends(self, days: int = 14) -> dict[str, Any]:
        """Aggregate 14-day backup schedule size trends across all managed NetWorker tenants/instances."""
        now_dt = datetime.now(timezone.utc)
        days = max(1, min(90, int(days)))
        tenants: list[dict[str, Any]] = []
        fleet_total_logical = 0.0
        fleet_total_post_comp = 0.0
        fleet_latest_day = 0.0
        fleet_confirmed_issues = 0
        fleet_verify_warnings = 0

        for ctx in self.list_instances():
            t = ctx.get_policy_trends(days=days)
            fleet_total_logical += t["total_window_logical_gib"]
            fleet_total_post_comp += t["total_window_post_comp_gib"]
            fleet_latest_day += t["latest_day_logical_gib"]
            vc = t["verification_counts"]
            fleet_confirmed_issues += vc["confirmed_issue"]
            fleet_verify_warnings += vc["warn_success_no_file"] + vc["warn_fail_but_file_exists"]
            tenants.append(
                {
                    "instance_id": ctx.instance_id,
                    "display_name": ctx.display_name,
                    "networker_host": ctx.base_config.networker.host,
                    "policies_count": t["policies_count"],
                    "total_schedules": t["total_schedules"],
                    "latest_day_logical_gib": t["latest_day_logical_gib"],
                    "total_window_logical_gib": t["total_window_logical_gib"],
                    "total_window_post_comp_gib": t["total_window_post_comp_gib"],
                    "verification_counts": vc,
                    "policy_trends": t["policy_trends"],
                    "dd_summary": t["dd_summary"],
                }
            )

        return {
            "generated_at": now_dt.isoformat(),
            "days_window": days,
            "tenant_count": len(tenants),
            "fleet_latest_day_logical_gib": round(fleet_latest_day, 2),
            "fleet_total_window_logical_gib": round(fleet_total_logical, 2),
            "fleet_total_window_post_comp_gib": round(fleet_total_post_comp, 2),
            "fleet_confirmed_issues": fleet_confirmed_issues,
            "fleet_verification_warnings": fleet_verify_warnings,
            "tenants": tenants,
        }

    def stop_background_monitor(self) -> None:
        self._stop_event.set()
        if self._monitor_thread is not None:
            self._monitor_thread.join(timeout=2.0)

    def fleet_health(self) -> tuple[int, dict[str, Any]]:
        """Aggregate health across all managed NetWorker instances (HTTP 503 if any is unhealthy)."""
        instances = self.list_instances()
        if not instances:
            return 200, {
                "status": "awaiting_configuration",
                "version": __version__,
                "db_backend": "postgresql" if self.db_url else "sqlite",
                "default_instance": "",
                "instance_count": 0,
                "db_path": redact_dsn(self.db_url or str(self.data_dir)),
                "default_mock": False,
                "config_loaded": False,
                "sqlite_ok": True,
                "run_hung": False,
                "db_recoveries_total": 0,
                "issues": [],
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "instances": {},
            }

        per_instance: dict[str, Any] = {}
        any_unhealthy = False
        any_degraded = False
        any_recovered = False
        total_recoveries = 0

        for ctx in instances:
            sc = ctx.perform_self_check()
            per_instance[ctx.instance_id] = sc
            total_recoveries += ctx.metrics.db_recoveries_total
            if sc["status"] == "unhealthy":
                any_unhealthy = True
            elif sc["status"] == "degraded":
                any_degraded = True
            elif sc["status"] == "recovered":
                any_recovered = True

        default_ctx = self.get()
        default_sc = per_instance[default_ctx.instance_id]
        if any_unhealthy:
            overall = "unhealthy"
            code = 503
        elif any_degraded:
            overall = "degraded"
            code = 200
        elif any_recovered:
            overall = "recovered"
            code = 200
        else:
            overall = "healthy"
            code = 200

        return code, {
            "status": overall,
            "version": __version__,
            "db_backend": "postgresql" if is_postgres_dsn(default_ctx.base_config.db_path) else "sqlite",
            "default_instance": default_ctx.instance_id,
            "instance_count": len(per_instance),
            # Backwards-compatible top-level keys mirrored from default instance
            "db_path": redact_dsn(default_ctx.base_config.db_path),
            "default_mock": default_ctx.default_mock,
            "config_loaded": bool(default_ctx.config_path),
            "sqlite_ok": all(v["sqlite_ok"] for v in per_instance.values()),
            "run_hung": any(v["run_hung"] for v in per_instance.values()),
            "db_recoveries_total": total_recoveries,
            "issues": [issue for v in per_instance.values() for issue in v.get("issues", [])],
            "checked_at": default_sc["checked_at"],
            "instances": per_instance,
        }

    def render_fleet_prometheus(self) -> str:
        """Render Prometheus metrics across all instances (labeled with `instance=...`) + default compat."""
        instances = self.list_instances()
        if not instances:
            return (
                "# HELP smartworker_managed_instances Total isolated NetWorker instances managed.\n"
                "# TYPE smartworker_managed_instances gauge\n"
                "smartworker_managed_instances 0\n"
            )
        if len(instances) == 1:
            # Single-instance mode: keep clean unlabeled metrics AND add labeled instance info gauge
            single = instances[0]
            base = single.metrics.render_prometheus()
            extra = (
                "# HELP smartworker_managed_instances Total isolated NetWorker instances managed.\n"
                "# TYPE smartworker_managed_instances gauge\n"
                "smartworker_managed_instances 1\n"
                f'smartworker_instance_up{{instance="{single.instance_id}"}} '
                f"{1 if single.metrics.sqlite_integrity_ok else 0}\n"
            )
            return base + extra

        # Multi-instance fleet mode: label EVERY metric with instance="<id>"
        chunks: list[str] = [
            "# HELP smartworker_managed_instances Total isolated NetWorker instances managed.",
            "# TYPE smartworker_managed_instances gauge",
            f"smartworker_managed_instances {len(instances)}",
        ]
        for ctx in instances:
            raw = ctx.metrics.render_prometheus()
            chunks.append(f"# --- Instance: {ctx.instance_id} ({ctx.display_name}) ---")
            chunks.append(_inject_instance_label(raw, ctx.instance_id))
        return "\n".join(chunks) + "\n"
