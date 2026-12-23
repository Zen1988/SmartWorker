"""Main daily SmartWorker pipeline orchestrator."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from smartworker.adapters.base import DataDomainAdapter, NetWorkerAdapter
from smartworker.config import SmartWorkerConfig
from smartworker.db import StateStore
from smartworker.engines.cleanup_engine import evaluate_and_cleanup
from smartworker.engines.cloud_tier_engine import evaluate_and_offload_to_cloud_tier
from smartworker.engines.growth_engine import detect_growth_anomalies
from smartworker.engines.immutability_engine import (
    audit_compression_consistency,
    audit_immutability_and_cleanup,
    collect_mtree_telemetry,
)
from smartworker.engines.incident_engine import detect_incidents, find_stuck_jobs
from smartworker.engines.reconciler import reconcile_state
from smartworker.engines.retry_engine import evaluate_and_retry_jobs
from smartworker.engines.schedule_engine import audit_schedules
from smartworker.engines.steering_engine import evaluate_and_steer
from smartworker.engines.verification_engine import compute_policy_trends, verify_backup_outcomes
from smartworker.models import RunReport, SavesetRecord, WorkflowTree
from smartworker.syslog_emitter import SyslogEmitter


def _enrich_workflow_sizes(
    workflows: list[WorkflowTree],
    savesets: list[SavesetRecord],
    local_comp_ratio: float,
) -> None:
    """Populate missing workflow logical/post-comp sizes from recent full savesets."""
    latest_by_wf_obj: dict[tuple[str, str], SavesetRecord] = {}
    for ss in savesets:
        if not ss.workflow_name or ss.level not in ("full", "synth_full"):
            continue
        key = (ss.workflow_name, ss.object_key)
        prev = latest_by_wf_obj.get(key)
        if prev is None or ss.completed_at > prev.completed_at:
            latest_by_wf_obj[key] = ss

    wf_logical: dict[str, float] = {}
    wf_post_comp: dict[str, float] = {}
    for (wf_name, _obj), ss in latest_by_wf_obj.items():
        wf_logical[wf_name] = wf_logical.get(wf_name, 0.0) + ss.logical_gib
        est_post = ss.post_comp_gib if ss.post_comp_gib is not None else (ss.logical_gib / max(local_comp_ratio, 1.0))
        wf_post_comp[wf_name] = wf_post_comp.get(wf_name, 0.0) + est_post

    for wf in workflows:
        if wf.latest_full_logical_gib <= 0.0 and wf.workflow_name in wf_logical:
            wf.latest_full_logical_gib = wf_logical[wf.workflow_name]
        if wf.current_post_comp_gib <= 0.0 and wf.workflow_name in wf_post_comp:
            wf.current_post_comp_gib = wf_post_comp[wf.workflow_name]


class SmartWorkerOrchestrator:
    """Runs the full daily healthcheck, retry, growth analysis, incident detection, schedule audit, and 3-tier relief pipeline."""

    def __init__(
        self,
        cfg: SmartWorkerConfig,
        store: StateStore,
        nw: NetWorkerAdapter,
        dd_adapters: list[DataDomainAdapter],
    ) -> None:
        self.cfg = cfg
        self.store = store
        self.nw = nw
        self.dd_adapters = dd_adapters

    def run(
        self,
        apply: bool = False,
        force: bool = False,
        now: datetime | None = None,
    ) -> RunReport:
        now_dt = now or datetime.now(timezone.utc)
        mode = "apply" if apply else "dry_run"
        run_id = f"run-{now_dt.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"

        active_job_records = self.nw.list_active_jobs()
        stuck_preview = find_stuck_jobs(active_job_records, self.cfg.incidents.stuck_job_hours, now_dt)
        if active_job_records:
            active_jobs = len(active_job_records)
            healthy_active_jobs = max(0, active_jobs - len(stuck_preview))
        else:
            active_jobs = self.nw.count_active_jobs()
            healthy_active_jobs = active_jobs

        self.store.start_run(run_id=run_id, started_at=now_dt, mode=mode, active_jobs=active_jobs)

        # Only abort for HEALTHY running backups; stuck/zombie jobs must NOT blind incident diagnostics!
        if self.cfg.require_quiet_window and healthy_active_jobs > 0 and not force:
            reason = (
                f"Quiet-window guard: {healthy_active_jobs} active backup job(s) currently running. "
                "Re-run when idle or pass --force."
            )
            completed = datetime.now(timezone.utc)
            self.store.finish_run(run_id, completed, aborted_reason=reason)
            return RunReport(
                run_id=run_id,
                started_at=now_dt,
                completed_at=completed,
                mode=mode,
                active_jobs_detected=active_jobs,
                aborted_reason=reason,
                dd_statuses=[],
                drift_events=[],
                reclaimed_pending_count=0,
                retry_decisions=[],
                growth_anomalies=[],
                steering_evaluations=[],
                dd_projections=[],
            )

        # 1. Pull live telemetry from Data Domains & NetWorker
        dd_statuses = [dd.get_status() for dd in self.dd_adapters]
        dd_adapters_by_name = {status.name: adapter for status, adapter in zip(dd_statuses, self.dd_adapters)}
        devices = self.nw.list_devices()
        workflows = self.nw.list_workflow_trees()
        workflow_schedules = self.nw.list_workflow_schedules()

        retry_since = now_dt - timedelta(hours=self.cfg.retry.retry_lookback_hours)
        failed_jobs = self.nw.list_failed_jobs(since=retry_since)

        saveset_since = now_dt - timedelta(days=max(45, self.cfg.growth.lookback_fulls * 8))
        full_savesets = self.nw.list_recent_full_savesets(since=saveset_since)
        stale_savesets = self.nw.list_stale_savesets()
        cloud_candidates = self.nw.list_cloud_tier_candidates()

        _enrich_workflow_sizes(
            workflows,
            full_savesets,
            local_comp_ratio=self.cfg.steering.cold_start_local_comp_ratio,
        )

        self.store.record_dd_snapshots(run_id, now_dt, dd_statuses)

        # 2. Reconcile live state vs SQLite (admin drift + pending reclaim maturation)
        drift_events, matured_reclaims, active_pending_by_dd = reconcile_state(
            store=self.store,
            run_id=run_id,
            now=now_dt,
            dd_statuses=dd_statuses,
            workflows=workflows,
            apply=apply,
        )

        # 3. Full backup growth anomaly detection + targeted VM/CFI file drill-down
        anomalies = detect_growth_anomalies(
            nw=self.nw,
            store=self.store,
            live_savesets=full_savesets,
            cfg=self.cfg.growth,
            apply=apply,
        )
        if anomalies:
            self.store.record_growth_anomalies(run_id, now_dt, anomalies)

        # 3b. Schedule Conflict, Merge Advisor & Coverage/Retention Gap Scan (runs before retry
        #     so false-positive schedule-conflict failures are cleanly correlated and suppressed!)
        schedule_conflicts, schedule_merges, schedule_gaps = audit_schedules(
            schedules=workflow_schedules,
            failed_jobs=failed_jobs,
            full_savesets=full_savesets,
            cfg=self.cfg.schedule_audit,
            now=now_dt,
        )
        if schedule_conflicts or schedule_gaps:
            self.store.record_schedule_audit(run_id, now_dt, schedule_conflicts, schedule_gaps)

        # 4. Smart failure classification & auto-retry (suppresses false-positive schedule conflicts & holds RO DDs)
        readonly_dd_names = {d.name for d in dd_statuses if d.status == "read_only"} | {
            dev.target_dd for dev in devices if (dev.read_only or dev.service_mode) and dev.target_dd
        }
        retry_decisions = evaluate_and_retry_jobs(
            nw=self.nw,
            store=self.store,
            failed_jobs=failed_jobs,
            cfg=self.cfg.retry,
            rules=self.cfg.retry_rules,
            now=now_dt,
            apply=apply,
            readonly_dds=readonly_dd_names,
            schedule_conflicts=schedule_conflicts,
        )
        if retry_decisions:
            self.store.record_retry_decisions(run_id, mode, now_dt, retry_decisions)

        # 4b. Incident Correlation: detect DD read-only + stuck/zombie jobs + failure storm cascade
        incidents, readonly_devices, stuck_jobs = detect_incidents(
            dd_statuses=dd_statuses,
            devices=devices,
            active_jobs=active_job_records,
            retry_decisions=retry_decisions,
            cfg=self.cfg.incidents,
            now=now_dt,
        )
        if incidents:
            self.store.record_incidents(run_id, now_dt, incidents)

        # 5. Tier 1 Relief: Stale/Expired/Aborted saveset cleanup + nsrim -X + DD filesys clean
        cleanup_decisions, cleanup_maint, cleanup_reclaim_by_dd = evaluate_and_cleanup(
            nw=self.nw,
            dd_adapters_by_name=dd_adapters_by_name,
            dd_statuses=dd_statuses,
            stale_savesets=stale_savesets,
            cfg=self.cfg.cleanup,
            now=now_dt,
            apply=apply,
        )
        if cleanup_decisions:
            self.store.record_cleanup_decisions(run_id, mode, now_dt, cleanup_decisions)

        # 6. Tier 2 Relief: Move oldest eligible Active Tier objects -> Cloud Tier
        cloud_decisions, cloud_maint, cloud_relief_by_dd, cloud_add_by_dd = evaluate_and_offload_to_cloud_tier(
            nw=self.nw,
            dd_adapters_by_name=dd_adapters_by_name,
            dd_statuses=dd_statuses,
            candidates=cloud_candidates,
            active_pending_reclaim_by_dd=active_pending_by_dd,
            cleanup_reclaim_by_dd=cleanup_reclaim_by_dd,
            cfg=self.cfg.cloud_tier,
            now=now_dt,
            apply=apply,
        )
        if cloud_decisions:
            self.store.record_cloud_tier_decisions(run_id, mode, now_dt, cloud_decisions)

        all_maintenance = cleanup_maint + cloud_maint
        if all_maintenance:
            self.store.record_maintenance_actions(run_id, mode, now_dt, all_maintenance)

        # 7. Tier 3 Relief: Cross-DD workflow steering (only if still >= 85% after Tier 1 + Tier 2!)
        steering_evals, dd_projections, notes = evaluate_and_steer(
            nw=self.nw,
            store=self.store,
            dd_statuses=dd_statuses,
            workflows=workflows,
            active_pending_reclaim_by_dd=active_pending_by_dd,
            anomalies=anomalies,
            cfg=self.cfg.steering,
            now=now_dt,
            apply=apply,
            cleanup_reclaim_by_dd=cleanup_reclaim_by_dd,
            cloud_relief_by_dd=cloud_relief_by_dd,
            cloud_add_by_dd=cloud_add_by_dd,
        )
        if steering_evals:
            self.store.record_steering_decisions(run_id, mode, now_dt, steering_evals)

        # 8. 4-Quadrant Backup File-Size & Timestamp Verification (never trust NW status alone)
        backup_verifications = []
        if self.cfg.monitoring.verify_backup_files:
            verify_since = now_dt - timedelta(hours=self.cfg.monitoring.verification_lookback_hours)
            outcomes = self.nw.list_recent_backup_outcomes(since=verify_since)
            if outcomes:
                backup_verifications = verify_backup_outcomes(self.nw, outcomes, now=now_dt)

        # 9. 14-Day (2-Week) Policy Backup Size Trending
        trend_days = max(1, int(self.cfg.monitoring.trend_window_days))
        trend_since = now_dt - timedelta(days=trend_days)
        all_level_savesets = self.nw.list_recent_savesets_all_levels(since=trend_since)
        policy_trends = compute_policy_trends(
            savesets=all_level_savesets or full_savesets,
            schedules=workflow_schedules,
            days=trend_days,
            now=now_dt,
            default_comp_ratio=self.cfg.steering.cold_start_local_comp_ratio,
        )

        # 10. Compression Consistency (e.g., 1x vs 30x peers) & Immutability (MTree Retention Lock / Stalled Cleanup) Audit
        mtrees_by_dd = collect_mtree_telemetry(dd_statuses, dd_adapters_by_name)
        compression_anomalies = audit_compression_consistency(
            dd_statuses=dd_statuses,
            mtrees_by_dd=mtrees_by_dd,
            savesets=full_savesets,
            workflows=workflows,
            cfg=self.cfg.immutability_audit,
        )
        immutability_findings = audit_immutability_and_cleanup(
            dd_statuses=dd_statuses,
            mtrees_by_dd=mtrees_by_dd,
            workflows=workflows,
            schedules=workflow_schedules,
            stale_savesets=stale_savesets,
            cfg=self.cfg.immutability_audit,
            now=now_dt,
        )
        if compression_anomalies or immutability_findings:
            self.store.record_immutability_audit(
                run_id, now_dt, compression_anomalies, immutability_findings
            )

        completed_at = datetime.now(timezone.utc)
        summary = {
            "mode": mode,
            "drift_events": len(drift_events),
            "matured_reclaims": matured_reclaims,
            "retries_planned_or_run": sum(1 for d in retry_decisions if d.decision == "RETRY"),
            "retries_blocked_cred": sum(1 for d in retry_decisions if d.decision == "BLOCK_CREDENTIAL"),
            "false_positive_schedule_failures": sum(
                1 for d in retry_decisions if d.decision == "FALSE_POSITIVE_SCHEDULE_CONFLICT"
            ),
            "growth_anomalies": len(anomalies),
            "incidents": len(incidents),
            "suggest_networker_restart": any(i.suggest_networker_restart for i in incidents),
            "schedules_scanned": len(workflow_schedules),
            "schedule_conflicts": len(schedule_conflicts),
            "schedule_merge_suggestions": len(schedule_merges),
            "schedule_gaps": len(schedule_gaps),
            "stale_purged": sum(1 for c in cleanup_decisions if c.decision == "PURGE"),
            "cloud_offloaded": sum(1 for c in cloud_decisions if c.decision == "MOVE_TO_CLOUD"),
            "maintenance_actions": len(all_maintenance),
            "steering_selected": sum(1 for e in steering_evals if e.decision == "SELECTED"),
            "steering_skipped": sum(1 for e in steering_evals if e.decision != "SELECTED"),
            "verifications_total": len(backup_verifications),
            "verifications_confirmed_issue": sum(1 for v in backup_verifications if v.verdict == "CONFIRMED_ISSUE"),
            "verifications_warnings": sum(1 for v in backup_verifications if v.severity == "WARNING"),
            "policies_trended": len(policy_trends),
            "compression_anomalies": len(compression_anomalies),
            "immutability_mismatches": sum(1 for f in immutability_findings if f.category == "POLICY_MISMATCH"),
            "immutability_stalled_cleanups": sum(1 for f in immutability_findings if f.category == "MATCH_CLEANUP_STALLED"),
        }
        report = RunReport(
            run_id=run_id,
            started_at=now_dt,
            completed_at=completed_at,
            mode=mode,
            active_jobs_detected=active_jobs,
            aborted_reason=None,
            dd_statuses=dd_statuses,
            drift_events=drift_events,
            reclaimed_pending_count=matured_reclaims,
            retry_decisions=retry_decisions,
            growth_anomalies=anomalies,
            steering_evaluations=steering_evals,
            dd_projections=dd_projections,
            notes=notes,
            cleanup_decisions=cleanup_decisions,
            maintenance_actions=all_maintenance,
            cloud_tier_decisions=cloud_decisions,
            incidents=incidents,
            readonly_devices=readonly_devices,
            stuck_jobs=stuck_jobs,
            schedules_scanned=len(workflow_schedules),
            schedule_conflicts=schedule_conflicts,
            schedule_merge_suggestions=schedule_merges,
            schedule_gaps=schedule_gaps,
            backup_verifications=backup_verifications,
            policy_trends=policy_trends,
            compression_anomalies=compression_anomalies,
            immutability_findings=immutability_findings,
        )
        if self.cfg.syslog.enabled and self.cfg.monitoring.emit_syslog_on_poll:
            try:
                SyslogEmitter(self.cfg.syslog).emit_run_report(
                    report,
                    instance_id=self.cfg.networker.host or "smartworker",
                )
            except Exception:
                pass

        self.store.finish_run(
            run_id,
            completed_at,
            aborted_reason=None,
            summary=summary,
            report=report.to_dict(),
        )
        return report
