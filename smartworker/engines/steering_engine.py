"""Deterministic capacity-aware Data Domain steering & what-if simulation engine."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from smartworker.adapters.base import NetWorkerAdapter
from smartworker.config import SteeringConfig
from smartworker.db import StateStore
from smartworker.models import (
    DataDomainProjection,
    DataDomainStatus,
    GrowthAnomaly,
    SteeringCandidateEvaluation,
    WorkflowTree,
)


def _parse_dt(val: str | None) -> datetime | None:
    if not val:
        return None
    dt = datetime.fromisoformat(val)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def estimate_target_footprint_gib(
    wf: WorkflowTree, cfg: SteeringConfig
) -> tuple[float, float, float]:
    """Deterministic cold-start projection of moving a workflow tree to a fresh DD.

    Returns: (initial_full_gib, steady_retention_gib, conservative_total_with_margin_gib)

    Formula:
      initial_full_gib   = latest_full_logical_gib / cold_start_local_comp_ratio
      steady_gib         = initial_full_gib + (daily_incr_logical_gib * retention_days) / steady_state_dedup_ratio
      conservative_total = max(current_post_comp_gib, steady_gib) * projection_safety_margin
    """
    initial_gib = wf.latest_full_logical_gib / max(cfg.cold_start_local_comp_ratio, 0.1)
    incr_gib = (wf.daily_incr_logical_gib * max(wf.retention_days, 1)) / max(
        cfg.steady_state_dedup_ratio, 0.1
    )
    steady_gib = initial_gib + incr_gib
    base_gib = max(wf.current_post_comp_gib, steady_gib)
    total_with_margin = base_gib * max(cfg.projection_safety_margin, 1.0)
    return initial_gib, steady_gib, total_with_margin


def evaluate_and_steer(
    nw: NetWorkerAdapter,
    store: StateStore,
    dd_statuses: list[DataDomainStatus],
    workflows: list[WorkflowTree],
    active_pending_reclaim_by_dd: dict[str, float],
    anomalies: list[GrowthAnomaly],
    cfg: SteeringConfig,
    now: datetime,
    apply: bool,
    cleanup_reclaim_by_dd: dict[str, float] | None = None,
    cloud_relief_by_dd: dict[str, float] | None = None,
    cloud_add_by_dd: dict[str, float] | None = None,
) -> tuple[list[SteeringCandidateEvaluation], list[DataDomainProjection], list[str]]:
    """Run deterministic what-if steering calculations and optionally apply moves."""
    notes: list[str] = []
    evaluations: list[SteeringCandidateEvaluation] = []
    cleanup_map = cleanup_reclaim_by_dd or {}
    cloud_relief_map = cloud_relief_by_dd or {}
    cloud_add_map = cloud_add_by_dd or {}

    # Track simulated DD usage across moves
    sim_used_gib: dict[str, float] = {d.name: d.used_gib for d in dd_statuses}
    sim_inbound_gib: dict[str, float] = {d.name: 0.0 for d in dd_statuses}
    sim_outbound_reclaim_gib: dict[str, float] = {d.name: 0.0 for d in dd_statuses}

    dd_by_name = {d.name: d for d in dd_statuses}

    def effective_used_gib(dd_name: str) -> float:
        d = dd_by_name[dd_name]
        pending = active_pending_reclaim_by_dd.get(dd_name, 0.0) + sim_outbound_reclaim_gib[dd_name]
        tier12_relief = cleanup_map.get(dd_name, 0.0) + cloud_relief_map.get(dd_name, 0.0)
        return max(0.0, sim_used_gib[dd_name] - d.cleanable_gib - pending - tier12_relief)

    def effective_pct(dd_name: str) -> float:
        d = dd_by_name[dd_name]
        return (effective_used_gib(dd_name) / d.total_gib * 100.0) if d.total_gib > 0 else 0.0

    def immediate_pct(dd_name: str) -> float:
        d = dd_by_name[dd_name]
        return (sim_used_gib[dd_name] / d.total_gib * 100.0) if d.total_gib > 0 else 0.0

    # Identify workflows affected by recent abnormal bloat (SIZE_JUMP / NEW_OBJECT)
    anomalous_workflows: set[str] = {
        a.workflow_name
        for a in anomalies
        if a.workflow_name and a.anomaly_type in ("SIZE_JUMP", "NEW_OBJECT")
    }

    # Find overloaded source DDs (effective usage >= source_high_water_pct)
    overloaded_sources = sorted(
        [d for d in dd_statuses if effective_pct(d.name) >= cfg.source_high_water_pct],
        key=lambda d: effective_pct(d.name),
        reverse=True,
    )

    if not overloaded_sources:
        notes.append(
            f"No Data Domain exceeds effective high-water mark ({cfg.source_high_water_pct:.1f}%). No steering required."
        )

    for source in overloaded_sources:
        # Pick healthiest target DD with most headroom that starts <= target_eligible_max_pct
        eligible_targets = sorted(
            [
                d
                for d in dd_statuses
                if d.name != source.name
                and d.status == "healthy"
                and immediate_pct(d.name) <= cfg.target_eligible_max_pct
            ],
            key=lambda d: immediate_pct(d.name),
        )
        if not eligible_targets:
            notes.append(
                f"Source DD '{source.name}' is at {effective_pct(source.name):.1f}% effective "
                f"(>= {cfg.source_high_water_pct:.1f}%), but NO healthy target DD is <= "
                f"{cfg.target_eligible_max_pct:.1f}%."
            )
            continue

        target = eligible_targets[0]
        target_pool = cfg.pool_map_by_dd.get(target.name)
        if not target_pool:
            # Attempt to infer from existing workflows already targeting target.name
            for wf in workflows:
                if wf.target_dd == target.name and wf.pool_name:
                    target_pool = wf.pool_name
                    break

        source_workflows = [wf for wf in workflows if wf.target_dd == source.name]
        # Rank candidates: shortest retention first (fastest DD1 reclaim), then larger relief size
        source_workflows.sort(key=lambda w: (w.retention_days, -w.current_post_comp_gib, w.tree_id))

        for wf in source_workflows:
            init_gib, steady_gib, proj_add_gib = estimate_target_footprint_gib(wf, cfg)
            src_eff_before = effective_pct(source.name)
            tgt_before = immediate_pct(target.name)

            # Projected post-move percentages if we were to move this job
            src_eff_after_gib = max(0.0, effective_used_gib(source.name) - wf.current_post_comp_gib)
            src_eff_after = (src_eff_after_gib / source.total_gib * 100.0) if source.total_gib > 0 else 0.0
            tgt_after_gib = sim_used_gib[target.name] + proj_add_gib
            tgt_after = (tgt_after_gib / target.total_gib * 100.0) if target.total_gib > 0 else 0.0

            def _record(decision: str, reason: str) -> SteeringCandidateEvaluation:
                return SteeringCandidateEvaluation(
                    tree_id=wf.tree_id,
                    policy_name=wf.policy_name,
                    workflow_name=wf.workflow_name,
                    action_name=wf.action_name,
                    source_dd=source.name,
                    target_dd=target.name,
                    target_pool=target_pool,
                    retention_days=wf.retention_days,
                    latest_full_logical_gib=wf.latest_full_logical_gib,
                    daily_incr_logical_gib=wf.daily_incr_logical_gib,
                    current_source_post_comp_gib=wf.current_post_comp_gib,
                    projected_target_initial_gib=init_gib,
                    projected_target_steady_gib=steady_gib,
                    projected_target_add_gib=proj_add_gib,
                    source_effective_pct_before=src_eff_before,
                    source_effective_pct_after=src_eff_after,
                    target_pct_before=tgt_before,
                    target_pct_after=tgt_after,
                    decision=decision,
                    reason=reason,
                )

            # Guard 0: Already reached source target after earlier selections?
            if src_eff_before <= cfg.source_target_after_move_pct:
                evaluations.append(
                    _record(
                        "SKIP_GOAL_MET",
                        (
                            f"Source '{source.name}' projected effective usage ({src_eff_before:.1f}%) "
                            f"already <= goal ({cfg.source_target_after_move_pct:.1f}%)."
                        ),
                    )
                )
                continue

            # Guard 1: Workflow running or explicitly locked
            if wf.is_running:
                evaluations.append(_record("SKIP_RUNNING", "Workflow is currently running; cannot steer safely."))
                continue
            if wf.steering_locked:
                evaluations.append(_record("SKIP_LOCKED", "Workflow is locked against automatic steering."))
                continue

            # Guard 2: Cooldown check (prevent flapping)
            saved_state = store.get_workflow_state(wf.tree_id)
            if saved_state and saved_state.get("last_steered_at"):
                last_steered = _parse_dt(saved_state["last_steered_at"])
                if last_steered is not None and (now - last_steered).days < cfg.cooldown_days:
                    days_ago = (now - last_steered).days
                    evaluations.append(
                        _record(
                            "SKIP_COOLDOWN",
                            f"Moved {days_ago}d ago (cooldown={cfg.cooldown_days}d); skipping to preserve dedup.",
                        )
                    )
                    continue

            # Guard 3: Clone/CCR loop conflict
            if wf.clone_dd == target.name and not cfg.allow_clone_conflict_move:
                evaluations.append(
                    _record(
                        "SKIP_CLONE_CONFLICT",
                        (
                            f"Workflow clones to '{target.name}' (CCR); steering primary backup to "
                            f"'{target.name}' would cause a self-clone conflict."
                        ),
                    )
                )
                continue

            # Guard 4: Recent abnormal bloat guard
            if cfg.skip_anomalous_workflows and wf.workflow_name in anomalous_workflows:
                evaluations.append(
                    _record(
                        "SKIP_ANOMALY_BLOAT",
                        (
                            f"Workflow '{wf.workflow_name}' has an unresolved full-backup size spike; "
                            "skipping move so abnormal/temporary bloat is investigated before copying to target DD."
                        ),
                    )
                )
                continue

            # Guard 5: Target pool must be known
            if not target_pool:
                evaluations.append(
                    _record(
                        "SKIP_NO_TARGET_POOL",
                        f"No NetWorker destination pool mapped for target DD '{target.name}'.",
                    )
                )
                continue

            # Guard 6: Target ceiling ("elephant job" check!)
            if tgt_after > cfg.target_max_after_move_pct:
                evaluations.append(
                    _record(
                        "SKIP_TARGET_CEILING",
                        (
                            f"Moving '{wf.workflow_name}' (+{proj_add_gib:.1f} GiB projected cold-start) "
                            f"would push '{target.name}' from {tgt_before:.1f}% to {tgt_after:.1f}% "
                            f"(exceeds ceiling {cfg.target_max_after_move_pct:.1f}%); skipping to check smaller jobs."
                        ),
                    )
                )
                continue

            # Passed all checks -> SELECT this workflow tree!
            ev = _record(
                "SELECTED",
                (
                    f"Fits safely: '{target.name}' {tgt_before:.1f}% -> {tgt_after:.1f}% "
                    f"(<= {cfg.target_max_after_move_pct:.1f}% ceiling); relieves '{source.name}' "
                    f"effective {src_eff_before:.1f}% -> {src_eff_after:.1f}% after {wf.retention_days}d expiry+clean."
                ),
            )

            # Update running simulation state deterministically
            sim_used_gib[target.name] += proj_add_gib
            sim_inbound_gib[target.name] += proj_add_gib
            sim_outbound_reclaim_gib[source.name] += wf.current_post_comp_gib

            if apply:
                ok, msg = nw.steer_workflow(wf, target_pool, target.name)
                ev.executed = True
                ev.execution_ok = ok
                ev.execution_message = msg
                if ok:
                    wf.pool_name = target_pool
                    wf.target_dd = target.name
                    store.upsert_workflow_state(
                        wf,
                        seen_at=now,
                        steered_at=now,
                        steered_from_dd=source.name,
                    )
                    store.add_pending_reclaim(
                        tree_id=wf.tree_id,
                        source_dd=source.name,
                        target_dd=target.name,
                        moved_at=now,
                        expected_expiry_at=now + timedelta(days=max(wf.retention_days, 1)),
                        expected_reclaim_gib=wf.current_post_comp_gib,
                    )
            evaluations.append(ev)

    # Build final Before vs. Projected After table for all DDs
    projections: list[DataDomainProjection] = []
    for d in dd_statuses:
        existing_pending = active_pending_reclaim_by_dd.get(d.name, 0.0)
        cleanup_reclaim = cleanup_map.get(d.name, 0.0)
        cloud_relief = cloud_relief_map.get(d.name, 0.0)
        cloud_add = cloud_add_map.get(d.name, 0.0)

        eff_before_gib = max(0.0, d.used_gib - d.cleanable_gib - existing_pending)
        eff_before_pct = (eff_before_gib / d.total_gib * 100.0) if d.total_gib > 0 else 0.0

        inbound = sim_inbound_gib[d.name]
        outbound = sim_outbound_reclaim_gib[d.name]

        # Immediate: target absorbs cold-start backups; source still holds old savesets until expiry+clean
        imm_used = d.used_gib + inbound
        imm_pct = (imm_used / d.total_gib * 100.0) if d.total_gib > 0 else 0.0

        # After Tier 1 cleanup + Tier 2 Cloud Tier offload + Tier 3 expiry + DD cleaning completes
        after_reclaim_used = max(
            0.0,
            imm_used - d.cleanable_gib - existing_pending - cleanup_reclaim - cloud_relief - outbound,
        )
        after_reclaim_pct = (after_reclaim_used / d.total_gib * 100.0) if d.total_gib > 0 else 0.0

        cloud_before = d.cloud_used_pct if d.cloud_tier_enabled else None
        cloud_after = (
            ((d.cloud_used_gib + cloud_add) / d.cloud_total_gib * 100.0)
            if (d.cloud_tier_enabled and d.cloud_total_gib > 0)
            else None
        )

        projections.append(
            DataDomainProjection(
                name=d.name,
                total_gib=d.total_gib,
                current_used_gib=d.used_gib,
                current_used_pct=d.used_pct,
                cleanable_gib=d.cleanable_gib,
                existing_pending_reclaim_gib=existing_pending,
                effective_used_gib=eff_before_gib,
                effective_used_pct=eff_before_pct,
                new_inbound_projected_gib=inbound,
                new_outbound_reclaim_gib=outbound,
                projected_immediate_used_gib=imm_used,
                projected_immediate_pct=imm_pct,
                projected_after_reclaim_used_gib=after_reclaim_used,
                projected_after_reclaim_pct=after_reclaim_pct,
                cleanup_reclaim_gib=cleanup_reclaim,
                cloud_offload_relief_gib=cloud_relief,
                cloud_used_pct_before=cloud_before,
                cloud_used_pct_after=cloud_after,
            )
        )

    return evaluations, projections, notes
