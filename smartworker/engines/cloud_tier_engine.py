"""Tier 2 Relief Engine: Deterministic oldest-first Active Tier -> Cloud Tier offload."""

from __future__ import annotations

from datetime import datetime

from smartworker.adapters.base import DataDomainAdapter, NetWorkerAdapter
from smartworker.config import CloudTierConfig
from smartworker.models import (
    CloudTierCandidate,
    CloudTierDecision,
    DataDomainStatus,
    MaintenanceAction,
)


def evaluate_and_offload_to_cloud_tier(
    nw: NetWorkerAdapter,
    dd_adapters_by_name: dict[str, DataDomainAdapter],
    dd_statuses: list[DataDomainStatus],
    candidates: list[CloudTierCandidate],
    active_pending_reclaim_by_dd: dict[str, float],
    cleanup_reclaim_by_dd: dict[str, float],
    cfg: CloudTierConfig,
    now: datetime,
    apply: bool,
) -> tuple[
    list[CloudTierDecision],
    list[MaintenanceAction],
    dict[str, float],
    dict[str, float],
]:
    """Select oldest eligible Active Tier objects to move to Cloud Tier to relieve Active Tier.

    Never offloads recent backups (< min_object_age_days) so recent restores remain fast,
    and respects Cloud Tier ceiling (cloud_max_after_move_pct).

    Returns:
      - decisions: per-saveset MOVE_TO_CLOUD / SKIP_* calculation records
      - maintenance_actions: DD_DATA_MOVEMENT actions when using DD Cloud Tier
      - active_relief_by_dd: Active Tier GiB projected to be freed per DD
      - cloud_add_by_dd: Cloud Tier GiB projected to be added per DD
    """
    active_relief_by_dd: dict[str, float] = {d.name: 0.0 for d in dd_statuses}
    cloud_add_by_dd: dict[str, float] = {d.name: 0.0 for d in dd_statuses}

    if not cfg.enabled:
        return [], [], active_relief_by_dd, cloud_add_by_dd

    decisions: list[CloudTierDecision] = []
    maintenance: list[MaintenanceAction] = []

    for dd in dd_statuses:
        if dd.status != "healthy" or dd.total_gib <= 0:
            continue

        # Effective Active Tier usage AFTER Tier 1 cleanup & existing pending reclaims
        base_reclaim = (
            dd.cleanable_gib
            + active_pending_reclaim_by_dd.get(dd.name, 0.0)
            + cleanup_reclaim_by_dd.get(dd.name, 0.0)
        )
        sim_active_eff_gib = max(0.0, dd.used_gib - base_reclaim)
        sim_active_eff_pct = (sim_active_eff_gib / dd.total_gib) * 100.0

        if sim_active_eff_pct < cfg.trigger_active_pct:
            continue

        # Determine offload mechanism: DD native Cloud Tier (`data-movement`) or NetWorker `nsrstage`
        cloud_pool = cfg.cloud_pool_map_by_dd.get(dd.name, "")
        use_dd_dm = False
        use_nw_stage = False
        if cfg.mode == "dd_data_movement":
            use_dd_dm = dd.cloud_tier_enabled
        elif cfg.mode == "nw_stage":
            use_nw_stage = bool(cloud_pool)
        else:  # auto
            if dd.cloud_tier_enabled:
                use_dd_dm = True
            elif cloud_pool:
                use_nw_stage = True

        dd_candidates = sorted(
            [c for c in candidates if c.target_dd == dd.name],
            key=lambda c: c.created_at,  # OLDEST OBJECTS FIRST!
        )
        if not dd_candidates:
            continue

        cloud_target_label = (
            (dd.cloud_unit_name or f"{dd.name}-cloud-tier")
            if use_dd_dm
            else (cloud_pool or "unconfigured")
        )
        sim_cloud_used_gib = dd.cloud_used_gib
        cloud_total_gib = dd.cloud_total_gib if dd.cloud_tier_enabled else 0.0
        touched_mtrees: set[str] = set()
        moved_any_for_dd = False

        for cand in dd_candidates:
            age_days = max(0, (now - cand.created_at).days)
            relief_gib = cand.estimated_post_comp_gib
            active_before_pct = (sim_active_eff_gib / dd.total_gib) * 100.0
            active_after_gib = max(0.0, sim_active_eff_gib - relief_gib)
            active_after_pct = (active_after_gib / dd.total_gib) * 100.0

            cloud_before_pct = (sim_cloud_used_gib / cloud_total_gib * 100.0) if cloud_total_gib > 0 else 0.0
            cloud_after_gib = sim_cloud_used_gib + relief_gib
            cloud_after_pct = (cloud_after_gib / cloud_total_gib * 100.0) if cloud_total_gib > 0 else 0.0

            def _make(decision: str, reason: str) -> CloudTierDecision:
                return CloudTierDecision(
                    ssid=cand.ssid,
                    cloneid=cand.cloneid,
                    client=cand.client,
                    saveset_name=cand.saveset_name,
                    source_dd=dd.name,
                    cloud_target=cloud_target_label,
                    age_days=age_days,
                    estimated_active_relief_gib=relief_gib,
                    projected_cloud_add_gib=relief_gib,
                    active_pct_before=active_before_pct,
                    active_pct_after=active_after_pct,
                    cloud_pct_before=cloud_before_pct,
                    cloud_pct_after=cloud_after_pct,
                    decision=decision,
                    reason=reason,
                )

            if not (use_dd_dm or use_nw_stage):
                decisions.append(
                    _make(
                        "SKIP_NO_CLOUD_TIER",
                        f"DD '{dd.name}' has no Cloud Tier unit or NetWorker Cloud Tier pool configured.",
                    )
                )
                continue

            if cand.already_on_cloud_tier:
                decisions.append(
                    _make("SKIP_ALREADY_CLOUD", "Saveset is already stored on Cloud Tier.")
                )
                continue

            if active_before_pct <= cfg.target_active_after_offload_pct:
                decisions.append(
                    _make(
                        "SKIP_GOAL_MET",
                        (
                            f"Active Tier effective usage on '{dd.name}' ({active_before_pct:.1f}%) "
                            f"already <= target ({cfg.target_active_after_offload_pct:.1f}%)."
                        ),
                    )
                )
                continue

            if age_days < cfg.min_object_age_days:
                decisions.append(
                    _make(
                        "SKIP_TOO_RECENT",
                        (
                            f"Object age is {age_days}d (< {cfg.min_object_age_days}d minimum); "
                            "keeping on Active Tier for fast restores."
                        ),
                    )
                )
                continue

            if cloud_total_gib > 0 and cloud_after_pct > cfg.cloud_max_after_move_pct:
                decisions.append(
                    _make(
                        "SKIP_CLOUD_CEILING",
                        (
                            f"Moving +{relief_gib:.1f} GiB would push Cloud Tier '{cloud_target_label}' "
                            f"from {cloud_before_pct:.1f}% to {cloud_after_pct:.1f}% "
                            f"(> {cfg.cloud_max_after_move_pct:.1f}% ceiling)."
                        ),
                    )
                )
                continue

            # Eligible oldest object -> MOVE_TO_CLOUD
            dec = _make(
                "MOVE_TO_CLOUD",
                (
                    f"Oldest eligible object (age={age_days}d >= {cfg.min_object_age_days}d): "
                    f"frees ~{relief_gib:.1f} GiB on '{dd.name}' Active Tier "
                    f"({active_before_pct:.1f}% -> {active_after_pct:.1f}%), "
                    f"Cloud Tier '{cloud_target_label}' {cloud_before_pct:.1f}% -> {cloud_after_pct:.1f}%."
                ),
            )
            sim_active_eff_gib = active_after_gib
            sim_cloud_used_gib = cloud_after_gib
            active_relief_by_dd[dd.name] += relief_gib
            cloud_add_by_dd[dd.name] += relief_gib
            moved_any_for_dd = True
            if cand.mtree_name:
                touched_mtrees.add(cand.mtree_name)

            if apply and use_nw_stage:
                ok, msg = nw.stage_saveset_to_cloud(cand, cloud_pool)
                dec.executed = True
                dec.execution_ok = ok
                dec.execution_message = msg

            decisions.append(dec)

        # When using DD native Cloud Tier, trigger `data-movement start` once for this DD
        if moved_any_for_dd and use_dd_dm and not dd.data_movement_running:
            mtree_list = sorted(touched_mtrees) if touched_mtrees else None
            dm_act = MaintenanceAction(
                action_type="DD_DATA_MOVEMENT",
                target=dd.name,
                expected_reclaim_gib=active_relief_by_dd[dd.name],
                reason=(
                    f"Trigger Data Domain Cloud Tier movement (`data-movement start`) on '{dd.name}' "
                    f"to offload ~{active_relief_by_dd[dd.name]:.1f} GiB of oldest objects "
                    f"(>= {cfg.min_object_age_days}d) to '{cloud_target_label}'."
                ),
            )
            if apply and dd.name in dd_adapters_by_name:
                ok, msg = dd_adapters_by_name[dd.name].start_data_movement(mtrees=mtree_list)
                dm_act.executed = True
                dm_act.execution_ok = ok
                dm_act.execution_message = msg
                for d in decisions:
                    if d.source_dd == dd.name and d.decision == "MOVE_TO_CLOUD" and not d.executed:
                        d.executed = True
                        d.execution_ok = ok
                        d.execution_message = msg
            maintenance.append(dm_act)

    return decisions, maintenance, active_relief_by_dd, cloud_add_by_dd
