"""Tier 1 Relief Engine: Stale/Expired/Aborted saveset cleanup, nsrim -X, and DD filesys clean."""

from __future__ import annotations

from datetime import datetime

from smartworker.adapters.base import DataDomainAdapter, NetWorkerAdapter
from smartworker.config import CleanupConfig
from smartworker.models import (
    CleanupDecision,
    DataDomainStatus,
    MaintenanceAction,
    StaleSaveset,
)


def evaluate_and_cleanup(
    nw: NetWorkerAdapter,
    dd_adapters_by_name: dict[str, DataDomainAdapter],
    dd_statuses: list[DataDomainStatus],
    stale_savesets: list[StaleSaveset],
    cfg: CleanupConfig,
    now: datetime,
    apply: bool,
) -> tuple[list[CleanupDecision], list[MaintenanceAction], dict[str, float]]:
    """Scan stale/expired/aborted savesets, plan/run purges, nsrim -X, and DD filesys clean.

    Returns:
      - cleanup_decisions: per-saveset PURGE / SKIP_* audit decisions
      - maintenance_actions: NSRIM_EXPIRE and DD_FILESYS_CLEAN triggers
      - expected_reclaim_by_dd: estimated Active Tier GiB freed per DD by purged savesets
    """
    if not cfg.enabled:
        return [], [], {d.name: 0.0 for d in dd_statuses}

    decisions: list[CleanupDecision] = []
    maintenance: list[MaintenanceAction] = []
    purged_gib_by_dd: dict[str, float] = {d.name: 0.0 for d in dd_statuses}

    # Sort oldest first so highest-confidence stale items are handled first
    for ss in sorted(stale_savesets, key=lambda s: s.created_at):
        age_hours = max(0.0, (now - ss.created_at).total_seconds() / 3600.0)
        state = ss.state.lower()

        # Check type toggles
        if state in ("expired", "recyclable") and not cfg.purge_expired_recyclable:
            decisions.append(
                CleanupDecision(
                    ssid=ss.ssid,
                    cloneid=ss.cloneid,
                    client=ss.client,
                    saveset_name=ss.saveset_name,
                    target_dd=ss.target_dd,
                    state=state,
                    age_hours=age_hours,
                    estimated_reclaim_gib=ss.estimated_post_comp_gib,
                    decision="SKIP_DISABLED_TYPE",
                    reason="Expired/recyclable auto-purge disabled in config.",
                )
            )
            continue

        if state in ("aborted", "incomplete") and not cfg.purge_aborted_incomplete:
            decisions.append(
                CleanupDecision(
                    ssid=ss.ssid,
                    cloneid=ss.cloneid,
                    client=ss.client,
                    saveset_name=ss.saveset_name,
                    target_dd=ss.target_dd,
                    state=state,
                    age_hours=age_hours,
                    estimated_reclaim_gib=ss.estimated_post_comp_gib,
                    decision="SKIP_DISABLED_TYPE",
                    reason="Aborted/incomplete auto-purge disabled in config.",
                )
            )
            continue

        if state == "suspect" and not cfg.purge_suspect:
            decisions.append(
                CleanupDecision(
                    ssid=ss.ssid,
                    cloneid=ss.cloneid,
                    client=ss.client,
                    saveset_name=ss.saveset_name,
                    target_dd=ss.target_dd,
                    state=state,
                    age_hours=age_hours,
                    estimated_reclaim_gib=ss.estimated_post_comp_gib,
                    decision="SKIP_DISABLED_TYPE",
                    reason="Suspect saveset auto-purge disabled in config.",
                )
            )
            continue

        # Double-safety guard: never delete an unexpired saveset marked expired/recyclable erroneously
        if state in ("expired", "recyclable") and ss.retention_expires_at is not None and ss.retention_expires_at > now:
            decisions.append(
                CleanupDecision(
                    ssid=ss.ssid,
                    cloneid=ss.cloneid,
                    client=ss.client,
                    saveset_name=ss.saveset_name,
                    target_dd=ss.target_dd,
                    state=state,
                    age_hours=age_hours,
                    estimated_reclaim_gib=ss.estimated_post_comp_gib,
                    decision="SKIP_UNEXPIRED",
                    reason=(
                        f"Retention not yet expired (expires {ss.retention_expires_at.isoformat()}); "
                        "refusing to purge valid saveset."
                    ),
                )
            )
            continue

        # Safety grace period for aborted/incomplete/suspect savesets (leave recent ones for ops/retry)
        if state in ("aborted", "incomplete", "suspect") and age_hours < cfg.aborted_grace_hours:
            decisions.append(
                CleanupDecision(
                    ssid=ss.ssid,
                    cloneid=ss.cloneid,
                    client=ss.client,
                    saveset_name=ss.saveset_name,
                    target_dd=ss.target_dd,
                    state=state,
                    age_hours=age_hours,
                    estimated_reclaim_gib=ss.estimated_post_comp_gib,
                    decision="SKIP_GRACE_PERIOD",
                    reason=(
                        f"Stale ({state}) saveset is only {age_hours:.1f}h old "
                        f"(< {cfg.aborted_grace_hours}h grace period); keeping for troubleshooting/retry."
                    ),
                )
            )
            continue

        # Safe to PURGE!
        dec = CleanupDecision(
            ssid=ss.ssid,
            cloneid=ss.cloneid,
            client=ss.client,
            saveset_name=ss.saveset_name,
            target_dd=ss.target_dd,
            state=state,
            age_hours=age_hours,
            estimated_reclaim_gib=ss.estimated_post_comp_gib,
            decision="PURGE",
            reason=(
                f"Stale ({state}) saveset aged {age_hours:.1f}h on {ss.target_dd or ss.pool_name}; "
                f"purging recovers ~{ss.estimated_post_comp_gib:.1f} GiB post-comp."
            ),
        )
        if apply:
            ok, msg = nw.purge_saveset(ss)
            dec.executed = True
            dec.execution_ok = ok
            dec.execution_message = msg
            if ok and ss.target_dd:
                purged_gib_by_dd[ss.target_dd] = purged_gib_by_dd.get(ss.target_dd, 0.0) + ss.estimated_post_comp_gib
        else:
            if ss.target_dd:
                purged_gib_by_dd[ss.target_dd] = purged_gib_by_dd.get(ss.target_dd, 0.0) + ss.estimated_post_comp_gib

        decisions.append(dec)

    total_purged_gib = sum(purged_gib_by_dd.values())
    purged_count = sum(1 for d in decisions if d.decision == "PURGE")

    # 2. Run `nsrim -X` to reconcile media DB deletions with DD Boost storage units
    if purged_count > 0 and cfg.run_nsrim_after_purge:
        act = MaintenanceAction(
            action_type="NSRIM_EXPIRE",
            target="networker",
            expected_reclaim_gib=total_purged_gib,
            reason=(
                f"Reconcile {purged_count} purged stale/expired saveset(s) (~{total_purged_gib:.1f} GiB) "
                "between NetWorker media DB and DD Boost volumes (`nsrim -X`)."
            ),
        )
        if apply:
            ok, msg = nw.run_nsrim_expire()
            act.executed = True
            act.execution_ok = ok
            act.execution_message = msg
        maintenance.append(act)

    # 3. Trigger Data Domain Active Tier `filesys clean start` if cleanable space justifies it
    for dd in dd_statuses:
        if dd.status != "healthy" or dd.clean_running:
            continue
        newly_purged = purged_gib_by_dd.get(dd.name, 0.0)
        projected_cleanable = dd.cleanable_gib + newly_purged
        projected_cleanable_pct = (projected_cleanable / dd.total_gib * 100.0) if dd.total_gib > 0 else 0.0
        days_since_clean = (
            (now - dd.last_clean_at).days if dd.last_clean_at is not None else cfg.dd_clean_min_interval_days + 1
        )

        if (
            projected_cleanable >= cfg.dd_clean_min_cleanable_gib
            or projected_cleanable_pct >= cfg.dd_clean_min_cleanable_pct
        ) and days_since_clean >= cfg.dd_clean_min_interval_days:
            clean_act = MaintenanceAction(
                action_type="DD_FILESYS_CLEAN",
                target=dd.name,
                expected_reclaim_gib=projected_cleanable,
                reason=(
                    f"DD '{dd.name}' has {dd.cleanable_gib:.1f} GiB existing cleanable + "
                    f"{newly_purged:.1f} GiB newly purged = {projected_cleanable:.1f} GiB "
                    f"({projected_cleanable_pct:.1f}% of Active Tier), last clean {days_since_clean}d ago."
                ),
            )
            if apply and dd.name in dd_adapters_by_name:
                ok, msg = dd_adapters_by_name[dd.name].start_filesys_clean()
                clean_act.executed = True
                clean_act.execution_ok = ok
                clean_act.execution_message = msg
            maintenance.append(clean_act)

    return decisions, maintenance, purged_gib_by_dd
