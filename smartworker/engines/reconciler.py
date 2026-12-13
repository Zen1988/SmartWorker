"""Live state reconciliation: detects manual admin drift and matures pending DD reclaims."""

from __future__ import annotations

from datetime import datetime, timezone

from smartworker.db import StateStore
from smartworker.models import DataDomainStatus, DriftEvent, WorkflowTree


def _parse_dt(val: str | None) -> datetime | None:
    if not val:
        return None
    dt = datetime.fromisoformat(val)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def reconcile_state(
    store: StateStore,
    run_id: str,
    now: datetime,
    dd_statuses: list[DataDomainStatus],
    workflows: list[WorkflowTree],
    apply: bool,
) -> tuple[list[DriftEvent], int, dict[str, float]]:
    """Compare live NetWorker/DD state against SQLite state.

    Returns:
        - drift_events: list of out-of-band admin changes detected
        - matured_reclaim_count: number of pending reclaims now resolved (expired + cleaned or superseded)
        - active_pending_reclaim_by_dd: remaining pending reclaim GiB per DD after maturation
    """
    dd_by_name = {d.name: d for d in dd_statuses}
    wf_by_id = {w.tree_id: w for w in workflows}
    drift_events: list[DriftEvent] = []

    # 1. Detect out-of-band admin moves between DDs/pools
    for wf in workflows:
        saved = store.get_workflow_state(wf.tree_id)
        if saved is not None:
            prev_dd = saved["target_dd"]
            prev_pool = saved["pool_name"]
            if (prev_dd and wf.target_dd and prev_dd != wf.target_dd) or (
                prev_pool and wf.pool_name and prev_pool != wf.pool_name
            ):
                ev = DriftEvent(
                    tree_id=wf.tree_id,
                    previous_dd=prev_dd,
                    live_dd=wf.target_dd,
                    previous_pool=prev_pool,
                    live_pool=wf.pool_name,
                    detected_at=now,
                    note=(
                        f"Out-of-band change detected: {wf.tree_id} moved from "
                        f"{prev_dd}/{prev_pool} to {wf.target_dd}/{wf.pool_name} outside SmartWorker."
                    ),
                )
                drift_events.append(ev)
                if apply:
                    store.record_drift_event(run_id, ev)
        if apply:
            store.upsert_workflow_state(wf, seen_at=now)

    # 2. Evaluate pending reclaims (account for retention expiry + DD cleaning lag)
    matured_count = 0
    active_pending_by_dd: dict[str, float] = {d.name: 0.0 for d in dd_statuses}

    for rec in store.list_pending_reclaims(status="pending"):
        rec_id = int(rec["id"])
        tree_id = str(rec["tree_id"])
        source_dd = str(rec["source_dd"])
        expected_expiry = _parse_dt(rec["expected_expiry_at"])
        expected_gib = float(rec["expected_reclaim_gib"])

        # Case A: An admin manually moved the workflow BACK to source_dd -> reclaim is void!
        live_wf = wf_by_id.get(tree_id)
        if live_wf is not None and live_wf.target_dd == source_dd:
            matured_count += 1
            if apply:
                store.resolve_pending_reclaim(
                    rec_id,
                    now,
                    status="superseded",
                    reason=f"Workflow {tree_id} was moved back to {source_dd} manually",
                )
            continue

        # Case B: Retention expired AND source DD ran cleaning after expiry -> already reclaimed!
        dd_status = dd_by_name.get(source_dd)
        if (
            expected_expiry is not None
            and now >= expected_expiry
            and dd_status is not None
            and dd_status.last_clean_at is not None
            and dd_status.last_clean_at >= expected_expiry
        ):
            matured_count += 1
            if apply:
                store.resolve_pending_reclaim(
                    rec_id,
                    now,
                    status="reclaimed",
                    reason=(
                        f"Savesets expired ({expected_expiry.date()}) and DD cleaning "
                        f"completed at {dd_status.last_clean_at.isoformat()}"
                    ),
                )
            continue

        # Otherwise still in-flight (waiting for saveset expiry and/or DD cleaning)
        active_pending_by_dd[source_dd] = active_pending_by_dd.get(source_dd, 0.0) + expected_gib

    return drift_events, matured_count, active_pending_by_dd
