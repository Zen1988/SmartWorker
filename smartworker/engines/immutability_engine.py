"""Immutability (DD MTree Retention Lock), Compression Consistency, and Stalled MTree Cleanup Engine.

Solves three tightly coupled enterprise NetWorker + Data Domain operational issues:
  1. Compression Inconsistency Audit:
     - Compares every MTree (and saveset/workflow) against peer compression ratios AND an absolute
       floor (e.g. peers achieving 30x while one MTree/saveset is at 1x -> compression not happening).
     - Elevates severity to CRITICAL when 1x uncompressed bloat is combined with Retention Lock
       (immutability), because uncompressed data gets locked and cannot be deleted early.
  2. Immutability Policy Mismatch Detection (NetWorker Expiry vs DD MTree Min/Max & DD Own Retention):
     - Flags `MISMATCH_NW_BELOW_MTREE_MIN` (NW expiry < DD MTree min -> DD blocks deletion!).
     - Flags `MISMATCH_NW_ABOVE_MTREE_MAX` (NW expiry > DD MTree max -> DD rejects/clamps lock!).
     - Flags `MISMATCH_DD_RETENTION_EXCEEDS_NW` (DD own/auto retention > NW expiry!).
     - Flags `MISMATCH_LOCK_MODE_INCOMPATIBLE` (NW expects immutability on unlocked MTree).
  3. Match-But-Cleanup-Stalled Diagnosis & Resolution:
     - When NetWorker policy MATCHES DD MTree min/max, yet expired MTree data is still NOT
       cleaning up, pinpoints the exact blocker(s):
       * Expired NW savesets still unpurged / `nsrim -X` not run
       * Unexpired incremental child savesets holding an expired Full saveset (dependency chain)
       * Stale / expired DD MTree snapshots pinning deleted blocks
       * Governance-mode lock still holding expired files (safely revertible) vs Compliance-mode
         lock (strictly non-revertible — computes exact unlock timestamp)
       * MTree replication lag pinning base snapshots
       * Orphaned DD Boost files not tracked in NetWorker media DB
       * Data Domain `filesys clean` disabled or overdue
  4. Deterministic Safe Resolution (`dry_run` preview + `apply` execution):
     - Align DD MTree min/max bounds OR align NetWorker policy retention
     - Purge expired savesets + `nsrim -X`
     - Expire stale DD snapshots
     - Revert Governance retention lock (strictly refuses Compliance revert!) + `nsrim -X` + `filesys clean start`
     - Trigger `filesys clean start`
"""

from __future__ import annotations

import copy
import math
import statistics
import uuid
from datetime import datetime, timezone

from smartworker.adapters.base import DataDomainAdapter, NetWorkerAdapter
from smartworker.config import ImmutabilityAuditConfig
from smartworker.models import (
    CompressionAnomaly,
    DataDomainStatus,
    ImmutabilityFinding,
    ImmutabilityResolutionResult,
    MTreeTelemetry,
    SavesetRecord,
    StaleSaveset,
    WorkflowSchedule,
    WorkflowTree,
)


def collect_mtree_telemetry(
    dd_statuses: list[DataDomainStatus],
    dd_adapters_by_name: dict[str, DataDomainAdapter] | None = None,
) -> dict[str, list[MTreeTelemetry]]:
    """Return {dd_name: [MTreeTelemetry, ...]} from status snapshots or live adapter queries."""
    out: dict[str, list[MTreeTelemetry]] = {}
    for dd in dd_statuses:
        if dd.mtrees:
            out[dd.name] = list(dd.mtrees)
            continue
        adapter = (dd_adapters_by_name or {}).get(dd.name)
        if adapter is not None:
            try:
                pulled = adapter.list_mtree_telemetry()
                if pulled:
                    out[dd.name] = pulled
                    continue
            except Exception:
                pass
        out[dd.name] = []
    return out


def _map_workflows_to_mtrees(
    workflows: list[WorkflowTree],
    schedules: list[WorkflowSchedule],
    mtrees_by_dd: dict[str, list[MTreeTelemetry]],
) -> dict[tuple[str, str], list[WorkflowTree]]:
    """Group WorkflowTrees by (dd_name, mtree_path).

    Matches explicitly via `wf.mtree_name`, and falls back to single-MTree DD mapping
    or matching token in MTree path when explicit `mtree_name` is omitted.
    """
    sched_ret_by_tree = {s.tree_id: s.retention_days for s in schedules if s.enabled}
    mapping: dict[tuple[str, str], list[WorkflowTree]] = {}
    for dd_name, mtrees in mtrees_by_dd.items():
        for mt in mtrees:
            mapping[(dd_name, mt.mtree_path)] = []

    for wf in workflows:
        dd_name = wf.target_dd
        mtrees = mtrees_by_dd.get(dd_name, [])
        if not mtrees:
            continue
        # Keep effective retention aligned with active schedule if present
        effective_wf = wf
        if wf.tree_id in sched_ret_by_tree and wf.retention_days <= 0:
            effective_wf = copy.copy(wf)
            effective_wf.retention_days = sched_ret_by_tree[wf.tree_id]

        matched_path: str | None = None
        if wf.mtree_name:
            for mt in mtrees:
                if mt.mtree_path == wf.mtree_name or mt.mtree_path.endswith("/" + wf.mtree_name.lstrip("/")):
                    matched_path = mt.mtree_path
                    break
        if matched_path is None and len(mtrees) == 1:
            matched_path = mtrees[0].mtree_path
        if matched_path is None:
            # Heuristic token match against workflow/policy name
            wf_tok = wf.workflow_name.lower()
            pol_tok = wf.policy_name.lower()
            for mt in mtrees:
                tail = mt.mtree_path.rsplit("/", 1)[-1].lower()
                if tail and (tail in wf_tok or wf_tok in tail or pol_tok in tail):
                    matched_path = mt.mtree_path
                    break
        if matched_path is not None:
            mapping.setdefault((dd_name, matched_path), []).append(effective_wf)

    return mapping


def audit_compression_consistency(
    dd_statuses: list[DataDomainStatus],
    mtrees_by_dd: dict[str, list[MTreeTelemetry]],
    savesets: list[SavesetRecord],
    workflows: list[WorkflowTree],
    cfg: ImmutabilityAuditConfig,
) -> list[CompressionAnomaly]:
    """Flag MTrees and savesets where compression is not happening (~1x) or severely lags peers (e.g., 1x vs 30x)."""
    if not cfg.enabled:
        return []

    anomalies: list[CompressionAnomaly] = []
    seq = 1

    # 1. MTree-level cross-peer compression consistency audit (across all DDs)
    all_mtrees: list[MTreeTelemetry] = []
    for dd in dd_statuses:
        all_mtrees.extend(mtrees_by_dd.get(dd.name, []))

    wf_by_mtree = _map_workflows_to_mtrees(workflows, [], mtrees_by_dd)

    eligible_mtrees = [
        mt
        for mt in all_mtrees
        if mt.pre_comp_gib >= cfg.min_pre_comp_gib_for_comp_check and mt.effective_comp_ratio is not None
    ]

    for mt in eligible_mtrees:
        actual = float(mt.effective_comp_ratio or 1.0)
        other_ratios = [
            float(other.effective_comp_ratio)
            for other in eligible_mtrees
            if not (other.dd_name == mt.dd_name and other.mtree_path == mt.mtree_path)
            and other.effective_comp_ratio is not None
        ]
        # Prefer healthy peers if available so multiple broken MTrees don't hide each other
        healthy_peers = [r for r in other_ratios if r > cfg.min_acceptable_comp_ratio]
        peer_pool = healthy_peers if healthy_peers else other_ratios
        peer_median = statistics.median(peer_pool) if peer_pool else 0.0
        ratio_vs_peer_pct = (actual / peer_median * 100.0) if peer_median > 0 else 100.0

        not_compressing = (not mt.compression_enabled) or (actual <= cfg.min_acceptable_comp_ratio)
        peer_inconsistent = (
            peer_median >= cfg.peer_ratio_min_baseline
            and actual <= peer_median * cfg.peer_outlier_fraction
        )

        if not not_compressing and not peer_inconsistent:
            continue

        expected_post = (mt.pre_comp_gib / peer_median) if peer_median > actual and peer_median > 0 else (
            mt.pre_comp_gib / max(cfg.peer_ratio_min_baseline, 5.0)
        )
        post_gib = mt.post_comp_gib if mt.post_comp_gib > 0 else (mt.pre_comp_gib / max(actual, 0.1))
        wasted_gib = max(0.0, post_gib - expected_post)

        linked_wfs = wf_by_mtree.get((mt.dd_name, mt.mtree_path), [])
        pol_name = linked_wfs[0].policy_name if linked_wfs else ""
        wf_name = ", ".join(sorted({w.workflow_name for w in linked_wfs})) if linked_wfs else ""

        if mt.retention_lock_enabled and not_compressing:
            issue_code = "IMMUTABLE_UNCOMPRESSED_BLOAT"
            severity = "CRITICAL"
        elif not_compressing:
            issue_code = "COMPRESSION_NOT_HAPPENING_1X"
            severity = "CRITICAL" if (actual <= 1.25 or wasted_gib >= 500.0) else "WARNING"
        else:
            issue_code = "PEER_COMPRESSION_INCONSISTENT"
            severity = "WARNING"

        causes: list[str] = []
        if not mt.compression_enabled:
            causes.append("Data Domain compression is disabled on this MTree/filesystem.")
        if mt.local_comp_factor is not None and mt.local_comp_factor <= 1.15:
            causes.append(
                f"Local compression factor is {mt.local_comp_factor:.2f}x — data arriving at DD is already "
                "encrypted (TDE, NetWorker `aes` directive, BitLocker) or pre-compressed (RMAN/SQL compression, .gz/.zip/.7z)."
            )
        if mt.global_comp_factor is not None and mt.global_comp_factor <= 1.25:
            causes.append(
                f"Global deduplication factor is {mt.global_comp_factor:.2f}x — client-side encryption/compression "
                "randomizes block boundaries and destroys DD deduplication, or DD Boost DSP is disabled."
            )
        if not causes:
            causes.append(
                "Client-side compression/encryption before DD Boost, high-churn media/encrypted payloads, "
                "or DD Boost distributed-segment-processing (DSP) misconfiguration."
            )
        if mt.retention_lock_enabled:
            causes.append(
                f"HIGH RISK: Retention Lock ({mt.retention_lock_mode}) is ENABLED on this MTree — "
                f"~{wasted_gib:,.1f} GiB of uncompressed bloat is locked and cannot be purged early!"
            )

        actions = [
            f"Inspect DD MTree compression breakdown: `mtree show compression {mt.mtree_path}` and `filesys option show compression`.",
            "Disable client-side backup compression & encryption before DD Boost (e.g., RMAN `UNCOMPRESSED`, SQL Server `NO_COMPRESSION`, remove NetWorker `aes` directive) and rely on DD DARE encryption at rest.",
            "Verify DD Boost `distributed-segment-processing` is enabled (`ddboost option show distributed-segment-processing`).",
        ]
        if mt.retention_lock_enabled:
            actions.append(
                f"Fix compression BEFORE writing more immutable ({mt.retention_lock_mode}) backups to {mt.mtree_path} "
                "to prevent locking excessive physical capacity."
            )

        peer_desc = (
            f"vs peer MTree median {peer_median:.1f}x ({len(peer_pool)} peer(s), {ratio_vs_peer_pct:.1f}% of peers)"
            if peer_median > 0
            else "(no peer baseline available)"
        )
        summary = (
            f"MTree {mt.dd_name}:{mt.mtree_path} compression is {actual:.2f}x {peer_desc} "
            f"(pre-comp={mt.pre_comp_gib:,.1f} GiB, post-comp={post_gib:,.1f} GiB, ~{wasted_gib:,.1f} GiB extra physical space)."
        )

        anomalies.append(
            CompressionAnomaly(
                anomaly_id=f"COMP-{seq:03d}",
                scope="mtree",
                dd_name=mt.dd_name,
                mtree_path=mt.mtree_path,
                policy_name=pol_name,
                workflow_name=wf_name,
                actual_comp_ratio=round(actual, 2),
                global_comp_factor=mt.global_comp_factor,
                local_comp_factor=mt.local_comp_factor,
                peer_median_comp_ratio=round(peer_median, 2),
                peer_count=len(peer_pool),
                ratio_vs_peer_pct=round(ratio_vs_peer_pct, 1),
                pre_comp_gib=round(mt.pre_comp_gib, 1),
                post_comp_gib=round(post_gib, 1),
                wasted_post_comp_gib=round(wasted_gib, 1),
                immutability_enabled=mt.retention_lock_enabled,
                retention_lock_mode=mt.retention_lock_mode,
                issue_code=issue_code,
                severity=severity,
                summary=summary,
                probable_causes=causes,
                recommended_actions=actions,
            )
        )
        seq += 1

    # 2. Saveset-level peer compression inconsistency check (latest full per object_key)
    latest_by_obj: dict[str, SavesetRecord] = {}
    for ss in savesets:
        if ss.dedup_ratio is None or ss.logical_gib < cfg.min_pre_comp_gib_for_comp_check:
            continue
        prev = latest_by_obj.get(ss.object_key)
        if prev is None or ss.completed_at > prev.completed_at:
            latest_by_obj[ss.object_key] = ss

    wf_mtree_lookup = {w.workflow_name: (w.mtree_name or "", w.immutability_enabled) for w in workflows}
    mtree_mode_lookup = {
        (mt.dd_name, mt.mtree_path): (mt.retention_lock_enabled, mt.retention_lock_mode)
        for mt in all_mtrees
    }

    latest_list = sorted(latest_by_obj.values(), key=lambda s: s.object_key)
    for ss in latest_list:
        actual = float(ss.dedup_ratio or 1.0)
        other_ratios = [
            float(o.dedup_ratio)
            for o in latest_list
            if o.object_key != ss.object_key and o.dedup_ratio is not None
        ]
        healthy_peers = [r for r in other_ratios if r > cfg.min_acceptable_comp_ratio]
        peer_pool = healthy_peers if healthy_peers else other_ratios
        peer_median = statistics.median(peer_pool) if peer_pool else 0.0
        ratio_vs_peer_pct = (actual / peer_median * 100.0) if peer_median > 0 else 100.0

        not_compressing = actual <= cfg.min_acceptable_comp_ratio
        peer_inconsistent = (
            peer_median >= cfg.peer_ratio_min_baseline
            and actual <= peer_median * cfg.peer_outlier_fraction
        )
        if not not_compressing and not peer_inconsistent:
            continue

        mtree_path, wf_imm = wf_mtree_lookup.get(ss.workflow_name, ("", False))
        mt_imm, mt_mode = mtree_mode_lookup.get((ss.target_dd, mtree_path), (wf_imm, "governance" if wf_imm else "disabled"))
        post_gib = float(ss.post_comp_gib or (ss.logical_gib / max(actual, 0.1)))
        expected_post = (ss.logical_gib / peer_median) if peer_median > actual and peer_median > 0 else (
            ss.logical_gib / max(cfg.peer_ratio_min_baseline, 5.0)
        )
        wasted_gib = max(0.0, post_gib - expected_post)

        if mt_imm and not_compressing:
            issue_code = "IMMUTABLE_UNCOMPRESSED_BLOAT"
            severity = "CRITICAL"
        elif not_compressing:
            issue_code = "COMPRESSION_NOT_HAPPENING_1X"
            severity = "CRITICAL" if actual <= 1.25 else "WARNING"
        else:
            issue_code = "PEER_COMPRESSION_INCONSISTENT"
            severity = "WARNING"

        peer_desc = (
            f"vs peer saveset median {peer_median:.1f}x ({len(peer_pool)} peer(s), {ratio_vs_peer_pct:.1f}% of peers)"
            if peer_median > 0
            else "(below minimum compression floor)"
        )
        anomalies.append(
            CompressionAnomaly(
                anomaly_id=f"COMP-{seq:03d}",
                scope="saveset",
                dd_name=ss.target_dd,
                mtree_path=mtree_path,
                client=ss.client,
                saveset_name=ss.saveset_name,
                policy_name=ss.policy_name,
                workflow_name=ss.workflow_name,
                actual_comp_ratio=round(actual, 2),
                peer_median_comp_ratio=round(peer_median, 2),
                peer_count=len(peer_pool),
                ratio_vs_peer_pct=round(ratio_vs_peer_pct, 1),
                pre_comp_gib=round(ss.logical_gib, 1),
                post_comp_gib=round(post_gib, 1),
                wasted_post_comp_gib=round(wasted_gib, 1),
                immutability_enabled=mt_imm,
                retention_lock_mode=mt_mode,
                issue_code=issue_code,
                severity=severity,
                summary=(
                    f"Saveset {ss.client}:{ss.saveset_name} ({ss.workflow_name}) compression is {actual:.2f}x "
                    f"{peer_desc} (logical={ss.logical_gib:,.1f} GiB -> post-comp={post_gib:,.1f} GiB)."
                ),
                probable_causes=[
                    "Client-side encryption/compression (e.g. database TDE/RMAN compression, NetWorker `aes` directive, or pre-compressed archives) defeating DD deduplication & local compression.",
                ],
                recommended_actions=[
                    f"Inspect client '{ss.client}' backup directives and application compression settings for saveset '{ss.saveset_name}'.",
                    "Disable pre-backup compression/encryption so Data Domain can deduplicate and compress segments natively.",
                ],
            )
        )
        seq += 1

    return anomalies


def audit_immutability_and_cleanup(
    dd_statuses: list[DataDomainStatus],
    mtrees_by_dd: dict[str, list[MTreeTelemetry]],
    workflows: list[WorkflowTree],
    schedules: list[WorkflowSchedule],
    stale_savesets: list[StaleSaveset],
    cfg: ImmutabilityAuditConfig,
    now: datetime | None = None,
) -> list[ImmutabilityFinding]:
    """Audit DD MTree Retention Lock vs NetWorker expiry:

    1. First: Flag POLICY_MISMATCH (NW expiry < MTree min, NW expiry > MTree max, DD own retention > NW, lock mode mismatch).
    2. Second: When policy MATCHES, check whether MTree cleanup is STILL NOT happening and pinpoint exact blockers + fixes.
    """
    if not cfg.enabled:
        return []

    now_dt = now or datetime.now(timezone.utc)
    dd_by_name = {d.name: d for d in dd_statuses}
    wf_by_mtree = _map_workflows_to_mtrees(workflows, schedules, mtrees_by_dd)

    findings: list[ImmutabilityFinding] = []
    seq = 1

    for dd in dd_statuses:
        mtrees = mtrees_by_dd.get(dd.name, [])
        for mt in mtrees:
            linked_wfs = wf_by_mtree.get((dd.name, mt.mtree_path), [])
            # Collect stale/expired savesets belonging to this MTree (explicit mtree_name or matching client/dd)
            linked_clients = {c for wf in linked_wfs for c in wf.clients}
            mt_stale = [
                s
                for s in stale_savesets
                if s.target_dd == dd.name
                and (
                    (s.mtree_name and s.mtree_name == mt.mtree_path)
                    or (not s.mtree_name and s.client in linked_clients)
                )
            ]

            # Determine NetWorker retention policy range for workflows writing to this MTree
            nw_retentions = [wf.retention_days for wf in linked_wfs if wf.retention_days > 0]
            if not nw_retentions:
                # Still check DD-side cleanup stalls if MTree has immutability & expired unreclaimed data
                nw_min_ret = int(mt.dd_default_retention_days or mt.min_retention_days or 0)
                nw_max_ret = nw_min_ret
                primary_wf = None
            else:
                nw_min_ret = min(nw_retentions)
                nw_max_ret = max(nw_retentions)
                primary_wf = linked_wfs[0]

            pol_name = primary_wf.policy_name if primary_wf else "Unmapped_Policy"
            wf_name = primary_wf.workflow_name if primary_wf else mt.mtree_path.rsplit("/", 1)[-1]
            pool_name = primary_wf.pool_name if primary_wf else ""
            mode = (mt.retention_lock_mode or "disabled").lower()
            is_compliance = mode == "compliance"

            # =====================================================================
            # PHASE 1: POLICY MISMATCH CHECKS (NW Expiry vs DD MTree Min/Max/Own)
            # =====================================================================
            has_mismatch = False

            # 1a. NetWorker expects immutability, but DD MTree Retention Lock is disabled
            if any(wf.immutability_enabled for wf in linked_wfs) and not mt.retention_lock_enabled:
                has_mismatch = True
                findings.append(
                    ImmutabilityFinding(
                        finding_id=f"IMM-{seq:03d}",
                        dd_name=dd.name,
                        mtree_path=mt.mtree_path,
                        policy_name=pol_name,
                        workflow_name=wf_name,
                        pool_name=pool_name,
                        category="POLICY_MISMATCH",
                        issue_code="MISMATCH_LOCK_MODE_INCOMPATIBLE",
                        severity="CRITICAL",
                        retention_lock_mode="disabled",
                        nw_retention_days=nw_min_ret,
                        mtree_min_days=mt.min_retention_days,
                        mtree_max_days=mt.max_retention_days,
                        dd_default_retention_days=mt.dd_default_retention_days,
                        policies_match=False,
                        reclaimable_or_blocked_gib=0.0,
                        can_auto_resolve=False,
                        resolution_action="ENABLE_MTREE_RETENTION_LOCK",
                        alternative_actions=[],
                        summary=(
                            f"NetWorker workflow '{wf_name}' expects immutability, but DD MTree "
                            f"{dd.name}:{mt.mtree_path} has Retention Lock DISABLED."
                        ),
                        root_cause="Immutability is enabled in NetWorker policy/workflow, but DD MTree Retention Lock is not enabled.",
                        resolution_steps=[
                            f"Enable Retention Lock (Governance or Compliance) on DD MTree {mt.mtree_path}.",
                            f"Set MTree min-retention-period <= {nw_min_ret}d and max-retention-period >= {max(nw_max_ret + 7, 30)}d.",
                        ],
                        exact_commands=[
                            f"mtree retention-lock enable mode governance mtree {mt.mtree_path}",
                            f"mtree retention-lock set min-retention-period {max(1, min(nw_min_ret, 7))}day mtree {mt.mtree_path}",
                            f"mtree retention-lock set max-retention-period {max(nw_max_ret + 14, 90)}day mtree {mt.mtree_path}",
                        ],
                    )
                )
                seq += 1

            if mt.retention_lock_enabled and nw_min_ret > 0:
                # 1b. NW Expiry < DD MTree min-retention-period
                if mt.min_retention_days is not None and nw_min_ret < mt.min_retention_days:
                    has_mismatch = True
                    target_min = max(1, min(nw_min_ret, int(math.floor(nw_min_ret))))
                    target_nw = int(math.ceil(mt.min_retention_days))
                    alt_actions = ["ALIGN_NW_RETENTION_TO_MTREE"]
                    primary_action = "ALIGN_NW_RETENTION_TO_MTREE" if is_compliance else "ALIGN_MTREE_MIN_MAX"
                    if is_compliance:
                        alt_actions = ["ALIGN_MTREE_MIN_MAX"]
                    cmds = [
                        f"mtree retention-lock set min-retention-period {target_min}day mtree {mt.mtree_path}",
                        f"# OR align NetWorker policy '{pol_name}/{wf_name}' retention to >= {target_nw} days",
                    ]
                    if not is_compliance and mt.expired_locked_files_count > 0:
                        cmds.append(f"mtree retention-lock revert {mt.mtree_path}  # Governance mode only, for already-expired files")
                        cmds.append("nsrim -X && filesys clean start")
                    steps = [
                        f"Policy mismatch: NetWorker expires savesets at {nw_min_ret}d, but DD MTree min-retention-period is {mt.min_retention_days:g}d ({mode} mode).",
                        (
                            f"Option A (Align DD MTree): Lower `min-retention-period` on {mt.mtree_path} from "
                            f"{mt.min_retention_days:g}d to {target_min}d so NetWorker expirations are honored."
                        ),
                        (
                            f"Option B (Align NetWorker): Raise NetWorker workflow '{wf_name}' retention from "
                            f"{nw_min_ret}d to {target_nw}d to match DD MTree compliance floor."
                        ),
                    ]
                    if is_compliance and mt.earliest_unlock_at:
                        steps.append(
                            f"Compliance Note: Existing locked files cannot be shortened; they unlock automatically at {mt.earliest_unlock_at.strftime('%Y-%m-%d %H:%M UTC')}."
                        )
                    elif not is_compliance and mt.expired_locked_files_count > 0:
                        steps.append(
                            f"After aligning bounds, revert Governance lock on {mt.expired_locked_files_count} already-expired file(s) and run `nsrim -X` + `filesys clean start`."
                        )

                    findings.append(
                        ImmutabilityFinding(
                            finding_id=f"IMM-{seq:03d}",
                            dd_name=dd.name,
                            mtree_path=mt.mtree_path,
                            policy_name=pol_name,
                            workflow_name=wf_name,
                            pool_name=pool_name,
                            category="POLICY_MISMATCH",
                            issue_code="MISMATCH_NW_BELOW_MTREE_MIN",
                            severity="CRITICAL",
                            retention_lock_mode=mode,
                            nw_retention_days=nw_min_ret,
                            mtree_min_days=mt.min_retention_days,
                            mtree_max_days=mt.max_retention_days,
                            dd_default_retention_days=mt.dd_default_retention_days,
                            policies_match=False,
                            reclaimable_or_blocked_gib=round(mt.expired_unreclaimed_gib, 1),
                            earliest_unlock_at=mt.earliest_unlock_at,
                            can_auto_resolve=True,
                            resolution_action=primary_action,
                            alternative_actions=alt_actions,
                            summary=(
                                f"MISMATCH on {dd.name}:{mt.mtree_path}: NetWorker policy expires at {nw_min_ret}d, "
                                f"but DD MTree min-retention-period is {mt.min_retention_days:g}d ({mode}) — "
                                f"DD blocks cleanup (~{mt.expired_unreclaimed_gib:,.1f} GiB held)."
                            ),
                            root_cause=(
                                f"NetWorker saveset expiry ({nw_min_ret}d) is shorter than DD MTree min-retention-period "
                                f"({mt.min_retention_days:g}d). DD rejects early deletion and holds expired backups until the DD minimum lapses."
                            ),
                            resolution_steps=steps,
                            exact_commands=cmds,
                        )
                    )
                    seq += 1

                # 1c. NW Expiry > DD MTree max-retention-period
                if mt.max_retention_days is not None and nw_max_ret > mt.max_retention_days:
                    has_mismatch = True
                    target_max = max(nw_max_ret + 14, int(math.ceil(nw_max_ret * 1.25)))
                    target_nw = int(math.floor(mt.max_retention_days))
                    findings.append(
                        ImmutabilityFinding(
                            finding_id=f"IMM-{seq:03d}",
                            dd_name=dd.name,
                            mtree_path=mt.mtree_path,
                            policy_name=pol_name,
                            workflow_name=wf_name,
                            pool_name=pool_name,
                            category="POLICY_MISMATCH",
                            issue_code="MISMATCH_NW_ABOVE_MTREE_MAX",
                            severity="CRITICAL",
                            retention_lock_mode=mode,
                            nw_retention_days=nw_max_ret,
                            mtree_min_days=mt.min_retention_days,
                            mtree_max_days=mt.max_retention_days,
                            dd_default_retention_days=mt.dd_default_retention_days,
                            policies_match=False,
                            reclaimable_or_blocked_gib=0.0,
                            earliest_unlock_at=mt.earliest_unlock_at,
                            can_auto_resolve=True,
                            resolution_action="ALIGN_MTREE_MIN_MAX",
                            alternative_actions=["ALIGN_NW_RETENTION_TO_MTREE"],
                            summary=(
                                f"MISMATCH on {dd.name}:{mt.mtree_path}: NetWorker policy retention is {nw_max_ret}d, "
                                f"exceeding DD MTree max-retention-period of {mt.max_retention_days:g}d ({mode}) — "
                                "DD rejects or clamps immutability locks!"
                            ),
                            root_cause=(
                                f"NetWorker requests a {nw_max_ret}d retention lock, but DD MTree max-retention-period "
                                f"caps locks at {mt.max_retention_days:g}d. Lock setting fails or truncates immutability protection."
                            ),
                            resolution_steps=[
                                f"Option A (Recommended): Raise DD MTree max-retention-period on {mt.mtree_path} from {mt.max_retention_days:g}d to {target_max}d.",
                                f"Option B: Lower NetWorker workflow '{wf_name}' retention from {nw_max_ret}d to <= {target_nw}d to fit within the MTree ceiling.",
                            ],
                            exact_commands=[
                                f"mtree retention-lock set max-retention-period {target_max}day mtree {mt.mtree_path}",
                                f"# OR align NetWorker policy '{pol_name}/{wf_name}' retention to <= {target_nw} days",
                            ],
                        )
                    )
                    seq += 1

                # 1d. DD Own/Automatic Retention Period > NetWorker Expiry (even when min <= nw <= max)
                if (
                    mt.dd_default_retention_days is not None
                    and mt.dd_default_retention_days > nw_min_ret
                    and (mt.min_retention_days is None or nw_min_ret >= mt.min_retention_days)
                ):
                    has_mismatch = True
                    findings.append(
                        ImmutabilityFinding(
                            finding_id=f"IMM-{seq:03d}",
                            dd_name=dd.name,
                            mtree_path=mt.mtree_path,
                            policy_name=pol_name,
                            workflow_name=wf_name,
                            pool_name=pool_name,
                            category="POLICY_MISMATCH",
                            issue_code="MISMATCH_DD_RETENTION_EXCEEDS_NW",
                            severity="CRITICAL",
                            retention_lock_mode=mode,
                            nw_retention_days=nw_min_ret,
                            mtree_min_days=mt.min_retention_days,
                            mtree_max_days=mt.max_retention_days,
                            dd_default_retention_days=mt.dd_default_retention_days,
                            policies_match=False,
                            reclaimable_or_blocked_gib=round(mt.expired_unreclaimed_gib, 1),
                            earliest_unlock_at=mt.earliest_unlock_at,
                            can_auto_resolve=True,
                            resolution_action="ALIGN_MTREE_MIN_MAX",
                            alternative_actions=["ALIGN_NW_RETENTION_TO_MTREE"],
                            summary=(
                                f"MISMATCH on {dd.name}:{mt.mtree_path}: DD own/automatic retention ({mt.dd_default_retention_days:g}d) "
                                f"exceeds NetWorker policy expiry ({nw_min_ret}d) — DD locks files past NetWorker expiration."
                            ),
                            root_cause=(
                                "DD automatic/default retention lock is overriding NetWorker's shorter expiry, keeping files "
                                "locked on the MTree after NetWorker tries to expire them."
                            ),
                            resolution_steps=[
                                f"Align DD MTree automatic/default retention on {mt.mtree_path} to <= {nw_min_ret}d (or disable automatic lock and let NetWorker DD Boost set per-saveset locks).",
                                f"Alternatively, increase NetWorker workflow '{wf_name}' retention to {int(math.ceil(mt.dd_default_retention_days))}d.",
                            ],
                            exact_commands=[
                                f"mtree retention-lock set min-retention-period {max(1, nw_min_ret)}day mtree {mt.mtree_path}",
                                f"mtree retention-lock disable automatic-retention-lock mtree {mt.mtree_path}",
                            ],
                        )
                    )
                    seq += 1

            # =====================================================================
            # PHASE 2: POLICY MATCHES — YET MTREE CLEANUP IS NOT HAPPENING!
            # =====================================================================
            policies_match = not has_mismatch
            if not policies_match:
                continue

            # Evaluate all concrete blockers preventing MTree cleanup even though NW & DD policies match:

            # 2a. Stale / expired DD MTree snapshots pinning deleted blocks
            if mt.stale_snapshots:
                findings.append(
                    ImmutabilityFinding(
                        finding_id=f"IMM-{seq:03d}",
                        dd_name=dd.name,
                        mtree_path=mt.mtree_path,
                        policy_name=pol_name,
                        workflow_name=wf_name,
                        pool_name=pool_name,
                        category="MATCH_CLEANUP_STALLED",
                        issue_code="MATCH_STALLED_STALE_SNAPSHOTS",
                        severity="CRITICAL",
                        retention_lock_mode=mode,
                        nw_retention_days=nw_min_ret,
                        mtree_min_days=mt.min_retention_days,
                        mtree_max_days=mt.max_retention_days,
                        dd_default_retention_days=mt.dd_default_retention_days,
                        policies_match=True,
                        reclaimable_or_blocked_gib=round(mt.expired_unreclaimed_gib, 1),
                        can_auto_resolve=True,
                        resolution_action="EXPIRE_STALE_SNAPSHOTS",
                        alternative_actions=[],
                        summary=(
                            f"POLICY MATCHES ({nw_min_ret}d within {mt.min_retention_days:g}d..{mt.max_retention_days:g}d) on "
                            f"{dd.name}:{mt.mtree_path}, BUT {len(mt.stale_snapshots)} stale DD snapshot(s) are pinning expired blocks "
                            f"(~{mt.expired_unreclaimed_gib:,.1f} GiB not reclaimed)."
                        ),
                        root_cause=(
                            f"Expired/stale MTree snapshots ({', '.join(mt.stale_snapshots)}) still reference deleted NetWorker savesets, "
                            "preventing Data Domain `filesys clean` from reclaiming physical blocks."
                        ),
                        resolution_steps=[
                            f"Verify stale snapshots on {mt.mtree_path}: `snapshot list mtree {mt.mtree_path}`.",
                            f"Expire the {len(mt.stale_snapshots)} stale snapshot(s) so deleted blocks become cleanable.",
                            f"Run `filesys clean start` on {dd.name} to reclaim physical space.",
                        ],
                        exact_commands=[
                            f"snapshot expire {s} mtree {mt.mtree_path}" for s in mt.stale_snapshots
                        ] + ["filesys clean start"],
                    )
                )
                seq += 1

            # 2b. Expired savesets still in NetWorker Media DB / dependent incremental chains
            dep_chain_ss = [s for s in mt_stale if s.dependent_child_ssids]
            expired_unpurged_ss = [
                s
                for s in mt_stale
                if s.state.lower() in ("expired", "recyclable")
                and not s.dependent_child_ssids
                and (s.retention_expires_at is None or s.retention_expires_at <= now_dt)
            ]

            if dep_chain_ss:
                dep_gib = sum(s.estimated_post_comp_gib for s in dep_chain_ss)
                child_ids = [cid for s in dep_chain_ss for cid in s.dependent_child_ssids]
                findings.append(
                    ImmutabilityFinding(
                        finding_id=f"IMM-{seq:03d}",
                        dd_name=dd.name,
                        mtree_path=mt.mtree_path,
                        policy_name=pol_name,
                        workflow_name=wf_name,
                        pool_name=pool_name,
                        category="MATCH_CLEANUP_STALLED",
                        issue_code="MATCH_STALLED_DEPENDENCY_CHAIN",
                        severity="WARNING",
                        retention_lock_mode=mode,
                        nw_retention_days=nw_min_ret,
                        mtree_min_days=mt.min_retention_days,
                        mtree_max_days=mt.max_retention_days,
                        dd_default_retention_days=mt.dd_default_retention_days,
                        policies_match=True,
                        reclaimable_or_blocked_gib=round(dep_gib, 1),
                        can_auto_resolve=False,
                        resolution_action="INSPECT_DEPENDENCY_CHAIN",
                        alternative_actions=[],
                        summary=(
                            f"POLICY MATCHES on {dd.name}:{mt.mtree_path}, BUT {len(dep_chain_ss)} expired full saveset(s) "
                            f"(~{dep_gib:,.1f} GiB) cannot expire because {len(child_ids)} unexpired incremental child saveset(s) depend on them."
                        ),
                        root_cause=(
                            f"NetWorker will not expire a Full saveset while dependent incrementals ({', '.join(child_ids[:5])}) remain unexpired."
                        ),
                        resolution_steps=[
                            "Inspect saveset dependency chain using `mminfo -q 'savetime<...' -r 'ssid,cloneid,level,ssretent,clretent,ssflags'`.",
                            "Wait for dependent incremental savesets to expire, OR explicitly adjust dependent child retention if out-of-policy, then run `nsrim -X`.",
                        ],
                        exact_commands=[
                            f"mminfo -q 'ssid={dep_chain_ss[0].ssid}' -r 'ssid,cloneid,client,name,level,ssretent,clretent,ssflags'",
                            "nsrim -X",
                        ],
                    )
                )
                seq += 1

            if expired_unpurged_ss:
                exp_gib = sum(s.estimated_post_comp_gib for s in expired_unpurged_ss)
                findings.append(
                    ImmutabilityFinding(
                        finding_id=f"IMM-{seq:03d}",
                        dd_name=dd.name,
                        mtree_path=mt.mtree_path,
                        policy_name=pol_name,
                        workflow_name=wf_name,
                        pool_name=pool_name,
                        category="MATCH_CLEANUP_STALLED",
                        issue_code="MATCH_STALLED_NW_EXPIRED_UNPURGED",
                        severity="CRITICAL" if exp_gib >= 200.0 else "WARNING",
                        retention_lock_mode=mode,
                        nw_retention_days=nw_min_ret,
                        mtree_min_days=mt.min_retention_days,
                        mtree_max_days=mt.max_retention_days,
                        dd_default_retention_days=mt.dd_default_retention_days,
                        policies_match=True,
                        reclaimable_or_blocked_gib=round(exp_gib, 1),
                        can_auto_resolve=True,
                        resolution_action="PURGE_EXPIRED_AND_RUN_NSRIM",
                        alternative_actions=[],
                        summary=(
                            f"POLICY MATCHES on {dd.name}:{mt.mtree_path}, BUT {len(expired_unpurged_ss)} expired/recyclable NetWorker saveset(s) "
                            f"(~{exp_gib:,.1f} GiB) have not been purged/reconciled from the MTree."
                        ),
                        root_cause="Expired savesets still reside in NetWorker Media DB / DD Boost storage unit without `nsrmm -d` + `nsrim -X` reconciliation.",
                        resolution_steps=[
                            f"Purge {len(expired_unpurged_ss)} expired saveset(s) from NetWorker media DB (`nsrmm -y -d -S <ssid/cloneid>`).",
                            "Run `nsrim -X` to unlink deleted saveset files from the DD Boost MTree.",
                            f"Run `filesys clean start` on {dd.name} to reclaim freed blocks.",
                        ],
                        exact_commands=[
                            f"nsrmm -y -d -S {s.ssid}/{s.cloneid}" for s in expired_unpurged_ss[:5]
                        ] + ["nsrim -X", "filesys clean start"],
                    )
                )
                seq += 1

            # 2c. Retention Lock still holding expired files (Governance vs Compliance!)
            if mt.retention_lock_enabled and mt.expired_locked_files_count > 0:
                if is_compliance:
                    unlock_str = (
                        mt.earliest_unlock_at.strftime("%Y-%m-%d %H:%M UTC")
                        if mt.earliest_unlock_at
                        else "when DD compliance lock timestamp lapses"
                    )
                    findings.append(
                        ImmutabilityFinding(
                            finding_id=f"IMM-{seq:03d}",
                            dd_name=dd.name,
                            mtree_path=mt.mtree_path,
                            policy_name=pol_name,
                            workflow_name=wf_name,
                            pool_name=pool_name,
                            category="MATCH_CLEANUP_STALLED",
                            issue_code="MATCH_STALLED_COMPLIANCE_LOCK",
                            severity="CRITICAL",
                            retention_lock_mode="compliance",
                            nw_retention_days=nw_min_ret,
                            mtree_min_days=mt.min_retention_days,
                            mtree_max_days=mt.max_retention_days,
                            dd_default_retention_days=mt.dd_default_retention_days,
                            policies_match=True,
                            reclaimable_or_blocked_gib=round(mt.expired_unreclaimed_gib, 1),
                            earliest_unlock_at=mt.earliest_unlock_at,
                            can_auto_resolve=False,
                            resolution_action="WAIT_COMPLIANCE_UNLOCK",
                            alternative_actions=[],
                            summary=(
                                f"POLICY MATCHES on {dd.name}:{mt.mtree_path}, BUT {mt.expired_locked_files_count} expired file(s) "
                                f"(~{mt.expired_unreclaimed_gib:,.1f} GiB) are still locked under COMPLIANCE mode — cannot be shortened; "
                                f"unlocks {unlock_str}."
                            ),
                            root_cause=(
                                "Compliance-mode Retention Lock cannot be reverted or shortened by DDOS design. "
                                "Likely caused by earlier longer retention lock, clock skew between NetWorker and DD, or manual `nsrmm -k` extension."
                            ),
                            resolution_steps=[
                                f"Do NOT attempt revert (impossible in Compliance mode). Earliest unlock: {unlock_str}.",
                                f"Audit NTP / Compliance Clock sync between NetWorker and {dd.name} (`system show date` & `mtree retention-lock report`).",
                                f"Once unlocked after {unlock_str}, run `nsrim -X` and `filesys clean start` to reclaim space.",
                            ],
                            exact_commands=[
                                f"mtree retention-lock report generate retention-details mtrees {mt.mtree_path}",
                                "system show date",
                                f"# After {unlock_str}: nsrim -X && filesys clean start",
                            ],
                        )
                    )
                    seq += 1
                else:
                    findings.append(
                        ImmutabilityFinding(
                            finding_id=f"IMM-{seq:03d}",
                            dd_name=dd.name,
                            mtree_path=mt.mtree_path,
                            policy_name=pol_name,
                            workflow_name=wf_name,
                            pool_name=pool_name,
                            category="MATCH_CLEANUP_STALLED",
                            issue_code="MATCH_STALLED_GOVERNANCE_LOCK",
                            severity="CRITICAL",
                            retention_lock_mode="governance",
                            nw_retention_days=nw_min_ret,
                            mtree_min_days=mt.min_retention_days,
                            mtree_max_days=mt.max_retention_days,
                            dd_default_retention_days=mt.dd_default_retention_days,
                            policies_match=True,
                            reclaimable_or_blocked_gib=round(mt.expired_unreclaimed_gib, 1),
                            earliest_unlock_at=mt.earliest_unlock_at,
                            can_auto_resolve=cfg.allow_governance_revert,
                            resolution_action="REVERT_GOVERNANCE_LOCK_AND_CLEAN",
                            alternative_actions=[],
                            summary=(
                                f"POLICY MATCHES on {dd.name}:{mt.mtree_path}, BUT {mt.expired_locked_files_count} expired file(s) "
                                f"(~{mt.expired_unreclaimed_gib:,.1f} GiB) remain locked under Governance Retention Lock — "
                                "can be safely reverted & cleaned."
                            ),
                            root_cause=(
                                "Files already past NetWorker policy expiration still carry an active DD Governance lock "
                                "(due to prior lock extension, clock drift, or failed NetWorker lock-release sync)."
                            ),
                            resolution_steps=[
                                f"Verify NetWorker policy expiry has elapsed for the {mt.expired_locked_files_count} locked file(s).",
                                f"Revert Governance lock on expired paths in {dd.name}:{mt.mtree_path} (`mtree retention-lock revert`).",
                                "Run `nsrim -X` on NetWorker to unlink expired DD Boost files.",
                                f"Start Data Domain `filesys clean start` on {dd.name} to reclaim ~{mt.expired_unreclaimed_gib:,.1f} GiB.",
                            ],
                            exact_commands=[
                                f"mtree retention-lock revert {mt.mtree_path}",
                                "nsrim -X",
                                "filesys clean start",
                            ],
                        )
                    )
                    seq += 1

            # 2d. MTree Replication Lag pinning base snapshots
            if mt.replication_lag_hours is not None and mt.replication_lag_hours >= cfg.replication_lag_warn_hours:
                findings.append(
                    ImmutabilityFinding(
                        finding_id=f"IMM-{seq:03d}",
                        dd_name=dd.name,
                        mtree_path=mt.mtree_path,
                        policy_name=pol_name,
                        workflow_name=wf_name,
                        pool_name=pool_name,
                        category="MATCH_CLEANUP_STALLED",
                        issue_code="MATCH_STALLED_REPLICATION_LAG",
                        severity="CRITICAL",
                        retention_lock_mode=mode,
                        nw_retention_days=nw_min_ret,
                        mtree_min_days=mt.min_retention_days,
                        mtree_max_days=mt.max_retention_days,
                        dd_default_retention_days=mt.dd_default_retention_days,
                        policies_match=True,
                        reclaimable_or_blocked_gib=round(mt.expired_unreclaimed_gib, 1),
                        can_auto_resolve=False,
                        resolution_action="SYNC_OR_INSPECT_REPLICATION",
                        alternative_actions=[],
                        summary=(
                            f"POLICY MATCHES on {dd.name}:{mt.mtree_path}, BUT MTree replication is lagging by "
                            f"{mt.replication_lag_hours:.1f}h — replication base snapshots are pinning expired data."
                        ),
                        root_cause="Lagging or broken DD MTree replication holds internal replication snapshots until replication catches up.",
                        resolution_steps=[
                            f"Check replication context on {dd.name}: `replication status` and `replication show detailed-history`.",
                            "Resume/sync the lagging replication context (or break obsolete context if target is decommissioned).",
                            "Once replication catches up, run `filesys clean start` to reclaim pinned blocks.",
                        ],
                        exact_commands=[
                            "replication status",
                            f"replication sync mtree://{dd.name}{mt.mtree_path}",
                            "filesys clean start",
                        ],
                    )
                )
                seq += 1

            # 2e. Orphaned DD Boost files on MTree not tracked in NetWorker Media DB
            if mt.orphaned_files_count > 0 or mt.orphaned_gib >= cfg.unreclaimed_gib_threshold:
                findings.append(
                    ImmutabilityFinding(
                        finding_id=f"IMM-{seq:03d}",
                        dd_name=dd.name,
                        mtree_path=mt.mtree_path,
                        policy_name=pol_name,
                        workflow_name=wf_name,
                        pool_name=pool_name,
                        category="MATCH_CLEANUP_STALLED",
                        issue_code="MATCH_STALLED_ORPHANED_FILES",
                        severity="WARNING",
                        retention_lock_mode=mode,
                        nw_retention_days=nw_min_ret,
                        mtree_min_days=mt.min_retention_days,
                        mtree_max_days=mt.max_retention_days,
                        dd_default_retention_days=mt.dd_default_retention_days,
                        policies_match=True,
                        reclaimable_or_blocked_gib=round(mt.orphaned_gib, 1),
                        can_auto_resolve=True,
                        resolution_action="RECONCILE_ORPHANED_FILES",
                        alternative_actions=[],
                        summary=(
                            f"POLICY MATCHES on {dd.name}:{mt.mtree_path}, BUT {mt.orphaned_files_count} orphaned DD Boost file(s) "
                            f"(~{mt.orphaned_gib:,.1f} GiB) exist on the MTree without matching NetWorker Media DB records."
                        ),
                        root_cause="Aborted writes, prior media DB restores, or failed deletions left unreferenced files on the DD Boost MTree.",
                        resolution_steps=[
                            "Run NetWorker `nsrim -X` to reconcile media DB savesets against DD Boost storage units.",
                            f"Verify unreferenced files and trigger `filesys clean start` on {dd.name}.",
                        ],
                        exact_commands=[
                            "nsrim -X",
                            f"mtree show stats {mt.mtree_path}",
                            "filesys clean start",
                        ],
                    )
                )
                seq += 1

            # 2f. DD `filesys clean` disabled or overdue while cleanable / expired data sits on MTree
            last_clean = mt.dd_last_clean_at or dd.last_clean_at
            days_since_clean = (now_dt - last_clean).days if last_clean is not None else (cfg.clean_overdue_days + 1)
            has_unreclaimed = (
                mt.expired_unreclaimed_gib >= cfg.unreclaimed_gib_threshold
                or dd.cleanable_gib >= cfg.unreclaimed_gib_threshold
            )
            if has_unreclaimed and (not mt.dd_clean_enabled or days_since_clean >= cfg.clean_overdue_days) and not dd.clean_running:
                findings.append(
                    ImmutabilityFinding(
                        finding_id=f"IMM-{seq:03d}",
                        dd_name=dd.name,
                        mtree_path=mt.mtree_path,
                        policy_name=pol_name,
                        workflow_name=wf_name,
                        pool_name=pool_name,
                        category="MATCH_CLEANUP_STALLED",
                        issue_code="MATCH_STALLED_DD_CLEAN_OVERDUE",
                        severity="WARNING" if mt.dd_clean_enabled else "CRITICAL",
                        retention_lock_mode=mode,
                        nw_retention_days=nw_min_ret,
                        mtree_min_days=mt.min_retention_days,
                        mtree_max_days=mt.max_retention_days,
                        dd_default_retention_days=mt.dd_default_retention_days,
                        policies_match=True,
                        reclaimable_or_blocked_gib=round(max(mt.expired_unreclaimed_gib, dd.cleanable_gib), 1),
                        can_auto_resolve=True,
                        resolution_action="TRIGGER_DD_FILESYS_CLEAN",
                        alternative_actions=[],
                        summary=(
                            f"POLICY MATCHES on {dd.name}:{mt.mtree_path}, BUT DD `filesys clean` "
                            f"{'is DISABLED' if not mt.dd_clean_enabled else f'last ran {days_since_clean}d ago (> {cfg.clean_overdue_days}d)'} "
                            f"while ~{max(mt.expired_unreclaimed_gib, dd.cleanable_gib):,.1f} GiB awaits reclamation."
                        ),
                        root_cause="Deleting/expiring savesets only marks blocks cleanable; Data Domain physical space is only freed once `filesys clean` completes.",
                        resolution_steps=[
                            f"Confirm cleaning schedule is enabled on {dd.name} (`filesys clean show schedule`).",
                            f"Trigger `filesys clean start` on {dd.name} to reclaim physical blocks.",
                        ],
                        exact_commands=[
                            "filesys clean show schedule",
                            "filesys clean start",
                        ],
                    )
                )
                seq += 1

    return findings


def resolve_immutability_finding(
    finding: ImmutabilityFinding,
    nw: NetWorkerAdapter,
    dd_adapters_by_name: dict[str, DataDomainAdapter],
    workflows: list[WorkflowTree],
    schedules: list[WorkflowSchedule],
    stale_savesets: list[StaleSaveset],
    cfg: ImmutabilityAuditConfig,
    now: datetime | None = None,
    apply: bool = False,
    strategy_override: str | None = None,
) -> ImmutabilityResolutionResult:
    """Preview (dry-run) or safely execute resolution for a single ImmutabilityFinding."""
    now_dt = now or datetime.now(timezone.utc)
    res_id = f"RES-{uuid.uuid4().hex[:8]}"
    action = (strategy_override or finding.resolution_action).strip().upper()
    dd_adapter = dd_adapters_by_name.get(finding.dd_name)
    actions_taken: list[str] = []

    # Absolute safety guardrail: NEVER revert Compliance mode!
    if action == "REVERT_GOVERNANCE_LOCK_AND_CLEAN" and finding.retention_lock_mode == "compliance":
        return ImmutabilityResolutionResult(
            resolution_id=res_id,
            finding_id=finding.finding_id,
            action=action,
            dd_name=finding.dd_name,
            mtree_path=finding.mtree_path,
            executed=False,
            ok=False,
            summary=(
                f"REFUSED: {finding.dd_name}:{finding.mtree_path} is in COMPLIANCE Retention Lock mode. "
                "Compliance locks cannot be shortened or reverted by DDOS design."
            ),
            actions_taken=["Blocked unsafe revert on Compliance-mode MTree."],
            estimated_reclaim_gib=0.0,
        )

    if action == "ALIGN_MTREE_MIN_MAX":
        new_min: int | None = None
        new_max: int | None = None
        if finding.issue_code in ("MISMATCH_NW_BELOW_MTREE_MIN", "MISMATCH_DD_RETENTION_EXCEEDS_NW"):
            new_min = max(1, int(finding.nw_retention_days))
        elif finding.issue_code == "MISMATCH_NW_ABOVE_MTREE_MAX":
            new_max = max(int(finding.nw_retention_days) + 14, int(math.ceil(finding.nw_retention_days * 1.25)))
        else:
            new_min = max(1, int(finding.nw_retention_days))
            new_max = max(int(finding.nw_retention_days) + 14, 90)

        desc = ", ".join(
            [p for p in (f"min={new_min}d" if new_min is not None else "", f"max={new_max}d" if new_max is not None else "") if p]
        )
        should_chain_gov_revert = (
            finding.retention_lock_mode == "governance"
            and cfg.allow_governance_revert
            and finding.issue_code in ("MISMATCH_NW_BELOW_MTREE_MIN", "MISMATCH_DD_RETENTION_EXCEEDS_NW")
            and finding.reclaimable_or_blocked_gib > 0
        )
        if not apply:
            actions_taken.append(f"[DRY-RUN] Would update DD MTree {finding.dd_name}:{finding.mtree_path} retention-lock bounds ({desc}).")
            if should_chain_gov_revert:
                actions_taken.append(
                    f"[DRY-RUN] Would revert Governance lock on already-expired files in {finding.mtree_path}, "
                    "run `nsrim -X`, and start DD `filesys clean start` to reclaim held space."
                )
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=True,
                summary=f"[DRY-RUN] Ready to align DD MTree {finding.mtree_path} ({desc}) to match NetWorker {finding.nw_retention_days}d policy.",
                actions_taken=actions_taken,
                estimated_reclaim_gib=finding.reclaimable_or_blocked_gib,
            )
        if dd_adapter is None:
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=False,
                summary=f"Data Domain adapter '{finding.dd_name}' not found.",
            )
        ok, msg = dd_adapter.set_mtree_retention_lock_bounds(
            finding.mtree_path, min_days=new_min, max_days=new_max
        )
        actions_taken.append(msg)
        all_ok = ok
        if ok and should_chain_gov_revert:
            ok_r, msg_r = dd_adapter.revert_governance_retention_lock(finding.mtree_path)
            actions_taken.append(msg_r)
            all_ok = all_ok and ok_r
            if ok_r:
                ok_n, msg_n = nw.run_nsrim_expire()
                actions_taken.append(msg_n)
                all_ok = all_ok and ok_n
                ok_c, msg_c = dd_adapter.start_filesys_clean()
                actions_taken.append(msg_c)
                all_ok = all_ok and ok_c
        return ImmutabilityResolutionResult(
            resolution_id=res_id,
            finding_id=finding.finding_id,
            action=action,
            dd_name=finding.dd_name,
            mtree_path=finding.mtree_path,
            executed=True,
            ok=all_ok,
            summary=msg + (" + reverted Governance lock on already-expired files & started DD clean." if should_chain_gov_revert and all_ok else ""),
            actions_taken=actions_taken,
            estimated_reclaim_gib=finding.reclaimable_or_blocked_gib if all_ok else 0.0,
        )

    if action == "ALIGN_NW_RETENTION_TO_MTREE":
        if finding.issue_code == "MISMATCH_NW_BELOW_MTREE_MIN" and finding.mtree_min_days is not None:
            target_ret = int(math.ceil(finding.mtree_min_days))
        elif finding.issue_code == "MISMATCH_DD_RETENTION_EXCEEDS_NW" and finding.dd_default_retention_days is not None:
            target_ret = int(math.ceil(finding.dd_default_retention_days))
        elif finding.issue_code == "MISMATCH_NW_ABOVE_MTREE_MAX" and finding.mtree_max_days is not None:
            target_ret = max(1, int(math.floor(finding.mtree_max_days)))
        else:
            target_ret = max(1, int(finding.nw_retention_days))

        matching_scheds = [
            s
            for s in schedules
            if s.policy_name == finding.policy_name and s.workflow_name == finding.workflow_name
        ]
        matching_wfs = [
            w
            for w in workflows
            if w.policy_name == finding.policy_name and w.workflow_name == finding.workflow_name
        ]

        if not apply:
            actions_taken.append(
                f"[DRY-RUN] Would update NetWorker workflow '{finding.policy_name}/{finding.workflow_name}' "
                f"retention from {finding.nw_retention_days}d -> {target_ret}d to match DD MTree {finding.mtree_path}."
            )
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=True,
                summary=actions_taken[0],
                actions_taken=actions_taken,
                estimated_reclaim_gib=0.0,
            )

        all_ok = True
        if matching_scheds:
            for sched in matching_scheds:
                updated = copy.deepcopy(sched)
                updated.retention_days = target_ret
                if updated.browse_days is not None and updated.browse_days > target_ret:
                    updated.browse_days = target_ret
                ok, msg = nw.apply_workflow_schedule(updated)
                actions_taken.append(msg)
                all_ok = all_ok and ok
        elif matching_wfs:
            wf = matching_wfs[0]
            synthesized = WorkflowSchedule(
                policy_name=wf.policy_name,
                workflow_name=wf.workflow_name,
                action_name=wf.action_name,
                clients=list(wf.clients),
                retention_days=target_ret,
                browse_days=target_ret,
                pool_name=wf.pool_name,
                target_dd=wf.target_dd,
            )
            ok, msg = nw.apply_workflow_schedule(synthesized)
            actions_taken.append(msg)
            all_ok = all_ok and ok
        else:
            all_ok = False
            actions_taken.append(
                f"Could not locate NetWorker workflow '{finding.policy_name}/{finding.workflow_name}' to update."
            )
        # Keep in-memory workflow object synchronized when mock/local
        for wf in matching_wfs:
            wf.retention_days = target_ret

        return ImmutabilityResolutionResult(
            resolution_id=res_id,
            finding_id=finding.finding_id,
            action=action,
            dd_name=finding.dd_name,
            mtree_path=finding.mtree_path,
            executed=True,
            ok=all_ok,
            summary=f"Aligned NetWorker '{finding.policy_name}/{finding.workflow_name}' retention to {target_ret}d.",
            actions_taken=actions_taken,
            estimated_reclaim_gib=0.0,
        )

    if action == "EXPIRE_STALE_SNAPSHOTS":
        mt_obj = None
        if dd_adapter is not None:
            for mt in dd_adapter.list_mtree_telemetry():
                if mt.mtree_path == finding.mtree_path:
                    mt_obj = mt
                    break
        snaps = list(mt_obj.stale_snapshots) if mt_obj else []
        if not snaps:
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=True,
                summary=f"No stale snapshots remain on {finding.dd_name}:{finding.mtree_path}.",
                actions_taken=["Verified 0 stale snapshots remaining."],
            )
        if not apply:
            actions_taken.append(
                f"[DRY-RUN] Would expire {len(snaps)} stale snapshot(s) ({', '.join(snaps)}) on {finding.dd_name}:{finding.mtree_path} and trigger `filesys clean start`."
            )
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=True,
                summary=actions_taken[0],
                actions_taken=actions_taken,
                estimated_reclaim_gib=finding.reclaimable_or_blocked_gib,
            )
        assert dd_adapter is not None
        ok1, msg1 = dd_adapter.expire_mtree_snapshots(finding.mtree_path, snaps)
        actions_taken.append(msg1)
        ok2, msg2 = dd_adapter.start_filesys_clean()
        actions_taken.append(msg2)
        return ImmutabilityResolutionResult(
            resolution_id=res_id,
            finding_id=finding.finding_id,
            action=action,
            dd_name=finding.dd_name,
            mtree_path=finding.mtree_path,
            executed=True,
            ok=ok1 and ok2,
            summary=f"Expired {len(snaps)} stale snapshot(s) on {finding.mtree_path} and started DD filesys clean.",
            actions_taken=actions_taken,
            estimated_reclaim_gib=finding.reclaimable_or_blocked_gib if (ok1 and ok2) else 0.0,
        )

    if action == "REVERT_GOVERNANCE_LOCK_AND_CLEAN":
        if not cfg.allow_governance_revert:
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=False,
                summary="Governance retention-lock revert is disabled in config (`immutability_audit.allow_governance_revert = false`).",
            )
        if not apply:
            actions_taken.append(
                f"[DRY-RUN] Would revert Governance lock on expired files in {finding.dd_name}:{finding.mtree_path}, "
                "run NetWorker `nsrim -X`, and start DD `filesys clean start`."
            )
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=True,
                summary=actions_taken[0],
                actions_taken=actions_taken,
                estimated_reclaim_gib=finding.reclaimable_or_blocked_gib,
            )
        if dd_adapter is None:
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=False,
                summary=f"Data Domain adapter '{finding.dd_name}' not found.",
            )
        ok1, msg1 = dd_adapter.revert_governance_retention_lock(finding.mtree_path)
        actions_taken.append(msg1)
        if not ok1:
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=True,
                ok=False,
                summary=msg1,
                actions_taken=actions_taken,
            )
        ok2, msg2 = nw.run_nsrim_expire()
        actions_taken.append(msg2)
        ok3, msg3 = dd_adapter.start_filesys_clean()
        actions_taken.append(msg3)
        return ImmutabilityResolutionResult(
            resolution_id=res_id,
            finding_id=finding.finding_id,
            action=action,
            dd_name=finding.dd_name,
            mtree_path=finding.mtree_path,
            executed=True,
            ok=ok1 and ok2 and ok3,
            summary=(
                f"Reverted Governance lock on expired files in {finding.mtree_path}, ran `nsrim -X`, "
                f"and started DD clean on {finding.dd_name}."
            ),
            actions_taken=actions_taken,
            estimated_reclaim_gib=finding.reclaimable_or_blocked_gib if (ok1 and ok2 and ok3) else 0.0,
        )

    if action == "PURGE_EXPIRED_AND_RUN_NSRIM":
        linked_clients = {
            c
            for wf in workflows
            if wf.target_dd == finding.dd_name and (wf.mtree_name == finding.mtree_path or wf.workflow_name == finding.workflow_name)
            for c in wf.clients
        }
        eligible_ss = [
            s
            for s in stale_savesets
            if s.target_dd == finding.dd_name
            and s.state.lower() in ("expired", "recyclable")
            and not s.dependent_child_ssids
            and (s.retention_expires_at is None or s.retention_expires_at <= now_dt)
            and ((s.mtree_name and s.mtree_name == finding.mtree_path) or (not s.mtree_name and s.client in linked_clients))
        ]
        if not apply:
            actions_taken.append(
                f"[DRY-RUN] Would purge {len(eligible_ss)} expired saveset(s) on {finding.mtree_path}, run `nsrim -X`, and start DD clean."
            )
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=True,
                summary=actions_taken[0],
                actions_taken=actions_taken,
                estimated_reclaim_gib=finding.reclaimable_or_blocked_gib,
            )
        all_ok = True
        for ss in eligible_ss:
            ok_p, msg_p = nw.purge_saveset(ss)
            actions_taken.append(msg_p)
            all_ok = all_ok and ok_p
        ok_n, msg_n = nw.run_nsrim_expire()
        actions_taken.append(msg_n)
        all_ok = all_ok and ok_n
        if dd_adapter is not None:
            ok_c, msg_c = dd_adapter.start_filesys_clean()
            actions_taken.append(msg_c)
            all_ok = all_ok and ok_c
        return ImmutabilityResolutionResult(
            resolution_id=res_id,
            finding_id=finding.finding_id,
            action=action,
            dd_name=finding.dd_name,
            mtree_path=finding.mtree_path,
            executed=True,
            ok=all_ok,
            summary=f"Purged {len(eligible_ss)} expired saveset(s) on {finding.mtree_path}, ran `nsrim -X`, and started DD clean.",
            actions_taken=actions_taken,
            estimated_reclaim_gib=finding.reclaimable_or_blocked_gib if all_ok else 0.0,
        )

    if action in ("RECONCILE_ORPHANED_FILES", "TRIGGER_DD_FILESYS_CLEAN"):
        if not apply:
            verb = "run `nsrim -X` + `filesys clean start`" if action == "RECONCILE_ORPHANED_FILES" else "trigger `filesys clean start`"
            actions_taken.append(f"[DRY-RUN] Would {verb} on {finding.dd_name} for {finding.mtree_path}.")
            return ImmutabilityResolutionResult(
                resolution_id=res_id,
                finding_id=finding.finding_id,
                action=action,
                dd_name=finding.dd_name,
                mtree_path=finding.mtree_path,
                executed=False,
                ok=True,
                summary=actions_taken[0],
                actions_taken=actions_taken,
                estimated_reclaim_gib=finding.reclaimable_or_blocked_gib,
            )
        all_ok = True
        if action == "RECONCILE_ORPHANED_FILES":
            ok_n, msg_n = nw.run_nsrim_expire()
            actions_taken.append(msg_n)
            all_ok = all_ok and ok_n
        if dd_adapter is not None:
            ok_c, msg_c = dd_adapter.start_filesys_clean()
            actions_taken.append(msg_c)
            all_ok = all_ok and ok_c
        else:
            all_ok = False
            actions_taken.append(f"Data Domain adapter '{finding.dd_name}' not found.")
        return ImmutabilityResolutionResult(
            resolution_id=res_id,
            finding_id=finding.finding_id,
            action=action,
            dd_name=finding.dd_name,
            mtree_path=finding.mtree_path,
            executed=True,
            ok=all_ok,
            summary=f"Executed {action} on {finding.dd_name}:{finding.mtree_path}.",
            actions_taken=actions_taken,
            estimated_reclaim_gib=finding.reclaimable_or_blocked_gib if all_ok else 0.0,
        )

    # Advisory / non-auto-resolvable findings (e.g. WAIT_COMPLIANCE_UNLOCK, SYNC_OR_INSPECT_REPLICATION, INSPECT_DEPENDENCY_CHAIN)
    return ImmutabilityResolutionResult(
        resolution_id=res_id,
        finding_id=finding.finding_id,
        action=action,
        dd_name=finding.dd_name,
        mtree_path=finding.mtree_path,
        executed=False,
        ok=False,
        summary=(
            f"Finding {finding.finding_id} ({finding.issue_code}) requires manual operator verification "
            f"({action}); see resolution runbook steps."
        ),
        actions_taken=list(finding.resolution_steps),
        estimated_reclaim_gib=0.0,
    )


def resolve_all_immutability_findings(
    findings: list[ImmutabilityFinding],
    nw: NetWorkerAdapter,
    dd_adapters_by_name: dict[str, DataDomainAdapter],
    workflows: list[WorkflowTree],
    schedules: list[WorkflowSchedule],
    stale_savesets: list[StaleSaveset],
    cfg: ImmutabilityAuditConfig,
    now: datetime | None = None,
    apply: bool = False,
) -> list[ImmutabilityResolutionResult]:
    """Resolve all auto-resolvable immutability/stalled-cleanup findings safely in deterministic order.

    Order:
      1. Policy mismatches first (so future locks align)
      2. Stale snapshots & expired savesets & Governance reverts
      3. Orphan reconciliation & DD filesys clean last
    """
    priority = {
        "ALIGN_MTREE_MIN_MAX": 1,
        "ALIGN_NW_RETENTION_TO_MTREE": 1,
        "EXPIRE_STALE_SNAPSHOTS": 2,
        "PURGE_EXPIRED_AND_RUN_NSRIM": 3,
        "REVERT_GOVERNANCE_LOCK_AND_CLEAN": 4,
        "RECONCILE_ORPHANED_FILES": 5,
        "TRIGGER_DD_FILESYS_CLEAN": 6,
    }
    ordered = sorted(findings, key=lambda f: (priority.get(f.resolution_action, 99), f.finding_id))
    results: list[ImmutabilityResolutionResult] = []
    for f in ordered:
        if not f.can_auto_resolve:
            continue
        results.append(
            resolve_immutability_finding(
                finding=f,
                nw=nw,
                dd_adapters_by_name=dd_adapters_by_name,
                workflows=workflows,
                schedules=schedules,
                stale_savesets=stale_savesets,
                cfg=cfg,
                now=now,
                apply=apply,
            )
        )
    return results
