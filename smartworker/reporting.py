"""Human-readable deterministic calculation & dry-run report renderer."""

from __future__ import annotations

from smartworker.models import RunReport


def render_text_report(report: RunReport) -> str:
    """Render a transparent, formula-backed text report for CLI output."""
    lines: list[str] = []
    banner = "DRY-RUN SIMULATION (NO CHANGES APPLIED)" if report.mode == "dry_run" else "LIVE APPLY EXECUTION"
    lines.append("=" * 96)
    lines.append(f" SmartWorker Run Report | {banner}")
    lines.append(f" Run ID: {report.run_id} | Started: {report.started_at.isoformat()}")
    lines.append("=" * 96)

    if report.aborted_reason:
        lines.append(f"\n[ABORTED] {report.aborted_reason}")
        return "\n".join(lines)

    # 0. Operational Incident Advisories (Read-Only DD / Stuck Zombie Jobs / Restart NetWorker Suggestion)
    if report.incidents:
        lines.append("\n[!] INCIDENT ADVISORIES & OPERATOR RUNBOOK")
        for inc in report.incidents:
            lines.append(f"  *** [{inc.severity}] {inc.title} ({inc.incident_code}) ***")
            lines.append(f"      Recommended Action: {inc.recommended_action}")
            lines.append(f"      Summary: {inc.summary}")
            if inc.readonly_devices:
                lines.append(f"      Read-Only Devices: {', '.join(inc.readonly_devices)}")
            if inc.stuck_job_ids:
                lines.append(f"      Stuck/Zombie Jobs: {', '.join(inc.stuck_job_ids)}")
            if inc.runbook_steps:
                lines.append("      Recommended Runbook:")
                for idx, step in enumerate(inc.runbook_steps, start=1):
                    lines.append(f"        {idx}. {step}")

    # 1. Data Domain Capacity: Before vs. Projected After (All 3 Relief Tiers)
    lines.append("\n[1] DATA DOMAIN CAPACITY & DETERMINISTIC PROJECTION (Before -> After Play)")
    lines.append(
        f"  {'DD':<6} {'Mode':<5} {'Total':>8} {'Used':>8} {'Used%':>6} "
        f"{'Clean':>7} {'Pend':>7} {'Purge':>7} {'Cloud':>7} {'Eff%':>6} {'Imm%':>6} {'Final%':>7} {'CloudTier':>14}"
    )
    lines.append("  " + "-" * 102)
    backend_map = {d.name: d.source_backend for d in report.dd_statuses}
    for p in report.dd_projections:
        cloud_str = (
            f"{p.cloud_used_pct_before:.1f}%->{p.cloud_used_pct_after:.1f}%"
            if (p.cloud_used_pct_before is not None and p.cloud_used_pct_after is not None)
            else "n/a"
        )
        lines.append(
            f"  {p.name:<6} {backend_map.get(p.name, '?'):<5} {p.total_gib:>8.0f} {p.current_used_gib:>8.0f} "
            f"{p.current_used_pct:>5.1f}% {p.cleanable_gib:>7.0f} {p.existing_pending_reclaim_gib:>7.0f} "
            f"{p.cleanup_reclaim_gib:>7.0f} {p.cloud_offload_relief_gib:>7.0f} "
            f"{p.effective_used_pct:>5.1f}% {p.projected_immediate_pct:>5.1f}% "
            f"{p.projected_after_reclaim_pct:>6.1f}% {cloud_str:>14}"
        )
    for note in report.notes:
        lines.append(f"  Note: {note}")

    # 2. Drift & Pending Reclamation Sync
    lines.append("\n[2] STATE RECONCILIATION (Admin Drift & Pending Reclaims)")
    if not report.drift_events and report.reclaimed_pending_count == 0:
        lines.append("  No out-of-band admin drift detected; 0 pending reclaims matured this run.")
    else:
        if report.reclaimed_pending_count:
            lines.append(f"  Matured/resolved pending reclaims: {report.reclaimed_pending_count}")
        for ev in report.drift_events:
            lines.append(f"  - [DRIFT] {ev.note}")

    # 3. Failed Jobs & Smart Auto-Retry
    lines.append("\n[3] FAILED JOB CLASSIFICATION & AUTO-RETRY")
    if not report.retry_decisions:
        lines.append("  No failed jobs in lookback window.")
    else:
        for d in report.retry_decisions:
            exec_tag = ""
            if report.mode == "dry_run" and d.decision == "RETRY":
                exec_tag = " [WOULD RETRY]"
            elif d.executed:
                exec_tag = f" [EXECUTED ok={d.execution_ok}: {d.execution_message}]"
            lines.append(
                f"  - {d.job_id} | {d.tree_id} ({d.client}) -> {d.decision}{exec_tag}"
            )
            lines.append(f"      Category={d.category} Rule={d.matched_rule_id or 'none'}")
            lines.append(f"      Reason: {d.reason}")

    # 4. Full Backup Growth Anomalies & Drill-Down
    lines.append("\n[4] FULL BACKUP GROWTH ANOMALIES & VM / FILE DRILL-DOWN")
    if not report.growth_anomalies:
        lines.append("  All tracked full backups are within steady/linear baselines.")
    else:
        for a in report.growth_anomalies:
            lines.append(
                f"  - [{a.anomaly_type}] {a.object_key} (workflow={a.workflow_name}, dd={a.target_dd})"
            )
            lines.append(f"      {a.reason}")
            if a.top_contributors:
                lines.append("      Top Contributors (prev -> latest):")
                for c in a.top_contributors:
                    lines.append(
                        f"        * [{c.status}] {c.path}: "
                        f"{c.previous_gib:.1f} -> {c.current_gib:.1f} GiB (+{c.delta_gib:.1f} GiB)"
                    )

    # 5. Tier 1: Stale / Expired / Aborted Cleanup & DD Cleaning
    lines.append("\n[5] TIER 1 RELIEF: STALE / EXPIRED / ABORTED CLEANUP & DD CLEANING")
    if not report.cleanup_decisions and not report.maintenance_actions:
        lines.append("  No stale/expired savesets or cleaning triggers needed.")
    else:
        for c in report.cleanup_decisions:
            tag = ""
            if c.decision == "PURGE":
                tag = " [WOULD PURGE]" if report.mode == "dry_run" else f" [PURGED ok={c.execution_ok}: {c.execution_message}]"
            lines.append(
                f"  - [{c.decision}] {c.ssid}/{c.cloneid} | {c.client}:{c.saveset_name} "
                f"(state={c.state}, age={c.age_hours:.1f}h, ~{c.estimated_reclaim_gib:.1f} GiB){tag}"
            )
            lines.append(f"      Reason: {c.reason}")
        for m in report.maintenance_actions:
            if m.action_type == "DD_DATA_MOVEMENT":
                continue
            tag = " [WOULD RUN]" if report.mode == "dry_run" else f" [RAN ok={m.execution_ok}: {m.execution_message}]"
            lines.append(
                f"  - [{m.action_type}] target={m.target} (expected_reclaim=~{m.expected_reclaim_gib:.1f} GiB){tag}"
            )
            lines.append(f"      Reason: {m.reason}")

    # 6. Tier 2: Cloud Tier Offload (Oldest Objects First)
    lines.append("\n[6] TIER 2 RELIEF: CLOUD TIER OFFLOAD (Oldest Objects First)")
    dm_actions = [m for m in report.maintenance_actions if m.action_type == "DD_DATA_MOVEMENT"]
    if not report.cloud_tier_decisions and not dm_actions:
        lines.append("  No Active Tier -> Cloud Tier offload required.")
    else:
        for ct in report.cloud_tier_decisions:
            tag = ""
            if ct.decision == "MOVE_TO_CLOUD":
                tag = (
                    f" [WOULD MOVE -> {ct.cloud_target}]"
                    if report.mode == "dry_run"
                    else f" [MOVED ok={ct.execution_ok}: {ct.execution_message}]"
                )
            lines.append(
                f"  - [{ct.decision}] {ct.ssid}/{ct.cloneid} | {ct.client}:{ct.saveset_name} "
                f"(age={ct.age_days}d, ~{ct.estimated_active_relief_gib:.1f} GiB){tag}"
            )
            lines.append(
                f"      Impact: {ct.source_dd} Active {ct.active_pct_before:.1f}% -> {ct.active_pct_after:.1f}% | "
                f"Cloud {ct.cloud_pct_before:.1f}% -> {ct.cloud_pct_after:.1f}%"
            )
            lines.append(f"      Reason: {ct.reason}")
        for m in dm_actions:
            tag = " [WOULD RUN]" if report.mode == "dry_run" else f" [RAN ok={m.execution_ok}: {m.execution_message}]"
            lines.append(
                f"  - [{m.action_type}] target={m.target} (offload=~{m.expected_reclaim_gib:.1f} GiB){tag}"
            )
            lines.append(f"      Reason: {m.reason}")

    # 7. Tier 3: Cross-DD Workflow Steering
    lines.append("\n[7] TIER 3 RELIEF: DATA DOMAIN STEERING CANDIDATE CALCULATIONS")
    if not report.steering_evaluations:
        lines.append("  No cross-DD workflow steering required (Active Tier within threshold after Tier 1 & Tier 2).")
    else:
        for ev in report.steering_evaluations:
            action_tag = ""
            if ev.decision == "SELECTED":
                if report.mode == "dry_run":
                    action_tag = f" [WOULD MOVE -> {ev.target_dd}/{ev.target_pool}]"
                else:
                    action_tag = f" [MOVED ok={ev.execution_ok}: {ev.execution_message}]"
            lines.append(
                f"  - [{ev.decision}] {ev.tree_id} (ret={ev.retention_days}d){action_tag}"
            )
            lines.append(
                f"      Math: source_post_comp={ev.current_source_post_comp_gib:.1f} GiB | "
                f"cold_start_init={ev.projected_target_initial_gib:.1f} GiB | "
                f"target_add_with_margin=+{ev.projected_target_add_gib:.1f} GiB"
            )
            lines.append(
                f"      Impact: {ev.source_dd} eff {ev.source_effective_pct_before:.1f}% -> "
                f"{ev.source_effective_pct_after:.1f}% | "
                f"{ev.target_dd} {ev.target_pct_before:.1f}% -> {ev.target_pct_after:.1f}%"
            )
            lines.append(f"      Reason: {ev.reason}")

    # 8. Schedule Audit: Conflicts (False-Positive Failures), Merge Blueprints & Coverage/Retention Gaps
    lines.append(
        f"\n[8] SCHEDULE AUDIT: CONFLICTS, MERGE SUGGESTIONS & RETENTION GAPS "
        f"(scanned={report.schedules_scanned})"
    )
    if (
        not report.schedule_conflicts
        and not report.schedule_merge_suggestions
        and not report.schedule_gaps
    ):
        lines.append("  All scanned backup schedules are conflict-free and meet >=2 Full retention & daily coverage rules.")
    else:
        if report.schedule_conflicts:
            lines.append(f"  -- Schedule Conflicts ({len(report.schedule_conflicts)}) --")
            for c in report.schedule_conflicts:
                fp_tag = f" [FALSE-POSITIVE JOBS: {', '.join(c.false_positive_job_ids)}]" if c.false_positive_job_ids else ""
                lines.append(
                    f"  - [{c.severity}][{c.conflict_type}] {c.conflict_id} | client={c.client} ({c.saveset_scope}){fp_tag}"
                )
                lines.append(f"      Overlap: {c.workflow_a} <-> {c.workflow_b} | window={c.overlap_window}")
                lines.append(f"      Summary: {c.summary}")

        if report.schedule_merge_suggestions:
            lines.append(f"  -- Suggested Merged Schedules ({len(report.schedule_merge_suggestions)}) --")
            for m in report.schedule_merge_suggestions:
                lines.append(
                    f"  - [{m.strategy}] {m.suggestion_id} | client={m.client} -> '{m.proposed_workflow_name}' "
                    f"(retention={m.proposed_retention_days}d, eliminates {m.eliminated_conflicts} conflict(s))"
                )
                lines.append(f"      Rationale: {m.rationale}")
                if m.hourly_cadence:
                    lines.append(f"      Hourly Coverage: {m.hourly_cadence}")
                for day_k, spec in m.proposed_schedule_matrix.items():
                    lines.append(f"        * {day_k.upper():<16}: {spec}")
                for idx, step in enumerate(m.implementation_steps, start=1):
                    lines.append(f"        {idx}. {step}")

        if report.schedule_gaps:
            lines.append(f"  -- Coverage & Retention Gaps ({len(report.schedule_gaps)}) --")
            for g in report.schedule_gaps:
                ret_tag = (
                    f" (current={g.current_retention_days}d -> recommend>={g.recommended_retention_days}d)"
                    if g.current_retention_days is not None and g.recommended_retention_days is not None
                    else ""
                )
                lines.append(f"  - [{g.severity}][{g.gap_type}] {g.gap_id} | client={g.client}{ret_tag}")
                lines.append(f"      Title: {g.title}")
                lines.append(f"      Summary: {g.summary}")
                lines.append(f"      Fix: {g.recommendation}")

    # 9. Backup File-Size & Timestamp Verification (4-Quadrant Truth Check)
    if report.backup_verifications:
        lines.append("\n[9] BACKUP FILE-SIZE & TIMESTAMP VERIFICATION (4-Quadrant Truth Check)")
        for v in report.backup_verifications:
            ts_str = v.latest_file_timestamp.strftime("%Y-%m-%d %H:%M UTC") if v.latest_file_timestamp else "none"
            size_gib = v.total_file_bytes / (1024.0 ** 3)
            lines.append(
                f"  - [{v.severity}][{v.verdict}] {v.client}:{v.saveset_name} (job={v.job_id}, "
                f"NW={v.nw_reported_status}, files={v.nonzero_file_count}/{v.file_count}, "
                f"size={size_gib:.2f} GiB, latest_ts={ts_str})"
            )
            lines.append(f"      {v.summary}")

    # 10. 14-Day Policy Backup Size Trending
    if report.policy_trends:
        days_w = report.policy_trends[0].days_window
        lines.append(f"\n[10] {days_w}-DAY POLICY BACKUP SIZE TRENDING")
        lines.append(
            f"  {'Policy':<18} {'Scheds':>6} {'Clients':>7} {'Latest':>9} {'Avg/Day':>9} {'Peak':>9} "
            f"{'14d Total':>10} {'PostComp':>9} {'Trend':>10}"
        )
        lines.append("  " + "-" * 96)
        for pt in report.policy_trends:
            arrow = "^" if pt.trend_direction == "up" else ("v" if pt.trend_direction == "down" else "=")
            lines.append(
                f"  {pt.policy_name:<18} {pt.schedule_count:>6} {pt.clients_count:>7} "
                f"{pt.latest_day_logical_gib:>8.1f}G {pt.avg_daily_logical_gib:>8.1f}G "
                f"{pt.peak_daily_logical_gib:>8.1f}G {pt.total_window_logical_gib:>9.1f}G "
                f"{pt.total_window_post_comp_gib:>8.1f}G {arrow}{pt.delta_pct_vs_avg:>+6.1f}%"
            )

    # 11. Compression Consistency Audit (e.g., 1x vs 30x Peers)
    if report.compression_anomalies:
        lines.append(f"\n[11] COMPRESSION CONSISTENCY AUDIT ({len(report.compression_anomalies)} flagged)")
        for ca in report.compression_anomalies:
            imm_tag = f" [IMMUTABLE:{ca.retention_lock_mode.upper()}]" if ca.immutability_enabled else ""
            target = f"{ca.dd_name}:{ca.mtree_path}" if ca.scope == "mtree" else f"{ca.client}:{ca.saveset_name}"
            lines.append(
                f"  - [{ca.severity}][{ca.issue_code}] {ca.anomaly_id} | {target}{imm_tag} | "
                f"actual={ca.actual_comp_ratio:.2f}x vs peer_median={ca.peer_median_comp_ratio:.1f}x "
                f"(wasted ~{ca.wasted_post_comp_gib:,.1f} GiB)"
            )
            lines.append(f"      Summary: {ca.summary}")
            for act in ca.recommended_actions[:2]:
                lines.append(f"      Fix: {act}")

    # 12. Immutability (MTree Retention Lock) Policy Mismatch & Stalled MTree Cleanup Audit
    if report.immutability_findings:
        mismatches = [f for f in report.immutability_findings if f.category == "POLICY_MISMATCH"]
        stalled = [f for f in report.immutability_findings if f.category == "MATCH_CLEANUP_STALLED"]
        lines.append(
            f"\n[12] IMMUTABILITY & MTREE CLEANUP AUDIT "
            f"(mismatches={len(mismatches)}, match_but_stalled={len(stalled)})"
        )
        for f in report.immutability_findings:
            min_s = f"{f.mtree_min_days:g}d" if f.mtree_min_days is not None else "n/a"
            max_s = f"{f.mtree_max_days:g}d" if f.mtree_max_days is not None else "n/a"
            lines.append(
                f"  - [{f.severity}][{f.category}][{f.issue_code}] {f.finding_id} | "
                f"{f.dd_name}:{f.mtree_path} (mode={f.retention_lock_mode}, NW={f.nw_retention_days}d, "
                f"DD min..max={min_s}..{max_s}, blocked=~{f.reclaimable_or_blocked_gib:,.1f} GiB)"
            )
            lines.append(f"      Summary: {f.summary}")
            lines.append(
                f"      Resolution: {f.resolution_action} (auto_resolve={f.can_auto_resolve})"
            )
            if f.exact_commands:
                lines.append(f"      Commands: {' ; '.join(f.exact_commands[:3])}")

    lines.append("\n" + "=" * 96)
    return "\n".join(lines)
