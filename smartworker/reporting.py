"""Human-readable deterministic calculation & dry-run report renderer."""

from __future__ import annotations

from smartworker.models import RunReport


def render_text_report(report: RunReport) -> str:
    """Render a transparent, formula-backed text report for CLI output."""
    lines: list[str] = []
    banner = "DRY-RUN SIMULATION (NO CHANGES APPLIED)" if report.mode == "dry_run" else "LIVE APPLY EXECUTION"
    lines.append("=" * 88)
    lines.append(f" SmartWorker Run Report | {banner}")
    lines.append(f" Run ID: {report.run_id} | Started: {report.started_at.isoformat()}")
    lines.append("=" * 88)

    if report.aborted_reason:
        lines.append(f"\n[ABORTED] {report.aborted_reason}")
        return "\n".join(lines)

    # 1. Data Domain Capacity: Before vs. Projected After
    lines.append("\n[1] DATA DOMAIN CAPACITY & DETERMINISTIC PROJECTION (Before -> After Play)")
    lines.append(
        f"  {'DD':<8} {'Backend':<7} {'Total GiB':>10} {'Used GiB':>10} {'Used%':>6} "
        f"{'Cleanable':>10} {'Pending':>9} {'Eff%':>6} {'ImmAfter%':>10} {'AfterClean%':>12}"
    )
    lines.append("  " + "-" * 96)
    backend_map = {d.name: d.source_backend for d in report.dd_statuses}
    for p in report.dd_projections:
        lines.append(
            f"  {p.name:<8} {backend_map.get(p.name, '?'):<7} {p.total_gib:>10.1f} {p.current_used_gib:>10.1f} "
            f"{p.current_used_pct:>5.1f}% {p.cleanable_gib:>10.1f} {p.existing_pending_reclaim_gib:>9.1f} "
            f"{p.effective_used_pct:>5.1f}% {p.projected_immediate_pct:>9.1f}% {p.projected_after_reclaim_pct:>11.1f}%"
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

    # 5. Steering Candidate Evaluations (Every Selected & Skipped Calculation)
    lines.append("\n[5] DATA DOMAIN STEERING CANDIDATE CALCULATIONS")
    if not report.steering_evaluations:
        lines.append("  No steering candidates evaluated.")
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

    lines.append("\n" + "=" * 88)
    return "\n".join(lines)
