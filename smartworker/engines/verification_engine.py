"""Backup File-Size/Timestamp Truth Verification Engine & 14-Day Policy Trending Engine.

1. Backup Verification (Never Trust NetWorker Status Alone):
   Inspects actual Client File Index (CFI / `nsrinfo` / REST `/backups/{ssid}/files`) entries
   to confirm file existence, non-zero byte size, and file timestamps:
     - NW=success & non-zero file(s) found  -> CONFIRMED_SUCCESS         (OK)
     - NW=success & no file / 0 bytes       -> WARN_SUCCESS_NO_FILE      (WARNING — warn, not necessarily a hard outage)
     - NW=failed  & non-zero file(s) found  -> WARN_FAIL_BUT_FILE_EXISTS (WARNING — warn, do NOT assume safe)
     - NW=failed  & no file / 0 bytes       -> CONFIRMED_ISSUE           (CRITICAL — confirmed backup failure!)

2. 14-Day (2-Week) Policy / Tenant Backup Size Trending:
   Aggregates logical & post-comp backup volumes per Protection Policy across a rolling 14-day window
   for the dashboard trend charts and tenant comparisons.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from smartworker.models import (
    BackupJobOutcome,
    BackupVerificationResult,
    PolicyTrendDayPoint,
    PolicyTrendSummary,
    SavesetRecord,
    WorkflowSchedule,
)

if TYPE_CHECKING:
    from smartworker.adapters.base import NetWorkerAdapter


def _fmt_bytes(num_bytes: int) -> str:
    if num_bytes <= 0:
        return "0 B"
    gib = num_bytes / (1024.0 ** 3)
    if gib >= 0.1:
        return f"{gib:.2f} GiB"
    mib = num_bytes / (1024.0 ** 2)
    if mib >= 0.1:
        return f"{mib:.2f} MiB"
    kib = num_bytes / 1024.0
    if kib >= 0.1:
        return f"{kib:.1f} KiB"
    return f"{num_bytes} B"


def verify_backup_outcomes(
    nw: NetWorkerAdapter,
    outcomes: list[BackupJobOutcome],
    now: datetime | None = None,
) -> list[BackupVerificationResult]:
    """Cross-check NetWorker job status against actual backed-up file sizes & timestamps."""
    results: list[BackupVerificationResult] = []
    for job in outcomes:
        nw_ok = job.nw_status.strip().lower() in ("success", "succeeded", "completed", "ok")
        entries = []
        if job.ssid:
            try:
                entries = nw.get_file_index_entries(job.client, job.saveset_name, job.ssid)
            except Exception:
                entries = []

        file_count = len(entries)
        nonzero_entries = [e for e in entries if e.size_bytes > 0]
        nonzero_count = len(nonzero_entries)
        total_bytes = sum(max(0, int(e.size_bytes)) for e in entries)
        mtimes = [e.mtime for e in entries if e.mtime is not None]
        latest_mtime = max(mtimes) if mtimes else (job.completed_at if nonzero_count > 0 else None)

        has_valid_nonzero_file = nonzero_count > 0 and total_bytes > 0
        sample_files = [
            f"{e.path} ({_fmt_bytes(e.size_bytes)}, ts={e.mtime.strftime('%Y-%m-%d %H:%M UTC') if e.mtime else 'n/a'})"
            for e in sorted(entries, key=lambda x: x.size_bytes, reverse=True)[:5]
        ]

        ts_label = latest_mtime.strftime("%Y-%m-%d %H:%M UTC") if latest_mtime else "none"
        size_label = _fmt_bytes(total_bytes)

        if nw_ok and has_valid_nonzero_file:
            verdict = "CONFIRMED_SUCCESS"
            severity = "OK"
            summary = (
                f"Verified: NetWorker reported SUCCESS and {nonzero_count} non-zero file(s) "
                f"({size_label}, latest ts={ts_label}) exist in saveset '{job.ssid}'."
            )
        elif nw_ok and not has_valid_nonzero_file:
            verdict = "WARN_SUCCESS_NO_FILE"
            severity = "WARNING"
            reason_detail = (
                f"found {file_count} file(s) all with 0 bytes"
                if file_count > 0
                else "no files found in saveset index"
            )
            summary = (
                f"Warning (not confirmed outage): NetWorker reported SUCCESS for '{job.client}:{job.saveset_name}', "
                f"but {reason_detail} (total={size_label}). May be a normal zero-change incremental OR a silent "
                "false-positive success — inspect before assuming protected."
            )
        elif (not nw_ok) and has_valid_nonzero_file:
            verdict = "WARN_FAIL_BUT_FILE_EXISTS"
            severity = "WARNING"
            summary = (
                f"Warning (do NOT assume safe): NetWorker reported FAILED ({job.error_message or 'job failed'}), "
                f"yet {nonzero_count} non-zero file(s) ({size_label}, latest ts={ts_label}) exist in saveset '{job.ssid}'. "
                "Could be a partial backup, post-script failure, or overlapping schedule — verify file completeness."
            )
        else:
            verdict = "CONFIRMED_ISSUE"
            severity = "CRITICAL"
            summary = (
                f"CONFIRMED BACKUP ISSUE: NetWorker reported FAILED ({job.error_message or 'job failed'}) "
                f"AND no valid non-zero backup file exists (files={file_count}, total={size_label}). "
                "Zero usable recovery data written — immediate remediation required!"
            )

        results.append(
            BackupVerificationResult(
                job_id=job.job_id,
                policy_name=job.policy_name,
                workflow_name=job.workflow_name,
                client=job.client,
                saveset_name=job.saveset_name,
                ssid=job.ssid,
                nw_reported_status="success" if nw_ok else "failed",
                file_count=file_count,
                nonzero_file_count=nonzero_count,
                total_file_bytes=total_bytes,
                latest_file_timestamp=latest_mtime,
                backup_timestamp=job.completed_at,
                has_valid_nonzero_file=has_valid_nonzero_file,
                verdict=verdict,
                severity=severity,
                summary=summary,
                sample_files=sample_files,
            )
        )

    # Sort highest severity first: CRITICAL -> WARNING -> OK
    order = {"CRITICAL": 0, "WARNING": 1, "OK": 2}
    results.sort(key=lambda r: (order.get(r.severity, 9), r.client, r.job_id))
    return results


def compute_policy_trends(
    savesets: list[SavesetRecord],
    schedules: list[WorkflowSchedule],
    days: int = 14,
    now: datetime | None = None,
    default_comp_ratio: float = 3.0,
) -> list[PolicyTrendSummary]:
    """Compute 14-day (2-week) backup schedule size trends grouped by Protection Policy."""
    now_dt = now or datetime.now(timezone.utc)
    days = max(1, min(90, int(days)))
    date_keys = [
        (now_dt - timedelta(days=(days - 1 - i))).strftime("%Y-%m-%d")
        for i in range(days)
    ]
    date_set = set(date_keys)

    # Metadata from schedules per policy
    policy_wfs: dict[str, set[str]] = defaultdict(set)
    policy_clients: dict[str, set[str]] = defaultdict(set)
    policy_sched_count: dict[str, int] = defaultdict(int)
    for s in schedules:
        pol = s.policy_name or "Unassigned"
        if s.enabled:
            policy_sched_count[pol] += 1
        policy_wfs[pol].add(s.workflow_name)
        for c in s.clients:
            policy_clients[pol].add(c)

    # Daily totals per policy
    buckets: dict[str, dict[str, list[float]]] = defaultdict(lambda: {d: [0.0, 0.0, 0.0] for d in date_keys})
    for ss in savesets:
        pol = ss.policy_name or "Unassigned"
        day_k = ss.completed_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
        if day_k not in date_set:
            continue
        post = ss.post_comp_gib if ss.post_comp_gib is not None else (ss.logical_gib / max(default_comp_ratio, 1.0))
        buckets[pol][day_k][0] += ss.logical_gib
        buckets[pol][day_k][1] += post
        buckets[pol][day_k][2] += 1.0
        if ss.workflow_name:
            policy_wfs[pol].add(ss.workflow_name)
        if ss.client:
            policy_clients[pol].add(ss.client)

    all_policies = sorted(set(buckets.keys()) | set(policy_sched_count.keys()))
    summaries: list[PolicyTrendSummary] = []

    for pol in all_policies:
        pol_buckets = buckets[pol]
        daily_pts: list[PolicyTrendDayPoint] = []
        active_vals: list[float] = []
        total_log = 0.0
        total_post = 0.0

        for dk in date_keys:
            log_g, post_g, cnt = pol_buckets[dk]
            daily_pts.append(
                PolicyTrendDayPoint(
                    date=dk,
                    logical_gib=round(log_g, 2),
                    post_comp_gib=round(post_g, 2),
                    backup_count=int(cnt),
                )
            )
            total_log += log_g
            total_post += post_g
            if log_g > 0:
                active_vals.append(log_g)

        avg_daily = (total_log / days) if days > 0 else 0.0
        peak_daily = max((p.logical_gib for p in daily_pts), default=0.0)
        latest_day = daily_pts[-1].logical_gib if daily_pts else 0.0

        # Compare second half (last 7d) vs first half (prev 7d) for clean 2-week trend direction
        mid = max(1, len(daily_pts) // 2)
        first_half = sum(p.logical_gib for p in daily_pts[:mid])
        second_half = sum(p.logical_gib for p in daily_pts[mid:])
        if first_half > 0:
            delta_pct = ((second_half - first_half) / first_half) * 100.0
        elif second_half > 0:
            delta_pct = 100.0
        else:
            delta_pct = 0.0

        if delta_pct >= 10.0:
            direction = "up"
        elif delta_pct <= -10.0:
            direction = "down"
        else:
            direction = "stable"

        summaries.append(
            PolicyTrendSummary(
                policy_name=pol,
                workflows=sorted(policy_wfs[pol]),
                clients_count=len(policy_clients[pol]),
                schedule_count=policy_sched_count[pol],
                days_window=days,
                latest_day_logical_gib=round(latest_day, 2),
                avg_daily_logical_gib=round(avg_daily, 2),
                peak_daily_logical_gib=round(peak_daily, 2),
                total_window_logical_gib=round(total_log, 2),
                total_window_post_comp_gib=round(total_post, 2),
                delta_pct_vs_avg=round(delta_pct, 1),
                trend_direction=direction,
                daily_points=daily_pts,
            )
        )

    summaries.sort(key=lambda s: s.total_window_logical_gib, reverse=True)
    return summaries
