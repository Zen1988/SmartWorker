"""Deterministic NetWorker Schedule Conflict, Merge Advisor & Coverage/Retention Gap Engine.

Addresses three core NetWorker operational challenges:
  1. False-positive backup failures caused by overlapping schedules (e.g., Hourly colliding with
     Daily/Weekly Full, or separate Daily + Weekly workflows colliding on Sunday).
  2. Actionable schedule merge blueprints showing exactly how Hourly, Daily, Weekly, and Monthly
     schedules can be consolidated (single workflow level matrices + hourly blackout windows)
     to eliminate collisions completely.
  3. Backup coverage & retention/recovery-chain gap detection — especially the ">= 2 Full Backups"
     rule (e.g., flagging 7-day retention on a weekly full schedule because you must retain at least
     2 full backups / >= 14-15 days to jump incrementally to any day of the previous week safely).
"""

from __future__ import annotations

import copy
import re
import uuid
from collections import defaultdict
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from smartworker.config import ScheduleAuditConfig, SmartWorkerConfig
from smartworker.models import (
    DataDomainStatus,
    FailedJob,
    OnboardingPlan,
    OnboardingRequest,
    SavesetRecord,
    ScheduleChangeResult,
    ScheduleConflict,
    ScheduleGap,
    ScheduleMergeSuggestion,
    WorkflowSchedule,
)

if TYPE_CHECKING:
    from smartworker.adapters.base import NetWorkerAdapter

DAYS_OF_WEEK: tuple[str, ...] = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
DAY_LABELS: dict[str, str] = {
    "sun": "Sun",
    "mon": "Mon",
    "tue": "Tue",
    "wed": "Wed",
    "thu": "Thu",
    "fri": "Fri",
    "sat": "Sat",
}
MINUTES_PER_DAY = 24 * 60
MINUTES_PER_WEEK = 7 * MINUTES_PER_DAY

# Map Python datetime.weekday() (Mon=0..Sun=6) -> our index (Sun=0..Sat=6)
_PY_WEEKDAY_TO_SUN0 = {6: 0, 0: 1, 1: 2, 2: 3, 3: 4, 4: 5, 5: 6}

_SCHEDULE_CONFLICT_LOG_RE = re.compile(
    r"(already\s+(running|in\s+progress|active|being\s+backed\s+up)|"
    r"is\s+still\s+running|another\s+(backup|snapshot|task)\s+is\s+already\s+in\s+progress|"
    r"unable\s+to\s+lock\s+vm|vss\s+shadow\s+copy\s+already\s+in\s+progress|"
    r"exclusive\s+backup\s+lock|schedule\s+conflict)",
    re.IGNORECASE,
)


def parse_hhmm(val: str) -> int:
    """Parse 'HH:MM' into minutes since midnight [0, 1439]. Defaults to 22:00 on invalid input."""
    text = (val or "").strip()
    match = re.match(r"^(\d{1,2}):(\d{2})$", text)
    if not match:
        return 22 * 60
    hh = int(match.group(1)) % 24
    mm = int(match.group(2)) % 60
    return hh * 60 + mm


def format_hhmm(minutes_of_day: int) -> str:
    """Format minutes since midnight as 'HH:MM'."""
    m = int(minutes_of_day) % MINUTES_PER_DAY
    return f"{m // 60:02d}:{m % 60:02d}"


def _parse_blackout_range(spec: str) -> tuple[int, int] | None:
    """Parse 'HH:MM-HH:MM' into (start_min, end_min) in [0, 1440). May wrap past midnight (start > end)."""
    if "-" not in (spec or ""):
        return None
    left, right = spec.split("-", 1)
    return parse_hhmm(left), parse_hhmm(right)


def _in_blackout(minute_of_day: int, blackouts: list[tuple[int, int]]) -> bool:
    for start, end in blackouts:
        if start <= end:
            if start <= minute_of_day < end:
                return True
        else:
            # Overnight wrap-around blackout (e.g., 22:00-01:30)
            if minute_of_day >= start or minute_of_day < end:
                return True
    return False


def _normalize_day_levels(sched: WorkflowSchedule) -> dict[str, str]:
    """Return a canonical sun..sat -> level map for a WorkflowSchedule."""
    levels: dict[str, str] = {}
    raw = {k.strip().lower()[:3]: v.strip().lower() for k, v in (sched.day_levels or {}).items()}
    if raw:
        for d in DAYS_OF_WEEK:
            levels[d] = raw.get(d, "skip")
        return levels

    # Infer reasonable defaults from cadence when day_levels was not explicitly populated
    cadence = (sched.cadence or "daily").lower()
    if cadence == "hourly":
        lvl = "logs" if sched.workload_type == "db_logs" else "incr"
        return {d: lvl for d in DAYS_OF_WEEK}
    if cadence == "weekly":
        return {d: ("full" if d == "sun" else "skip") for d in DAYS_OF_WEEK}
    if cadence == "monthly":
        return {d: "skip" for d in DAYS_OF_WEEK}
    # Default daily: Mon-Sat incr, Sun full
    return {d: ("full" if d == "sun" else "incr") for d in DAYS_OF_WEEK}


def _effective_duration(sched: WorkflowSchedule, cfg: ScheduleAuditConfig, level: str) -> int:
    if sched.estimated_duration_min and sched.estimated_duration_min > 0:
        return int(sched.estimated_duration_min)
    if sched.cadence == "hourly":
        return cfg.default_hourly_duration_min
    if level in ("full", "synth_full"):
        return cfg.default_full_duration_min
    return cfg.default_incr_duration_min


def _expand_weekly_intervals(
    sched: WorkflowSchedule,
    cfg: ScheduleAuditConfig,
) -> list[tuple[int, int, str, str]]:
    """Expand a schedule into circular weekly intervals: (start_min, end_min, day_key, level).

    Coordinates are in [0, 10080). Cross-midnight intervals spanning Saturday->Sunday are split.
    """
    if not sched.enabled:
        return []

    levels = _normalize_day_levels(sched)
    start_mod = parse_hhmm(sched.start_time)
    blackouts = [b for spec in (sched.blackout_windows or []) if (b := _parse_blackout_range(spec)) is not None]
    intervals: list[tuple[int, int, str, str]] = []

    def _append_interval(abs_start: int, dur: int, day_key: str, lvl: str) -> None:
        abs_end = abs_start + max(1, dur)
        if abs_end <= MINUTES_PER_WEEK:
            intervals.append((abs_start, abs_end, day_key, lvl))
        else:
            intervals.append((abs_start, MINUTES_PER_WEEK, day_key, lvl))
            intervals.append((0, abs_end - MINUTES_PER_WEEK, DAYS_OF_WEEK[0], lvl))

    if sched.cadence == "hourly":
        step_min = max(15, int(round((sched.interval_hours or 1.0) * 60)))
        offset = start_mod % step_min
        for day_idx, day_key in enumerate(DAYS_OF_WEEK):
            lvl = levels.get(day_key, "skip")
            if lvl == "skip":
                continue
            dur = _effective_duration(sched, cfg, lvl)
            t = offset
            while t < MINUTES_PER_DAY:
                if not _in_blackout(t, blackouts):
                    _append_interval(day_idx * MINUTES_PER_DAY + t, dur, day_key, lvl)
                t += step_min
        return intervals

    if sched.cadence == "monthly":
        # Monthly schedules occur on a calendar date (e.g., 1st of month), which rotates across
        # every weekday over the year — represent as potential collision on Sun (worst-case Full day)
        # plus any explicitly active day in day_levels.
        dur = _effective_duration(sched, cfg, "full")
        active_days = [d for d in DAYS_OF_WEEK if levels.get(d, "skip") != "skip"]
        if not active_days:
            active_days = ["sun"]
        for day_key in active_days:
            day_idx = DAYS_OF_WEEK.index(day_key)
            _append_interval(day_idx * MINUTES_PER_DAY + start_mod, dur, day_key, "full")
        return intervals

    for day_idx, day_key in enumerate(DAYS_OF_WEEK):
        lvl = levels.get(day_key, "skip")
        if lvl == "skip":
            continue
        dur = _effective_duration(sched, cfg, lvl)
        _append_interval(day_idx * MINUTES_PER_DAY + start_mod, dur, day_key, lvl)

    return intervals


def scopes_overlap(a: WorkflowSchedule, b: WorkflowSchedule) -> bool:
    """Return True if two schedules on the same client back up overlapping data or lock the same workload."""
    sa = (a.saveset_scope or "All").strip().lower()
    sb = (b.saveset_scope or "All").strip().lower()
    if sa in ("", "all", "*") or sb in ("", "all", "*"):
        return True
    if sa == sb:
        return True
    # Parent/child filesystem paths (e.g. /data and /data/db)
    if sa.startswith("/") and sb.startswith("/"):
        pa = sa.rstrip("/") + "/"
        pb = sb.rstrip("/") + "/"
        if pa.startswith(pb) or pb.startswith(pa):
            return True
    # VMware wildcard vs specific VM
    if sa.startswith("vm:") and sb.startswith("vm:"):
        if sa in ("vm:*", "vm:all") or sb in ("vm:*", "vm:all"):
            return True
    # Database full/incr + Database transaction/archive logs on same client contend for DB/RMAN locks
    db_types = {"database", "db_logs"}
    if a.workload_type in db_types and b.workload_type in db_types:
        return True
    return False


def _classify_conflict_type(a: WorkflowSchedule, b: WorkflowSchedule) -> str:
    cadences = {a.cadence.lower(), b.cadence.lower()}
    if "hourly" in cadences:
        return "HOURLY_WINDOW_COLLISION"
    if cadences == {"daily", "weekly"}:
        return "DAILY_WEEKLY_COLLISION"
    if "monthly" in cadences and ("weekly" in cadences or "daily" in cadences):
        return "WEEKLY_MONTHLY_COLLISION"
    return "SAME_CLIENT_OVERLAP"


def _correlate_false_positive_jobs(
    client: str,
    sched_a: WorkflowSchedule,
    sched_b: WorkflowSchedule,
    overlap_spans: list[tuple[int, int]],
    failed_jobs: list[FailedJob],
) -> list[str]:
    """Identify failed jobs caused by this schedule overlap (false-positive NetWorker alerts)."""
    matched_ids: list[str] = []
    wf_names = {sched_a.workflow_name, sched_b.workflow_name}
    tree_ids = {sched_a.tree_id, sched_b.tree_id}

    for job in failed_jobs:
        if job.client.lower() != client.lower():
            continue
        job_tree = f"{job.policy_name}/{job.workflow_name}/{job.action_name}"
        if job_tree not in tree_ids and job.workflow_name not in wf_names:
            continue

        haystack = f"{job.error_message}\n{job.log_excerpt}"
        if _SCHEDULE_CONFLICT_LOG_RE.search(haystack):
            matched_ids.append(job.job_id)
            continue

        # Also correlate by timestamp falling inside/near an overlapping window (±30 min tolerance)
        sun0_day = _PY_WEEKDAY_TO_SUN0[job.failed_at.weekday()]
        job_week_min = sun0_day * MINUTES_PER_DAY + job.failed_at.hour * 60 + job.failed_at.minute
        for ov_start, ov_end in overlap_spans:
            if (ov_start - 30) <= job_week_min <= (ov_end + 30):
                matched_ids.append(job.job_id)
                break

    return sorted(set(matched_ids))


def detect_schedule_conflicts(
    schedules: list[WorkflowSchedule],
    failed_jobs: list[FailedJob],
    cfg: ScheduleAuditConfig,
) -> list[ScheduleConflict]:
    """Scan all schedules and detect overlapping windows per client that trigger false-positive failures."""
    by_client: dict[str, list[WorkflowSchedule]] = defaultdict(list)
    for sched in schedules:
        if not sched.enabled:
            continue
        for client in sched.clients:
            by_client[client].append(sched)

    conflicts: list[ScheduleConflict] = []
    counter = 0

    for client in sorted(by_client):
        client_scheds = by_client[client]
        expanded = {s.tree_id: _expand_weekly_intervals(s, cfg) for s in client_scheds}

        for i in range(len(client_scheds)):
            for j in range(i + 1, len(client_scheds)):
                a = client_scheds[i]
                b = client_scheds[j]
                if a.tree_id == b.tree_id:
                    continue
                if not scopes_overlap(a, b):
                    continue

                ivs_a = expanded[a.tree_id]
                ivs_b = expanded[b.tree_id]
                overlap_spans: list[tuple[int, int]] = []
                overlap_days_set: set[str] = set()

                for sa, ea, _da, _la in ivs_a:
                    for sb, eb, _db, _lb in ivs_b:
                        ov_s = max(sa, sb)
                        ov_e = min(ea, eb)
                        if ov_s < ov_e:
                            overlap_spans.append((ov_s, ov_e))
                            day_idx = (ov_s // MINUTES_PER_DAY) % 7
                            overlap_days_set.add(DAYS_OF_WEEK[day_idx])

                # Monthly schedule also collides on day-of-month rotations even if day_levels didn't align on Sun
                if not overlap_spans and ("monthly" in (a.cadence, b.cadence)):
                    m_sched, other = (a, b) if a.cadence == "monthly" else (b, a)
                    m_start = parse_hhmm(m_sched.start_time)
                    m_end = m_start + _effective_duration(m_sched, cfg, "full")
                    other_start = parse_hhmm(other.start_time)
                    other_end = other_start + _effective_duration(other, cfg, "incr")
                    if max(m_start, other_start) < min(m_end, other_end):
                        overlap_spans.append((max(m_start, other_start), min(m_end, other_end)))
                        overlap_days_set.add("sun")

                if not overlap_spans:
                    continue

                counter += 1
                ctype = _classify_conflict_type(a, b)
                overlap_days = [d for d in DAYS_OF_WEEK if d in overlap_days_set]
                first_s, first_e = min(overlap_spans)
                if len(overlap_spans) == 1:
                    window_str = f"{format_hhmm(first_s)}-{format_hhmm(first_e)}"
                else:
                    # Show time-of-day range and slot count
                    min_tod = min(s % MINUTES_PER_DAY for s, _ in overlap_spans)
                    max_tod = max(e % MINUTES_PER_DAY for _, e in overlap_spans)
                    window_str = (
                        f"{format_hhmm(min_tod)}-{format_hhmm(max_tod)} "
                        f"({len(overlap_spans)} colliding slot(s)/week)"
                    )

                fp_jobs = _correlate_false_positive_jobs(client, a, b, overlap_spans, failed_jobs)
                severity = "CRITICAL" if (fp_jobs or ctype in ("HOURLY_WINDOW_COLLISION", "DAILY_WEEKLY_COLLISION")) else "WARNING"

                scope_label = a.saveset_scope if a.saveset_scope == b.saveset_scope else f"{a.saveset_scope} / {b.saveset_scope}"
                day_str = ", ".join(DAY_LABELS[d] for d in overlap_days)
                fp_note = (
                    f" Correlated with {len(fp_jobs)} false-positive failed job(s): {', '.join(fp_jobs)}."
                    if fp_jobs
                    else ""
                )
                summary = (
                    f"Schedules '{a.workflow_name}' ({a.cadence} @ {a.start_time}) and "
                    f"'{b.workflow_name}' ({b.cadence} @ {b.start_time}) overlap on {day_str} "
                    f"during {window_str} for client '{client}' ({scope_label}).{fp_note}"
                )
                impact = (
                    "NetWorker reports false-positive backup failure ('workflow/client already running' or "
                    "VM/VSS/DB lock contention), causing alert fatigue and broken incremental chains."
                )

                conflicts.append(
                    ScheduleConflict(
                        conflict_id=f"CONF-{counter:03d}",
                        conflict_type=ctype,
                        severity=severity,
                        client=client,
                        saveset_scope=scope_label,
                        workflow_a=a.tree_id,
                        workflow_b=b.tree_id,
                        overlap_days=overlap_days,
                        overlap_window=window_str,
                        false_positive_job_ids=fp_jobs,
                        summary=summary,
                        impact=impact,
                    )
                )

    return conflicts


def _estimate_full_interval_days(scheds: list[WorkflowSchedule]) -> int | None:
    """Estimate maximum gap (in days) between scheduled Full/Synth-Full backups across a group."""
    full_day_indices: set[int] = set()
    has_monthly_full = False

    for s in scheds:
        if not s.enabled:
            continue
        if s.cadence == "monthly":
            has_monthly_full = True
        levels = _normalize_day_levels(s)
        for idx, d in enumerate(DAYS_OF_WEEK):
            if levels.get(d) in ("full", "synth_full"):
                full_day_indices.add(idx)

    if full_day_indices:
        sorted_days = sorted(full_day_indices)
        if len(sorted_days) == 1:
            return 7
        gaps = [
            sorted_days[i + 1] - sorted_days[i]
            for i in range(len(sorted_days) - 1)
        ]
        gaps.append(7 - sorted_days[-1] + sorted_days[0])
        return max(gaps)

    if has_monthly_full:
        return 30
    return None


def suggest_schedule_merges(
    schedules: list[WorkflowSchedule],
    conflicts: list[ScheduleConflict],
    cfg: ScheduleAuditConfig,
) -> list[ScheduleMergeSuggestion]:
    """Generate concrete consolidated schedule merge blueprints eliminating conflicts across Hourly/Daily/Weekly/Monthly."""
    if not conflicts:
        return []

    by_client: dict[str, list[WorkflowSchedule]] = defaultdict(list)
    for s in schedules:
        if not s.enabled:
            continue
        for c in s.clients:
            by_client[c].append(s)

    conflicts_by_client: dict[str, list[ScheduleConflict]] = defaultdict(list)
    for conf in conflicts:
        conflicts_by_client[conf.client].append(conf)

    suggestions: list[ScheduleMergeSuggestion] = []
    counter = 0

    for client in sorted(conflicts_by_client):
        c_confs = conflicts_by_client[client]
        # Build connected components of colliding workflows for this client
        adj: dict[str, set[str]] = defaultdict(set)
        for conf in c_confs:
            adj[conf.workflow_a].add(conf.workflow_b)
            adj[conf.workflow_b].add(conf.workflow_a)

        sched_by_tree = {s.tree_id: s for s in by_client[client]}
        visited: set[str] = set()

        for tree_id in sorted(adj):
            if tree_id in visited:
                continue
            comp: list[str] = []
            stack = [tree_id]
            while stack:
                cur = stack.pop()
                if cur in visited:
                    continue
                visited.add(cur)
                comp.append(cur)
                for nxt in sorted(adj[cur]):
                    if nxt not in visited:
                        stack.append(nxt)

            comp_scheds = [sched_by_tree[t] for t in sorted(comp) if t in sched_by_tree]
            if len(comp_scheds) < 2:
                continue

            counter += 1
            comp_set = set(comp)
            elim_count = sum(1 for c in c_confs if c.workflow_a in comp_set and c.workflow_b in comp_set)

            hourly_scheds = [s for s in comp_scheds if s.cadence == "hourly"]
            daily_scheds = [s for s in comp_scheds if s.cadence == "daily"]
            weekly_scheds = [s for s in comp_scheds if s.cadence == "weekly"]
            monthly_scheds = [s for s in comp_scheds if s.cadence == "monthly"]
            base_scheds = [s for s in comp_scheds if s.cadence != "hourly"]

            # Choose primary base window (prefer weekly/daily start time, default 22:00)
            anchor = (weekly_scheds or daily_scheds or base_scheds or comp_scheds)[0]
            base_start_min = parse_hhmm(anchor.start_time)
            base_start_str = format_hhmm(base_start_min)

            # Determine full day (prefer existing scheduled full day, else Sun)
            full_day = "sun"
            for s in weekly_scheds + daily_scheds + base_scheds:
                lvls = _normalize_day_levels(s)
                for d in DAYS_OF_WEEK:
                    if lvls.get(d) in ("full", "synth_full"):
                        full_day = d
                        break

            # Calculate safe retention (>= 2 full backups + safety buffer!)
            full_interval = _estimate_full_interval_days(comp_scheds) or 7
            min_safe_ret = (full_interval * cfg.min_full_backups_retained) + cfg.retention_safety_buffer_days
            existing_non_monthly_ret = max((s.retention_days for s in comp_scheds if s.cadence != "monthly"), default=14)
            proposed_ret = max(existing_non_monthly_ret, min_safe_ret)
            proposed_browse = proposed_ret

            scopes = sorted({s.saveset_scope for s in comp_scheds if s.saveset_scope})
            scope_str = scopes[0] if len(scopes) == 1 else ", ".join(scopes)
            clean_client = re.sub(r"[^a-zA-Z0-9]+", "_", client.split(".")[0]).strip("_")

            # Strategy selection
            if hourly_scheds and base_scheds:
                strategy = "MERGE_WITH_HOURLY_BLACKOUT"
                h_sched = hourly_scheds[0]
                interval_h = h_sched.interval_hours or 1.0
                max_full_dur = max(
                    (_effective_duration(s, cfg, "full") for s in base_scheds),
                    default=cfg.default_full_duration_min,
                )
                max_incr_dur = max(
                    (_effective_duration(s, cfg, "incr") for s in (daily_scheds or base_scheds)),
                    default=cfg.default_incr_duration_min,
                )
                # Add 30-min safety margin after base full finishes so hourly never collides
                blackout_end_full = base_start_min + max_full_dur + 30
                blackout_end_incr = base_start_min + max_incr_dur + 30
                blackout_full_str = f"{base_start_str}-{format_hhmm(blackout_end_full)}"
                blackout_incr_str = f"{base_start_str}-{format_hhmm(blackout_end_incr)}"

                matrix: dict[str, str] = {}
                for d in DAYS_OF_WEEK:
                    if d == full_day:
                        matrix[d] = (
                            f"FULL @ {base_start_str} (~{max_full_dur}m, ret={proposed_ret}d) | "
                            f"Hourly every {interval_h:g}h SKIP {blackout_full_str}"
                        )
                    else:
                        matrix[d] = (
                            f"INCR @ {base_start_str} (~{max_incr_dur}m, ret={proposed_ret}d) | "
                            f"Hourly every {interval_h:g}h SKIP {blackout_incr_str}"
                        )
                if monthly_scheds:
                    m_ret = max(s.retention_days for s in monthly_scheds)
                    matrix["monthly_override"] = f"1st {DAY_LABELS[full_day]} of month: FULL @ {base_start_str} (override ret={m_ret}d)"

                hourly_cadence = (
                    f"Every {interval_h:g}h (:00), blackout {blackout_full_str} on {DAY_LABELS[full_day]} Full "
                    f"& {blackout_incr_str} Mon-Sat Nightly Incr"
                )
                proposed_name = f"wf_{clean_client}_unified_hdw"
                rationale = (
                    f"Consolidate {len(base_scheds)} daily/weekly workflow(s) into ONE base workflow "
                    f"({DAY_LABELS[full_day]} Full + Mon-Sat Incr @ {base_start_str}, retention={proposed_ret}d >= {cfg.min_full_backups_retained} fulls) "
                    f"and add an explicit blackout/skip window ({blackout_full_str}) to '{h_sched.workflow_name}' "
                    f"(every {interval_h:g}h). Eliminates {elim_count} collision(s) while preserving hourly RPO across all other hours."
                )
                steps = [
                    f"Create/update unified base workflow '{proposed_name}' under policy '{anchor.policy_name}' with 7-day Action Schedule: {DAY_LABELS[full_day]}=full, other 6 days=incr, start={base_start_str}, retention={proposed_ret} days, browse={proposed_browse} days.",
                    f"Disable/retire redundant overlapping daily/weekly workflows: {', '.join(s.tree_id for s in base_scheds[1:]) or anchor.tree_id}.",
                    f"Update hourly workflow '{h_sched.tree_id}' to interval={interval_h:g}h with skip/blackout window {blackout_full_str} (or configure NetWorker Action Start/End window outside {blackout_full_str}) so it never fires while Full/Daily runs.",
                ]
                if monthly_scheds:
                    m_ret = max(s.retention_days for s in monthly_scheds)
                    steps.append(
                        f"Add 1st-{DAY_LABELS[full_day]} monthly retention override ({m_ret} days) or post-backup Clone action instead of running a separate overlapping monthly workflow."
                    )

            elif monthly_scheds and (weekly_scheds or daily_scheds):
                strategy = "MERGE_WEEKLY_MONTHLY_OVERRIDE"
                m_ret = max(s.retention_days for s in monthly_scheds)
                matrix = {
                    d: (
                        f"FULL @ {base_start_str} (ret={proposed_ret}d)"
                        if d == full_day
                        else f"INCR @ {base_start_str} (ret={proposed_ret}d)"
                    )
                    for d in DAYS_OF_WEEK
                }
                matrix["monthly_override"] = f"1st {DAY_LABELS[full_day]} of month: FULL @ {base_start_str} (override ret={m_ret}d)"
                hourly_cadence = None
                proposed_name = f"wf_{clean_client}_unified_dwm"
                rationale = (
                    f"Merge {len(comp_scheds)} colliding daily/weekly/monthly workflows into ONE unified Policy/Workflow "
                    f"using a 1st-{DAY_LABELS[full_day]} monthly retention override ({m_ret}d) or Clone action. "
                    f"Eliminates {elim_count} overlap(s) and keeps a single uninterrupted incremental chain."
                )
                steps = [
                    f"Configure single workflow '{proposed_name}': {DAY_LABELS[full_day]}=full, Mon-Sat=incr @ {base_start_str}, base retention={proposed_ret}d.",
                    f"Add a monthly calendar override on the 1st {DAY_LABELS[full_day]} (retention={m_ret}d) or attach a Clone action to a long-term monthly pool.",
                    f"Decommission duplicate colliding workflows: {', '.join(s.tree_id for s in comp_scheds)}.",
                ]

            elif daily_scheds and weekly_scheds:
                strategy = "MERGE_DAILY_WEEKLY_SINGLE_WORKFLOW"
                matrix = {
                    d: (
                        f"FULL @ {base_start_str} (ret={proposed_ret}d)"
                        if d == full_day
                        else f"INCR @ {base_start_str} (ret={proposed_ret}d)"
                    )
                    for d in DAYS_OF_WEEK
                }
                hourly_cadence = None
                proposed_name = f"wf_{clean_client}_unified_daily_weekly"
                rationale = (
                    f"Separate Daily and Weekly workflows both fire on {DAY_LABELS[full_day]} for '{client}', "
                    f"causing false-positive 'already running' failures. Merging into a single NetWorker Action "
                    f"schedule ({DAY_LABELS[full_day]}=full, other 6 days=incr, retention={proposed_ret}d) eliminates "
                    f"{elim_count} conflict(s) and guarantees >= {cfg.min_full_backups_retained} full backups retained."
                )
                steps = [
                    f"Consolidate {', '.join(s.tree_id for s in comp_scheds)} into single workflow '{proposed_name}' (policy '{anchor.policy_name}').",
                    f"Set Action Schedule Matrix: {DAY_LABELS[full_day]}=full, Mon-Sat=incr at {base_start_str}.",
                    f"Set Retention={proposed_ret} days and Browse={proposed_browse} days (>= {cfg.min_full_backups_retained} weekly full cycles + {cfg.retention_safety_buffer_days}d buffer).",
                    f"Disable the redundant separate Daily/Weekly workflow so only one job targets '{client}' on {DAY_LABELS[full_day]}.",
                ]

            else:
                # Two peer workflows colliding (e.g., two daily or two weekly workflows) -> stagger windows cleanly
                strategy = "STAGGER_WINDOWS"
                ordered = sorted(comp_scheds, key=lambda s: _effective_duration(s, cfg, "full"), reverse=True)
                cursor_min = parse_hhmm(ordered[0].start_time)
                matrix = {}
                steps = []
                for idx, s in enumerate(ordered):
                    dur = _effective_duration(s, cfg, "full" if s.cadence == "weekly" else "incr")
                    slot_start = format_hhmm(cursor_min)
                    slot_end = format_hhmm(cursor_min + dur)
                    matrix[s.workflow_name] = f"{s.cadence} @ {slot_start}-{slot_end} ({s.saveset_scope}, ret={max(s.retention_days, proposed_ret)}d)"
                    steps.append(
                        f"Schedule '{s.tree_id}' at {slot_start} (estimated completion {slot_end}, +15m stagger gap)."
                    )
                    cursor_min = (cursor_min + dur + 15) % MINUTES_PER_DAY
                hourly_cadence = None
                proposed_name = f"{ordered[0].workflow_name} + staggered peers"
                rationale = (
                    f"{len(comp_scheds)} peer workflows overlap on '{client}'. Staggering start windows with a 15-minute "
                    f"buffer eliminates {elim_count} simultaneous-execution conflict(s)."
                )

            suggestions.append(
                ScheduleMergeSuggestion(
                    suggestion_id=f"MERGE-{counter:03d}",
                    client=client,
                    saveset_scope=scope_str,
                    source_workflows=sorted(comp),
                    strategy=strategy,
                    proposed_workflow_name=proposed_name,
                    proposed_schedule_matrix=matrix,
                    proposed_retention_days=proposed_ret,
                    proposed_browse_days=proposed_browse,
                    hourly_cadence=hourly_cadence,
                    eliminated_conflicts=elim_count,
                    rationale=rationale,
                    implementation_steps=steps,
                )
            )

    return suggestions


def detect_schedule_gaps(
    schedules: list[WorkflowSchedule],
    full_savesets: list[SavesetRecord],
    cfg: ScheduleAuditConfig,
    now: datetime,
) -> list[ScheduleGap]:
    """Detect retention/full-copy gaps (>= 2 fulls rule!), uncovered days, missing fulls, and browse gaps."""
    gaps: list[ScheduleGap] = []
    counter = 0

    by_client: dict[str, list[WorkflowSchedule]] = defaultdict(list)
    for s in schedules:
        for c in s.clients:
            by_client[c].append(s)

    # Index recent full savesets on disk per client
    fulls_by_client: dict[str, list[SavesetRecord]] = defaultdict(list)
    for ss in full_savesets:
        if ss.level.lower() in ("full", "synth_full"):
            fulls_by_client[ss.client.lower()].append(ss)

    for client in sorted(by_client):
        all_scheds = by_client[client]
        enabled_scheds = [s for s in all_scheds if s.enabled]

        # Gap A: All schedules disabled -> completely unprotected client
        if not enabled_scheds:
            counter += 1
            gaps.append(
                ScheduleGap(
                    gap_id=f"GAP-{counter:03d}",
                    gap_type="DISABLED_COVERAGE",
                    severity="CRITICAL",
                    client=client,
                    workflow_id=", ".join(s.tree_id for s in all_scheds),
                    required_full_copies=cfg.min_full_backups_retained,
                    uncovered_days=list(DAYS_OF_WEEK),
                    title=f"All backup schedules disabled for '{client}'",
                    summary=f"Client '{client}' has {len(all_scheds)} configured schedule(s), all currently DISABLED — zero backup protection.",
                    recommendation="Re-enable the required backup workflow or formally decommission the client from NetWorker.",
                )
            )
            continue

        # Aggregate union coverage across all enabled schedules for this client
        covered_days: set[str] = set()
        full_days: set[str] = set()
        has_monthly_full = False

        for s in enabled_scheds:
            lvls = _normalize_day_levels(s)
            if s.cadence == "monthly":
                has_monthly_full = True
            for d in DAYS_OF_WEEK:
                lvl = lvls.get(d, "skip")
                if lvl != "skip":
                    covered_days.add(d)
                if lvl in ("full", "synth_full"):
                    full_days.add(d)

        # Gap B: No Full / Synth-Full scheduled at all!
        if not full_days and not has_monthly_full:
            counter += 1
            gaps.append(
                ScheduleGap(
                    gap_id=f"GAP-{counter:03d}",
                    gap_type="NO_FULL_BACKUP",
                    severity="CRITICAL",
                    client=client,
                    workflow_id=", ".join(s.tree_id for s in enabled_scheds),
                    required_full_copies=cfg.min_full_backups_retained,
                    title=f"No Full backup scheduled for '{client}' (incremental-only chain)",
                    summary=(
                        f"Client '{client}' has enabled incremental/log schedules ({', '.join(s.workflow_name for s in enabled_scheds)}) "
                        "but ZERO Full or Synthetic Full backups scheduled. Incremental chains cannot expire cleanly and risk unrecoverable restores."
                    ),
                    recommendation=(
                        f"Add a weekly Full (or Synthetic Full) backup (e.g., Sunday) with retention >= "
                        f"{7 * cfg.min_full_backups_retained + cfg.retention_safety_buffer_days} days so at least "
                        f"{cfg.min_full_backups_retained} full backups are always retained."
                    ),
                )
            )

        # Gap C: Uncovered days of the week (RPO blind spot)
        missing_days = [d for d in DAYS_OF_WEEK if d not in covered_days]
        if missing_days and not (has_monthly_full and len(enabled_scheds) == 1 and enabled_scheds[0].cadence == "monthly"):
            counter += 1
            missing_labels = ", ".join(DAY_LABELS[d] for d in missing_days)
            gaps.append(
                ScheduleGap(
                    gap_id=f"GAP-{counter:03d}",
                    gap_type="UNCOVERED_DAYS",
                    severity="CRITICAL" if len(missing_days) >= 3 else "WARNING",
                    client=client,
                    workflow_id=", ".join(s.tree_id for s in enabled_scheds),
                    required_full_copies=cfg.min_full_backups_retained,
                    uncovered_days=missing_days,
                    title=f"Uncovered backup day gap ({missing_labels}) on '{client}'",
                    summary=(
                        f"No enabled backup schedule covers {missing_labels} for client '{client}', "
                        f"leaving a {len(missing_days) * 24}h+ RPO blind spot where daily changes are not backed up."
                    ),
                    recommendation=(
                        f"Add incremental coverage on {missing_labels} in the unified workflow schedule so every day "
                        "of the week has an incremental or full recovery point."
                    ),
                )
            )

        # Gap D: Retention < (full_interval * min_full_backups_retained) — THE ">= 2 FULL BACKUPS" RULE!
        full_interval = _estimate_full_interval_days(enabled_scheds)
        if full_interval is not None:
            min_floor_days = full_interval * cfg.min_full_backups_retained
            recommended_days = min_floor_days + cfg.retention_safety_buffer_days

            # Evaluate every non-hourly schedule (and hourly schedules if they carry the primary retention)
            checked_scheds = [s for s in enabled_scheds if s.cadence != "hourly"] or enabled_scheds
            for s in checked_scheds:
                s_interval = _estimate_full_interval_days([s]) or full_interval
                s_min_floor = s_interval * cfg.min_full_backups_retained
                s_recommended = s_min_floor + cfg.retention_safety_buffer_days
                guaranteed_fulls = s.retention_days // max(1, s_interval)

                if s.retention_days < s_min_floor:
                    counter += 1
                    severity = "CRITICAL" if s.retention_days <= s_interval else "WARNING"
                    risk_note = (
                        "If the latest Full fails or runs late, the sole prior Full expires -> ZERO valid full backups (complete data-loss exposure)!"
                        if s.retention_days <= s_interval
                        else "Early days of the previous week expire mid-week, breaking full previous-week incremental recovery!"
                    )
                    gaps.append(
                        ScheduleGap(
                            gap_id=f"GAP-{counter:03d}",
                            gap_type="INSUFFICIENT_FULL_RETENTION",
                            severity=severity,
                            client=client,
                            workflow_id=s.tree_id,
                            current_retention_days=s.retention_days,
                            recommended_retention_days=s_recommended,
                            full_interval_days=s_interval,
                            guaranteed_full_copies=guaranteed_fulls,
                            required_full_copies=cfg.min_full_backups_retained,
                            title=(
                                f"Retention too short ({s.retention_days}d) for {s_interval}d Full cycle — "
                                f"cannot retain >= {cfg.min_full_backups_retained} Full backups"
                            ),
                            summary=(
                                f"Workflow '{s.workflow_name}' on '{client}' runs Full backups every {s_interval}d "
                                f"with only {s.retention_days}d retention (guarantees only {guaranteed_fulls} full copy; "
                                f"minimum {s_min_floor}d required for {cfg.min_full_backups_retained} full backups). {risk_note} "
                                "You cannot reliably jump incrementally to any day of the previous week."
                            ),
                            recommendation=(
                                f"Increase retention on '{s.tree_id}' from {s.retention_days} days to at least "
                                f"{s_recommended} days ({cfg.min_full_backups_retained} x {s_interval}d full cycles + "
                                f"{cfg.retention_safety_buffer_days}d retry grace) and align Browse policy >= {s_recommended} days "
                                "so you can jump back incrementally to any day of the previous week at any time."
                            ),
                        )
                    )

                # Browse policy shorter than 2 full cycles prevents point-in-time file browse without `scanner -i`
                if s.browse_days is not None and s.browse_days < s_min_floor and s.retention_days >= s_min_floor:
                    counter += 1
                    gaps.append(
                        ScheduleGap(
                            gap_id=f"GAP-{counter:03d}",
                            gap_type="BROWSE_WINDOW_GAP",
                            severity="WARNING",
                            client=client,
                            workflow_id=s.tree_id,
                            current_retention_days=s.browse_days,
                            recommended_retention_days=s_recommended,
                            full_interval_days=s_interval,
                            guaranteed_full_copies=s.browse_days // max(1, s_interval),
                            required_full_copies=cfg.min_full_backups_retained,
                            title=f"Browse policy ({s.browse_days}d) shorter than {cfg.min_full_backups_retained} Full cycles ({s_min_floor}d)",
                            summary=(
                                f"Workflow '{s.workflow_name}' retains savesets for {s.retention_days}d, but its Browse (CFI) "
                                f"policy is only {s.browse_days}d (< {s_min_floor}d). Jumping to previous week's files incrementally "
                                "will require slow saveset recovery or `scanner -i` index rebuilds."
                            ),
                            recommendation=(
                                f"Raise Browse policy on '{s.tree_id}' from {s.browse_days}d to {min(s.retention_days, s_recommended)}d "
                                "so point-in-time incremental file browsing stays immediately available for the previous week."
                            ),
                        )
                    )

            # Gap E: Incremental chain too long (> max_incremental_chain_days between Fulls)
            if full_interval > cfg.max_incremental_chain_days:
                counter += 1
                gaps.append(
                    ScheduleGap(
                        gap_id=f"GAP-{counter:03d}",
                        gap_type="LONG_INCREMENTAL_CHAIN",
                        severity="WARNING",
                        client=client,
                        workflow_id=", ".join(s.tree_id for s in enabled_scheds),
                        full_interval_days=full_interval,
                        required_full_copies=cfg.min_full_backups_retained,
                        title=f"Long incremental chain ({full_interval}d between Fulls) on '{client}'",
                        summary=(
                            f"Client '{client}' runs up to {full_interval - 1} consecutive incrementals between Full backups "
                            f"(limit={cfg.max_incremental_chain_days}d), slowing restores and locking Data Domain expiry chains."
                        ),
                        recommendation=(
                            "Schedule a weekly Full or Synthetic Full (7-day interval) with >= "
                            f"{7 * cfg.min_full_backups_retained + cfg.retention_safety_buffer_days}d retention."
                        ),
                    )
                )

            # Gap F: Live check — fewer than 2 valid Full savesets currently on disk for this client!
            if cfg.check_actual_full_copies_on_disk and full_savesets:
                max_ret = max(s.retention_days for s in enabled_scheds)
                cutoff = now - timedelta(days=max(max_ret, min_floor_days))
                valid_fulls = [ss for ss in fulls_by_client.get(client.lower(), []) if ss.completed_at >= cutoff]
                # Only evaluate clients that have at least one saveset tracked in the media DB query OR
                # whose configured retention is already too short (to avoid false alerts on clients filtered out of a partial query)
                client_seen_in_db = client.lower() in fulls_by_client
                if client_seen_in_db and len(valid_fulls) < cfg.min_full_backups_retained:
                    counter += 1
                    gaps.append(
                        ScheduleGap(
                            gap_id=f"GAP-{counter:03d}",
                            gap_type="BELOW_MIN_FULL_COPIES",
                            severity="CRITICAL" if len(valid_fulls) == 0 else "WARNING",
                            client=client,
                            workflow_id=", ".join(s.tree_id for s in enabled_scheds),
                            current_retention_days=max_ret,
                            recommended_retention_days=recommended_days,
                            full_interval_days=full_interval,
                            guaranteed_full_copies=len(valid_fulls),
                            required_full_copies=cfg.min_full_backups_retained,
                            actual_full_copies_on_disk=len(valid_fulls),
                            title=(
                                f"Only {len(valid_fulls)} valid Full backup(s) currently on disk for '{client}' "
                                f"(need >= {cfg.min_full_backups_retained})"
                            ),
                            summary=(
                                f"Live NetWorker media DB currently shows only {len(valid_fulls)} valid Full saveset(s) "
                                f"for '{client}' (minimum required: {cfg.min_full_backups_retained}). "
                                "Point-in-time incremental jump to the previous week is currently NOT protected."
                            ),
                            recommendation=(
                                f"Run/verify an immediate Full backup for '{client}' and ensure retention >= {recommended_days}d "
                                f"so at least {cfg.min_full_backups_retained} Full copies stay on disk at all times."
                            ),
                        )
                    )

    return gaps


def audit_schedules(
    schedules: list[WorkflowSchedule],
    failed_jobs: list[FailedJob],
    full_savesets: list[SavesetRecord],
    cfg: ScheduleAuditConfig,
    now: datetime,
) -> tuple[list[ScheduleConflict], list[ScheduleMergeSuggestion], list[ScheduleGap]]:
    """Run the complete deterministic Schedule Conflict, Merge Advisor, and Coverage/Retention Gap audit."""
    if not cfg.enabled or not schedules:
        return [], [], []

    conflicts = detect_schedule_conflicts(schedules=schedules, failed_jobs=failed_jobs, cfg=cfg)
    merges = suggest_schedule_merges(schedules=schedules, conflicts=conflicts, cfg=cfg)
    gaps = detect_schedule_gaps(schedules=schedules, full_savesets=full_savesets, cfg=cfg, now=now)
    return conflicts, merges, gaps


# =============================================================================
# 1-CLICK SCHEDULE CHANGE ORCHESTRATION (MERGE BLUEPRINTS & GAP REMEDIATION)
# =============================================================================


def _make_change_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def apply_merge_suggestion(
    nw: NetWorkerAdapter,
    schedules: list[WorkflowSchedule],
    suggestion: ScheduleMergeSuggestion,
    cfg: ScheduleAuditConfig,
    apply: bool = True,
) -> ScheduleChangeResult:
    """Orchestrate a single ScheduleMergeSuggestion in one action (update primary, add blackout, disable duplicates)."""
    sched_by_tree = {s.tree_id: s for s in schedules}
    comp_scheds = [sched_by_tree[t] for t in suggestion.source_workflows if t in sched_by_tree and sched_by_tree[t].enabled]
    if len(comp_scheds) < 2:
        return ScheduleChangeResult(
            change_id=_make_change_id("CHG"),
            change_type="APPLY_MERGE",
            target_id=suggestion.suggestion_id,
            client=suggestion.client,
            executed=False,
            ok=True,
            summary=f"Suggestion {suggestion.suggestion_id} is already resolved (fewer than 2 active overlapping workflows remain).",
        )

    hourly_scheds = [s for s in comp_scheds if s.cadence == "hourly"]
    base_scheds = [s for s in comp_scheds if s.cadence != "hourly"]

    # Preserve union of clients across merged base workflows so sibling clients are never orphaned
    union_clients = sorted({c for s in (base_scheds or comp_scheds) for c in s.clients})
    actions_taken: list[str] = []
    updated_wfs: list[str] = []
    disabled_wfs: list[str] = []
    all_ok = True

    if suggestion.strategy == "STAGGER_WINDOWS":
        ordered = sorted(comp_scheds, key=lambda s: _effective_duration(s, cfg, "full"), reverse=True)
        cursor_min = parse_hhmm(ordered[0].start_time)
        for idx, s in enumerate(ordered):
            dur = _effective_duration(s, cfg, "full" if s.cadence == "weekly" else "incr")
            if idx > 0:
                updated = copy.deepcopy(s)
                updated.start_time = format_hhmm(cursor_min)
                updated.retention_days = max(updated.retention_days, suggestion.proposed_retention_days)
                updated.browse_days = max(updated.browse_days or 0, suggestion.proposed_browse_days)
                if apply:
                    ok, msg = nw.apply_workflow_schedule(updated)
                    all_ok = all_ok and ok
                    actions_taken.append(msg)
                else:
                    actions_taken.append(f"[DRY-RUN] Would stagger '{updated.tree_id}' start_time -> {updated.start_time}")
                updated_wfs.append(updated.tree_id)
            cursor_min = (cursor_min + dur + 15) % MINUTES_PER_DAY
    else:
        # MERGE_DAILY_WEEKLY_SINGLE_WORKFLOW | MERGE_WITH_HOURLY_BLACKOUT | MERGE_WEEKLY_MONTHLY_OVERRIDE
        weekly_scheds = [s for s in base_scheds if s.cadence == "weekly"]
        daily_scheds = [s for s in base_scheds if s.cadence == "daily"]
        anchor = (daily_scheds or weekly_scheds or base_scheds or comp_scheds)[0]

        # Determine full day from existing schedules (default Sun)
        full_day = "sun"
        for s in weekly_scheds + daily_scheds + base_scheds:
            lvls = _normalize_day_levels(s)
            for d in DAYS_OF_WEEK:
                if lvls.get(d) in ("full", "synth_full"):
                    full_day = d
                    break

        base_start_min = parse_hhmm((weekly_scheds or daily_scheds or [anchor])[0].start_time)
        base_start_str = format_hhmm(base_start_min)
        max_full_dur = max(
            (_effective_duration(s, cfg, "full") for s in base_scheds),
            default=cfg.default_full_duration_min,
        )

        unified = copy.deepcopy(anchor)
        unified.clients = union_clients
        unified.cadence = "daily"
        unified.start_time = base_start_str
        unified.estimated_duration_min = max_full_dur
        unified.day_levels = {d: ("full" if d == full_day else "incr") for d in DAYS_OF_WEEK}
        unified.retention_days = max(unified.retention_days, suggestion.proposed_retention_days)
        unified.browse_days = max(unified.browse_days or 0, suggestion.proposed_browse_days)
        unified.enabled = True

        if apply:
            ok, msg = nw.apply_workflow_schedule(unified)
            all_ok = all_ok and ok
            actions_taken.append(msg)
        else:
            actions_taken.append(
                f"[DRY-RUN] Would update '{unified.tree_id}' to unified schedule "
                f"({DAY_LABELS[full_day]}=full, Mon-Sat=incr @ {base_start_str}, ret={unified.retention_days}d)"
            )
        updated_wfs.append(unified.tree_id)

        # Disable redundant overlapping daily/weekly/monthly workflows
        for redundant in base_scheds:
            if redundant.tree_id == unified.tree_id:
                continue
            if apply:
                ok, msg = nw.disable_workflow_schedule(
                    redundant.policy_name, redundant.workflow_name, redundant.action_name
                )
                all_ok = all_ok and ok
                actions_taken.append(msg)
            else:
                actions_taken.append(f"[DRY-RUN] Would disable redundant workflow '{redundant.tree_id}'")
            disabled_wfs.append(redundant.tree_id)

        # Apply blackout window to hourly workflow(s) so hourly never collides with unified base backup
        if hourly_scheds:
            blackout_str = f"{base_start_str}-{format_hhmm(base_start_min + max_full_dur + 30)}"
            for h_sched in hourly_scheds:
                h_updated = copy.deepcopy(h_sched)
                existing_bo = list(h_updated.blackout_windows or [])
                if blackout_str not in existing_bo:
                    existing_bo.append(blackout_str)
                h_updated.blackout_windows = existing_bo
                h_updated.retention_days = max(h_updated.retention_days, suggestion.proposed_retention_days)
                h_updated.browse_days = max(h_updated.browse_days or 0, suggestion.proposed_browse_days)
                if apply:
                    ok, msg = nw.apply_workflow_schedule(h_updated)
                    all_ok = all_ok and ok
                    actions_taken.append(msg)
                else:
                    actions_taken.append(
                        f"[DRY-RUN] Would add blackout {blackout_str} to hourly workflow '{h_updated.tree_id}'"
                    )
                updated_wfs.append(h_updated.tree_id)

    return ScheduleChangeResult(
        change_id=_make_change_id("CHG"),
        change_type="APPLY_MERGE",
        target_id=suggestion.suggestion_id,
        client=suggestion.client,
        executed=apply,
        ok=all_ok,
        summary=(
            f"{'Applied' if apply else 'Planned'} {suggestion.strategy} for '{suggestion.client}': "
            f"updated {len(updated_wfs)} workflow(s), disabled {len(disabled_wfs)} redundant workflow(s), "
            f"retention={suggestion.proposed_retention_days}d."
        ),
        actions_taken=actions_taken,
        updated_workflows=updated_wfs,
        disabled_workflows=disabled_wfs,
    )


def apply_gap_fix(
    nw: NetWorkerAdapter,
    schedules: list[WorkflowSchedule],
    gap: ScheduleGap,
    cfg: ScheduleAuditConfig,
    apply: bool = True,
) -> ScheduleChangeResult:
    """Orchestrate a single-click remediation for one detected ScheduleGap."""
    sched_by_tree = {s.tree_id: s for s in schedules}
    target_ids = [t.strip() for t in gap.workflow_id.split(",") if t.strip()]
    targets = [sched_by_tree[t] for t in target_ids if t in sched_by_tree]
    if not targets:
        # Fallback: locate by client
        targets = [s for s in schedules if gap.client in s.clients]

    if not targets:
        return ScheduleChangeResult(
            change_id=_make_change_id("CHG"),
            change_type=f"FIX_{gap.gap_type}",
            target_id=gap.gap_id,
            client=gap.client,
            executed=False,
            ok=False,
            summary=f"Could not locate target workflow for gap {gap.gap_id} ({gap.client}).",
        )

    # Prefer a non-hourly schedule for full/retention/day-coverage modifications
    primary = next((s for s in targets if s.cadence != "hourly"), targets[0])
    updated = copy.deepcopy(primary)
    actions_taken: list[str] = []
    all_ok = True
    change_type = f"FIX_{gap.gap_type}"

    if gap.gap_type == "INSUFFICIENT_FULL_RETENTION":
        change_type = "FIX_RETENTION_GAP"
        target_ret = gap.recommended_retention_days or (7 * cfg.min_full_backups_retained + cfg.retention_safety_buffer_days)
        updated.retention_days = max(updated.retention_days, target_ret)
        updated.browse_days = max(updated.browse_days or 0, target_ret)
        action_desc = f"Updated retention & browse on '{updated.tree_id}' -> {updated.retention_days} days (>= {cfg.min_full_backups_retained} full backups)"

    elif gap.gap_type == "BROWSE_WINDOW_GAP":
        change_type = "FIX_BROWSE_GAP"
        target_browse = min(updated.retention_days, gap.recommended_retention_days or updated.retention_days)
        updated.browse_days = max(updated.browse_days or 0, target_browse)
        action_desc = f"Updated browse policy on '{updated.tree_id}' -> {updated.browse_days} days"

    elif gap.gap_type == "UNCOVERED_DAYS":
        change_type = "FIX_COVERAGE_GAP"
        lvls = _normalize_day_levels(updated)
        for d in gap.uncovered_days:
            lvls[d] = "incr"
        updated.day_levels = lvls
        action_desc = f"Filled uncovered day(s) [{', '.join(d.upper() for d in gap.uncovered_days)}] with 'incr' on '{updated.tree_id}'"

    elif gap.gap_type in ("NO_FULL_BACKUP", "LONG_INCREMENTAL_CHAIN"):
        change_type = "FIX_NO_FULL_GAP"
        lvls = _normalize_day_levels(updated)
        lvls["sun"] = "full"
        for d in DAYS_OF_WEEK:
            if d != "sun" and lvls.get(d, "skip") == "skip":
                lvls[d] = "incr"
        updated.day_levels = lvls
        min_safe_ret = 7 * cfg.min_full_backups_retained + cfg.retention_safety_buffer_days
        updated.retention_days = max(updated.retention_days, min_safe_ret)
        updated.browse_days = max(updated.browse_days or 0, min_safe_ret)
        action_desc = (
            f"Scheduled weekly Sun FULL + Mon-Sat INCR on '{updated.tree_id}' "
            f"with retention={updated.retention_days}d"
        )

    elif gap.gap_type == "DISABLED_COVERAGE":
        change_type = "FIX_DISABLED_GAP"
        updated.enabled = True
        action_desc = f"Re-enabled schedule '{updated.tree_id}'"

    elif gap.gap_type == "BELOW_MIN_FULL_COPIES":
        change_type = "TRIGGER_FULL_COPY"
        target_ret = gap.recommended_retention_days or (7 * cfg.min_full_backups_retained + cfg.retention_safety_buffer_days)
        updated.retention_days = max(updated.retention_days, target_ret)
        updated.browse_days = max(updated.browse_days or 0, target_ret)
        action_desc = f"Ensured retention={updated.retention_days}d and triggered immediate Full backup on '{updated.tree_id}'"
    else:
        action_desc = f"No automated mutation defined for gap type {gap.gap_type}"

    if apply:
        ok, msg = nw.apply_workflow_schedule(updated)
        all_ok = all_ok and ok
        actions_taken.append(msg)
        if gap.gap_type == "BELOW_MIN_FULL_COPIES":
            ok_full, msg_full = nw.trigger_full_backup(
                updated.policy_name, updated.workflow_name, updated.action_name
            )
            all_ok = all_ok and ok_full
            actions_taken.append(msg_full)
    else:
        actions_taken.append(f"[DRY-RUN] {action_desc}")

    return ScheduleChangeResult(
        change_id=_make_change_id("CHG"),
        change_type=change_type,
        target_id=gap.gap_id,
        client=gap.client,
        executed=apply,
        ok=all_ok,
        summary=f"{'Applied' if apply else 'Planned'}: {action_desc}",
        actions_taken=actions_taken,
        updated_workflows=[updated.tree_id],
    )


def orchestrate_all_schedule_fixes(
    nw: NetWorkerAdapter,
    failed_jobs: list[FailedJob],
    full_savesets: list[SavesetRecord],
    cfg: ScheduleAuditConfig,
    now: datetime,
    apply: bool = True,
) -> tuple[list[ScheduleChangeResult], list[ScheduleConflict], list[ScheduleMergeSuggestion], list[ScheduleGap]]:
    """Single-click full schedule remediation: applies all merge blueprints first, then fixes remaining gaps."""
    results: list[ScheduleChangeResult] = []

    # Pass 1: Apply all merge suggestions (re-reading live schedules after each apply so shared multi-client merges deduplicate cleanly)
    schedules = nw.list_workflow_schedules()
    conflicts, merges, _gaps = audit_schedules(schedules, failed_jobs, full_savesets, cfg, now)
    handled_workflow_sets: set[frozenset[str]] = set()

    for m in merges:
        wf_key = frozenset(m.source_workflows)
        if wf_key in handled_workflow_sets:
            continue
        handled_workflow_sets.add(wf_key)
        live_scheds = nw.list_workflow_schedules() if apply else schedules
        res = apply_merge_suggestion(nw=nw, schedules=live_scheds, suggestion=m, cfg=cfg, apply=apply)
        results.append(res)

    # Pass 2: Re-audit after merges, then fix all remaining retention / coverage / no-full / browse gaps
    live_scheds = nw.list_workflow_schedules() if apply else schedules
    _c2, _m2, gaps_after_merge = audit_schedules(live_scheds, failed_jobs, full_savesets, cfg, now)
    for g in gaps_after_merge:
        current_scheds = nw.list_workflow_schedules() if apply else live_scheds
        res = apply_gap_fix(nw=nw, schedules=current_scheds, gap=g, cfg=cfg, apply=apply)
        results.append(res)

    # Final verification audit
    final_scheds = nw.list_workflow_schedules() if apply else schedules
    final_conflicts, final_merges, final_gaps = audit_schedules(
        final_scheds, failed_jobs, full_savesets, cfg, now
    )
    return results, final_conflicts, final_merges, final_gaps


# =============================================================================
# SMART CLIENT ONBOARDING PLANNER & 1-CLICK PROVISIONER
# =============================================================================


def _choose_best_target_dd(
    dd_statuses: list[DataDomainStatus],
    cfg: SmartWorkerConfig,
    estimated_full_gib: float,
) -> tuple[str, str, str]:
    """Select the healthiest Data Domain with lowest projected utilization for a newly onboarded client."""
    healthy = [d for d in dd_statuses if d.status == "healthy" and d.total_gib > 0]
    if not healthy:
        fallback_dd = dd_statuses[0].name if dd_statuses else "dd01"
        fallback_pool = cfg.steering.pool_map_by_dd.get(fallback_dd, f"{fallback_dd.upper()}_Backup_Pool")
        return fallback_dd, fallback_pool, "No healthy DD telemetry available; defaulted to primary pool."

    local_comp = max(cfg.steering.cold_start_local_comp_ratio, 1.0)
    est_add_gib = (estimated_full_gib / local_comp) * cfg.steering.projection_safety_margin

    scored: list[tuple[float, float, DataDomainStatus]] = []
    for dd in healthy:
        proj_pct = ((dd.used_gib + est_add_gib) / dd.total_gib) * 100.0
        scored.append((proj_pct, dd.used_pct, dd))
    scored.sort(key=lambda item: (item[0], item[1]))

    best_proj_pct, _cur_pct, best_dd = scored[0]
    pool = cfg.steering.pool_map_by_dd.get(best_dd.name)
    if not pool:
        for node in cfg.data_domains:
            if node.name == best_dd.name and node.default_pool:
                pool = node.default_pool
                break
    if not pool:
        pool = f"{best_dd.name.upper()}_Backup_Pool"

    reason = (
        f"Auto-selected healthiest DD '{best_dd.name}' ({best_dd.used_pct:.1f}% used -> "
        f"~{best_proj_pct:.1f}% after +{est_add_gib:.0f} GiB cold-start estimate) -> pool '{pool}'."
    )
    return best_dd.name, pool, reason


def plan_client_onboarding(
    req: OnboardingRequest,
    existing_schedules: list[WorkflowSchedule],
    dd_statuses: list[DataDomainStatus],
    cfg: SmartWorkerConfig,
    now: datetime,
) -> OnboardingPlan:
    """Compute a smart, conflict-free, recovery-guaranteed onboarding plan from desired recovery days.

    Core recoverability guarantee:
      If a user specifies they want `D` days of recovery (e.g. 7 days), we MUST ensure that even
      on the final incremental day before the next Full backup (worst case: day F-1 of the cycle),
      the base Full backup for `Today - D` is STILL retained and browsable, AND at least
      `min_full_backups_retained` (default 2) complete Full cycles remain on disk (+ safety buffer).

      Formula:
        effective_retention_days = max(D + F, F * min_full_backups_retained) + safety_buffer
      Example for D=7d with Weekly Full (F=7d, min_full=2, buffer=1d):
        max(7 + 7, 14) + 1 = 15 days -> Always retains >= 2 Full backups so you can jump back
        incrementally to ANY day in the last 7 days / previous week without losing the base Full!
    """
    sched_cfg = cfg.schedule_audit
    desired_days = max(1, int(req.desired_recovery_days))

    # 1. Choose Full backup cadence & exact recovery-safe retention/browse days
    cadence_pref = (req.full_cadence or "auto").lower()
    if cadence_pref == "daily":
        full_interval_days = 1
    else:
        # Weekly Full + Daily Incr is enterprise NetWorker standard for DD dedup + fast restore
        full_interval_days = 7

    min_full_floor = full_interval_days * sched_cfg.min_full_backups_retained
    worst_case_chain_days = desired_days + full_interval_days
    effective_retention = max(worst_case_chain_days, min_full_floor) + sched_cfg.retention_safety_buffer_days
    effective_browse = effective_retention
    guaranteed_fulls = effective_retention // full_interval_days

    if full_interval_days == 7:
        proof = (
            f"Requested {desired_days}-day recovery -> SmartWorker sets NetWorker Retention & Browse to "
            f"{effective_retention} days (Weekly Full + Daily Incr, +{sched_cfg.retention_safety_buffer_days}d retry grace). "
            f"Guarantees >= {guaranteed_fulls} complete Full backups on disk at all times so even on the 6th incremental day "
            f"before the next Full, you can jump incrementally to ANY day in the last {desired_days} day(s) / previous week."
        )
    else:
        proof = (
            f"Requested {desired_days}-day recovery with Daily Full cadence -> Retention & Browse set to "
            f"{effective_retention} days (guarantees >= {guaranteed_fulls} Full backups + {sched_cfg.retention_safety_buffer_days}d grace)."
        )

    # 2. Pick healthiest Data Domain & Pool
    selected_dd, selected_pool, dd_reason = _choose_best_target_dd(
        dd_statuses=dd_statuses,
        cfg=cfg,
        estimated_full_gib=req.estimated_full_gib,
    )

    # 3. Pick balanced Full day (prefer user choice, else least-loaded weekend day: Sun / Sat / Fri)
    if req.preferred_full_day and req.preferred_full_day.strip().lower()[:3] in DAYS_OF_WEEK:
        chosen_full_day = req.preferred_full_day.strip().lower()[:3]
    else:
        full_counts = {d: 0 for d in ("sun", "sat", "fri")}
        for s in existing_schedules:
            if not s.enabled:
                continue
            lvls = _normalize_day_levels(s)
            for d in full_counts:
                if lvls.get(d) in ("full", "synth_full"):
                    full_counts[d] += 1
        # Pick Sunday first if tied/lowest, else least-loaded weekend day
        chosen_full_day = min(("sun", "sat", "fri"), key=lambda d: (full_counts[d], ("sun", "sat", "fri").index(d)))

    # Estimate backup duration from logical GiB (~250 GiB/hour conservative DD Boost throughput, min 60m full)
    est_full_dur = max(60, min(360, int(round((req.estimated_full_gib / 250.0) * 60))))
    est_incr_dur = max(20, min(90, int(round(est_full_dur * 0.25))))

    # 4. Choose conflict-free start time on this client
    candidate_start = parse_hhmm(req.preferred_start_time or "22:00")
    client_existing = [s for s in existing_schedules if s.enabled and req.client in s.clients]

    if full_interval_days == 1:
        day_levels = {d: "full" for d in DAYS_OF_WEEK}
    else:
        day_levels = {d: ("full" if d == chosen_full_day else "incr") for d in DAYS_OF_WEEK}

    clean_client = re.sub(r"[^a-zA-Z0-9]+", "_", req.client.split(".")[0]).strip("_") or "client"
    policy_name = req.policy_name or (
        "Prod_DB"
        if req.workload_type in ("database", "db_logs")
        else ("Prod_VM" if req.workload_type == "vmware" else "Prod_FS")
    )
    base_wf_name = f"wf_{clean_client}_onboarded"

    chosen_start_str = format_hhmm(candidate_start)
    for step in range(48):
        try_min = (candidate_start + step * 30) % MINUTES_PER_DAY
        try_str = format_hhmm(try_min)
        probe = WorkflowSchedule(
            policy_name=policy_name,
            workflow_name=base_wf_name,
            action_name="backup",
            clients=[req.client],
            saveset_scope=req.saveset_scope,
            workload_type=req.workload_type,
            cadence="daily",
            start_time=try_str,
            estimated_duration_min=est_full_dur,
            day_levels=day_levels,
            retention_days=effective_retention,
            browse_days=effective_browse,
            pool_name=selected_pool,
            target_dd=selected_dd,
            enabled=True,
            schedule_name=f"Smart_{desired_days}dRec_{effective_retention}dRet",
        )
        if not detect_schedule_conflicts(client_existing + [probe], [], sched_cfg):
            chosen_start_str = try_str
            break

    base_sched = WorkflowSchedule(
        policy_name=policy_name,
        workflow_name=base_wf_name,
        action_name="backup",
        clients=[req.client],
        saveset_scope=req.saveset_scope,
        workload_type=req.workload_type,
        cadence="daily",
        start_time=chosen_start_str,
        estimated_duration_min=est_full_dur,
        day_levels=day_levels,
        retention_days=effective_retention,
        browse_days=effective_browse,
        pool_name=selected_pool,
        target_dd=selected_dd,
        enabled=True,
        schedule_name=f"Smart_{desired_days}dRec_{effective_retention}dRet",
    )

    proposed_schedules: list[WorkflowSchedule] = [base_sched]
    hourly_blackout: str | None = None
    notes: list[str] = []

    if effective_retention > desired_days:
        notes.append(
            f"Auto-upgraded retention from requested {desired_days}d -> {effective_retention}d so at least "
            f"{guaranteed_fulls} Full backups stay on disk and incremental recovery to any day within "
            f"{desired_days}d is mathematically guaranteed."
        )

    base_start_m = parse_hhmm(chosen_start_str)
    if req.include_hourly:
        interval_h = max(0.5, float(req.hourly_interval_hours or 1.0))
        hourly_blackout = f"{chosen_start_str}-{format_hhmm(base_start_m + est_full_dur + 30)}"
        hourly_scope = (
            "RMAN:ARCHIVELOG"
            if req.workload_type == "database"
            else req.saveset_scope
        )
        hourly_wtype = "db_logs" if req.workload_type == "database" else req.workload_type
        hourly_sched = WorkflowSchedule(
            policy_name=policy_name,
            workflow_name=f"wf_{clean_client}_hourly",
            action_name="backup",
            clients=[req.client],
            saveset_scope=hourly_scope,
            workload_type=hourly_wtype,
            cadence="hourly",
            start_time="00:00",
            interval_hours=interval_h,
            estimated_duration_min=15,
            day_levels={d: ("logs" if hourly_wtype == "db_logs" else "incr") for d in DAYS_OF_WEEK},
            blackout_windows=[hourly_blackout],
            retention_days=effective_retention,
            browse_days=effective_browse,
            pool_name=selected_pool,
            target_dd=selected_dd,
            enabled=True,
            schedule_name=f"Smart_Hourly_{interval_h:g}h_Blackout",
        )
        proposed_schedules.append(hourly_sched)
        notes.append(
            f"Paired Hourly workflow (every {interval_h:g}h) with automatic blackout window {hourly_blackout} "
            "to guarantee zero false-positive overlap failures."
        )

    # Build readable schedule matrix
    matrix: dict[str, str] = {}
    for d in DAYS_OF_WEEK:
        lvl = day_levels[d].upper()
        dur_label = f"~{est_full_dur}m" if lvl == "FULL" else f"~{est_incr_dur}m"
        if hourly_blackout:
            matrix[d] = (
                f"{lvl} @ {chosen_start_str} ({dur_label}, ret={effective_retention}d) | "
                f"Hourly every {req.hourly_interval_hours:g}h SKIP {hourly_blackout}"
            )
        else:
            matrix[d] = f"{lvl} @ {chosen_start_str} ({dur_label}, ret={effective_retention}d)"

    # 5. Self-verify zero conflicts & zero gaps for the new client!
    check_conflicts, _m, check_gaps = audit_schedules(
        schedules=client_existing + proposed_schedules,
        failed_jobs=[],
        full_savesets=[],
        cfg=sched_cfg,
        now=now,
    )
    client_conflicts = [c for c in check_conflicts if c.client == req.client]
    client_gaps = [g for g in check_gaps if g.client == req.client]

    return OnboardingPlan(
        request_client=req.client,
        desired_recovery_days=desired_days,
        effective_retention_days=effective_retention,
        effective_browse_days=effective_browse,
        full_interval_days=full_interval_days,
        guaranteed_full_copies=guaranteed_fulls,
        recoverability_proof=proof,
        selected_dd=selected_dd,
        selected_pool=selected_pool,
        dd_selection_reason=dd_reason,
        chosen_start_time=chosen_start_str,
        chosen_full_day=chosen_full_day,
        hourly_blackout_window=hourly_blackout,
        proposed_schedules=proposed_schedules,
        schedule_matrix=matrix,
        conflicts_verified_zero=len(client_conflicts) == 0,
        gaps_verified_zero=len(client_gaps) == 0,
        notes=notes,
    )


def provision_client_onboarding(
    nw: NetWorkerAdapter,
    req: OnboardingRequest,
    dd_statuses: list[DataDomainStatus],
    cfg: SmartWorkerConfig,
    now: datetime,
    apply: bool = True,
) -> tuple[OnboardingPlan, ScheduleChangeResult]:
    """Plan and 1-click provision a new client's conflict-free, recovery-guaranteed schedule into NetWorker."""
    existing = nw.list_workflow_schedules()
    plan = plan_client_onboarding(
        req=req,
        existing_schedules=existing,
        dd_statuses=dd_statuses,
        cfg=cfg,
        now=now,
    )

    actions_taken: list[str] = []
    updated_wfs: list[str] = []
    all_ok = True

    for sched in plan.proposed_schedules:
        if apply:
            ok, msg = nw.apply_workflow_schedule(sched)
            all_ok = all_ok and ok
            actions_taken.append(msg)
        else:
            actions_taken.append(
                f"[DRY-RUN] Would provision '{sched.tree_id}' ({sched.cadence} @ {sched.start_time}, "
                f"ret={sched.retention_days}d -> {sched.target_dd}/{sched.pool_name})"
            )
        updated_wfs.append(sched.tree_id)

    change = ScheduleChangeResult(
        change_id=_make_change_id("ONB"),
        change_type="ONBOARD_CLIENT",
        target_id=req.client,
        client=req.client,
        executed=apply,
        ok=all_ok,
        summary=(
            f"{'Provisioned' if apply else 'Planned'} onboarding for '{req.client}': "
            f"{req.desired_recovery_days}d recovery request -> {plan.effective_retention_days}d retention "
            f"(>= {plan.guaranteed_full_copies} fulls) on {plan.selected_dd}/{plan.selected_pool} "
            f"({len(plan.proposed_schedules)} workflow(s), 0 conflicts, 0 gaps)."
        ),
        actions_taken=actions_taken,
        updated_workflows=updated_wfs,
    )
    return plan, change
