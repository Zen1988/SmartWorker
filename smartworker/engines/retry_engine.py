"""Deterministic failure classifier and smart auto-retry engine."""

from __future__ import annotations

import re
from datetime import datetime, timedelta

from smartworker.adapters.base import NetWorkerAdapter
from smartworker.config import RetryConfig, RetryRule
from smartworker.db import StateStore
from smartworker.models import FailedJob, RetryDecision, ScheduleConflict

# Strict safety precedence: credential/auth MUST always be evaluated first
# so we never accidentally retry an auth failure that also logged a timeout.
CATEGORY_PRECEDENCE = (
    "credential_auth",
    "schedule_conflict",
    "capacity_full",
    "config_missing",
    "transient",
)


def classify_failure(
    job: FailedJob, rules: list[RetryRule]
) -> tuple[str, RetryRule | None]:
    """Classify a failed job's error message + log excerpt deterministically."""
    haystack = f"{job.error_message}\n{job.log_excerpt}"
    for category in CATEGORY_PRECEDENCE:
        for rule in rules:
            if rule.category != category:
                continue
            if re.search(rule.pattern, haystack, re.IGNORECASE):
                return category, rule
    return "unknown", None


def _is_within_allowed_window(now: datetime, start_hour: int, end_hour: int) -> bool:
    hour = now.hour
    if start_hour <= end_hour:
        return start_hour <= hour <= end_hour
    # Overnight wrap-around window (e.g., 22..06)
    return hour >= start_hour or hour <= end_hour


def evaluate_and_retry_jobs(
    nw: NetWorkerAdapter,
    store: StateStore,
    failed_jobs: list[FailedJob],
    cfg: RetryConfig,
    rules: list[RetryRule],
    now: datetime,
    apply: bool,
    readonly_dds: set[str] | None = None,
    schedule_conflicts: list[ScheduleConflict] | None = None,
) -> list[RetryDecision]:
    """Classify failed jobs and execute safe retries when `apply=True`."""
    if not cfg.enabled:
        return []

    decisions: list[RetryDecision] = []
    ro_dd_set = readonly_dds or set()
    conflict_by_job_id: dict[str, ScheduleConflict] = {}
    for conf in schedule_conflicts or []:
        for jid in conf.false_positive_job_ids:
            conflict_by_job_id[jid] = conf

    since_day = now - timedelta(hours=24)
    in_window = _is_within_allowed_window(now, cfg.allowed_hours_start, cfg.allowed_hours_end)

    for job in failed_jobs:
        tree_id = f"{job.policy_name}/{job.workflow_name}/{job.action_name}"
        category, rule = classify_failure(job, rules)
        rule_id = rule.rule_id if rule else None
        pattern = rule.pattern if rule else None

        if category == "credential_auth":
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category=category,
                    matched_rule_id=rule_id,
                    matched_pattern=pattern,
                    decision="BLOCK_CREDENTIAL",
                    reason=(
                        f"Credential/auth error matched [{rule_id}] — retry BLOCKED "
                        "to prevent account lockout; requires credential verification."
                    ),
                )
            )
            continue

        matched_conflict = conflict_by_job_id.get(job.job_id)
        if category == "schedule_conflict" or (
            matched_conflict is not None and category in ("transient", "unknown")
        ):
            conflict_ref = (
                f" Correlated with schedule overlap [{matched_conflict.conflict_id}]: "
                f"{matched_conflict.workflow_a} <-> {matched_conflict.workflow_b} ({matched_conflict.overlap_window})."
                if matched_conflict is not None
                else ""
            )
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category="schedule_conflict",
                    matched_rule_id=rule_id or (matched_conflict.conflict_id if matched_conflict else None),
                    matched_pattern=pattern,
                    decision="FALSE_POSITIVE_SCHEDULE_CONFLICT",
                    reason=(
                        "False-positive backup failure caused by overlapping NetWorker schedule — "
                        f"blind retry suppressed; consolidate/stagger schedules instead.{conflict_ref}"
                    ),
                )
            )
            continue

        if category == "capacity_full":
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category=category,
                    matched_rule_id=rule_id,
                    matched_pattern=pattern,
                    decision="BLOCK_CAPACITY",
                    reason=(
                        f"Capacity/media full matched [{rule_id}] — blind retry BLOCKED; "
                        "deferred to Data Domain steering / incident recovery."
                    ),
                )
            )
            continue

        if category == "config_missing":
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category=category,
                    matched_rule_id=rule_id,
                    matched_pattern=pattern,
                    decision="BLOCK_CONFIG",
                    reason=(
                        f"Configuration/missing target matched [{rule_id}] — retry BLOCKED; "
                        "fix client/saveset configuration."
                    ),
                )
            )
            continue

        if category != "transient":
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category="unknown",
                    matched_rule_id=None,
                    matched_pattern=None,
                    decision="ALERT_UNKNOWN",
                    reason="Unclassified failure — not auto-retried by default; inspect job logs.",
                )
            )
            continue

        # Safety guard: do NOT retry transient failures onto a DD currently marked read-only!
        if job.target_dd and job.target_dd in ro_dd_set:
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category=category,
                    matched_rule_id=rule_id,
                    matched_pattern=pattern,
                    decision="BLOCK_DD_READONLY",
                    reason=(
                        f"Transient error [{rule_id}], but target DD '{job.target_dd}' is currently READ-ONLY — "
                        "holding retry until NetWorker service restart & DD read-write recovery complete."
                    ),
                )
            )
            continue

        # Transient error: apply retry cap and window guardrails
        prior_retries = store.count_executed_retries_since(
            job_id=job.job_id,
            tree_id=tree_id,
            client=job.client,
            since=since_day,
        )
        if prior_retries >= cfg.max_retries_per_job_per_day:
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category=category,
                    matched_rule_id=rule_id,
                    matched_pattern=pattern,
                    decision="SKIP_MAX_RETRIES",
                    reason=(
                        f"Transient error [{rule_id}], but retry cap reached "
                        f"({prior_retries}/{cfg.max_retries_per_job_per_day} in last 24h)."
                    ),
                )
            )
            continue

        if not in_window:
            decisions.append(
                RetryDecision(
                    job_id=job.job_id,
                    tree_id=tree_id,
                    client=job.client,
                    category=category,
                    matched_rule_id=rule_id,
                    matched_pattern=pattern,
                    decision="SKIP_OUTSIDE_WINDOW",
                    reason=(
                        f"Transient error [{rule_id}], but current hour ({now.hour:02d}:00) is "
                        f"outside allowed retry window ({cfg.allowed_hours_start:02d}:00-{cfg.allowed_hours_end:02d}:00)."
                    ),
                )
            )
            continue

        decision = RetryDecision(
            job_id=job.job_id,
            tree_id=tree_id,
            client=job.client,
            category=category,
            matched_rule_id=rule_id,
            matched_pattern=pattern,
            decision="RETRY",
            reason=(
                f"Transient failure matched [{rule_id}] ({rule.description if rule else ''}); "
                f"safe to restart failed action (retries used in 24h: {prior_retries}/{cfg.max_retries_per_job_per_day})."
            ),
        )
        if apply:
            ok, msg = nw.restart_failed_job(job)
            decision.executed = True
            decision.execution_ok = ok
            decision.execution_message = msg
        decisions.append(decision)

    return decisions
