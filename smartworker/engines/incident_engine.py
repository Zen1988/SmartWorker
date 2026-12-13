"""Incident correlation engine: catches storage-full -> stuck/zombie jobs -> DD read-only -> failure storms.

Produces actionable, deterministic IncidentAdvisory recommendations (such as suggesting a
NetWorker service restart to clear zombie nsrmmd/nsrjobd locks and recover read-only DD Boost devices).
"""

from __future__ import annotations

from datetime import datetime

from smartworker.config import IncidentConfig
from smartworker.models import (
    ActiveJob,
    DataDomainStatus,
    IncidentAdvisory,
    NetWorkerDevice,
    RetryDecision,
)


def find_stuck_jobs(
    active_jobs: list[ActiveJob],
    stuck_job_hours: float,
    now: datetime,
) -> list[ActiveJob]:
    """Identify active NetWorker jobs that are explicitly stale/zombie or exceeded stuck_job_hours."""
    stuck: list[ActiveJob] = []
    for job in active_jobs:
        elapsed_hours = max(0.0, (now - job.started_at).total_seconds() / 3600.0)
        if job.state.upper() in ("STALE", "ZOMBIE", "HUNG") or elapsed_hours >= stuck_job_hours:
            stuck.append(job)
    return stuck


def detect_incidents(
    dd_statuses: list[DataDomainStatus],
    devices: list[NetWorkerDevice],
    active_jobs: list[ActiveJob],
    retry_decisions: list[RetryDecision],
    cfg: IncidentConfig,
    now: datetime,
) -> tuple[list[IncidentAdvisory], list[NetWorkerDevice], list[ActiveJob]]:
    """Correlate DD read-only state, NetWorker device read-only flags, stuck/zombie jobs, and failure storms."""
    readonly_devices = [d for d in devices if d.read_only or d.service_mode]
    stuck_jobs = find_stuck_jobs(active_jobs, cfg.stuck_job_hours, now)

    if not cfg.enabled:
        return [], readonly_devices, stuck_jobs

    readonly_dds = [d for d in dd_statuses if d.status == "read_only"]
    affected_dd_names = sorted(
        {d.name for d in readonly_dds}
        | {dev.target_dd for dev in readonly_devices if dev.target_dd}
        | {j.target_dd for j in stuck_jobs if j.target_dd}
    )

    capacity_or_ro_failures = [
        r for r in retry_decisions if r.category == "capacity_full" or r.decision == "BLOCK_CAPACITY"
    ]
    storm_detected = len(capacity_or_ro_failures) >= cfg.failure_storm_threshold
    has_readonly = bool(readonly_dds or readonly_devices)
    has_stuck = bool(stuck_jobs)

    dd_by_name = {d.name: d for d in dd_statuses}
    critically_full_dds = [
        name for name in affected_dd_names
        if name in dd_by_name and dd_by_name[name].used_pct >= cfg.dd_critical_full_pct
    ]

    incidents: list[IncidentAdvisory] = []

    # Case 1 (CRITICAL): Full/Read-Only Cascade with Stuck/Zombie Jobs and/or Failure Storm
    # -> Recommend restarting NetWorker service to clear zombie processes & recover read-only locks!
    if has_readonly and (has_stuck or storm_detected):
        ro_dev_names = [d.name for d in readonly_devices]
        stuck_ids = [
            f"{j.job_id} ({j.client}, {max(0.0, (now - j.started_at).total_seconds() / 3600.0):.1f}h, state={j.state})"
            for j in stuck_jobs
        ]
        runbook: list[str] = []
        if critically_full_dds:
            dd_list = ", ".join(
                f"{n} ({dd_by_name[n].used_pct:.1f}%)" for n in critically_full_dds
            )
            runbook.append(
                f"FIRST free space on critically full Data Domain(s) [{dd_list}] — run stale/expired purge "
                "(`nsrmm -d` + `nsrim -X`), DD `filesys clean start`, and/or Cloud Tier `data-movement start`. "
                "Restarting NetWorker before freeing space will immediately re-trigger read-only mode."
            )
        runbook.append(
            "Restart NetWorker server services (`systemctl restart networker` or `nsr_shutdown && systemctl start networker`) "
            "to clear stuck/zombie `nsrmmd` / `nsrjobd` / `save` processes holding device locks."
        )
        runbook.append(
            "Verify zero leftover zombie NetWorker processes (`ps -ef | grep -E 'nsrmmd|nsrjobd|save'`) "
            "and confirm DD filesystem is back in read-write mode (`filesys status`)."
        )
        if ro_dev_names:
            runbook.append(
                f"Clear `read only` mode on affected NetWorker DD Boost device(s) [{', '.join(ro_dev_names)}] "
                "via `nsradmin` (`update read only: No; enabled: Yes`) and verify volumes are writable."
            )
        runbook.append(
            f"Re-run SmartWorker dry-run to confirm the {len(capacity_or_ro_failures)} cascade-failed job(s) "
            "can be safely restarted and steering/retries resume normally."
        )

        code = "READONLY_ZOMBIE_CASCADE" if has_stuck else "DD_READONLY_STORM"
        title = (
            "DD Read-Only + Zombie/Stuck Jobs Cascade — Suggest Restart NetWorker Service"
            if has_stuck
            else "DD Marked Read-Only Causing Backup Failure Storm — Suggest Restart NetWorker Service"
        )
        summary = (
            f"Detected {len(readonly_dds)} read-only DD(s), {len(readonly_devices)} read-only NetWorker device(s), "
            f"{len(stuck_jobs)} stuck/zombie job(s) (>= {cfg.stuck_job_hours:.0f}h), and "
            f"{len(capacity_or_ro_failures)} read-only/capacity backup failure(s). "
            "Likely zombie NetWorker processes locking devices after storage exhaustion — recommend restarting NetWorker service."
        )

        incidents.append(
            IncidentAdvisory(
                incident_code=code,
                severity="CRITICAL",
                recommended_action="SUGGEST_RESTART_NETWORKER_SERVICE",
                suggest_networker_restart=True,
                title=title,
                summary=summary,
                affected_dds=affected_dd_names,
                readonly_devices=ro_dev_names,
                stuck_job_ids=stuck_ids,
                cascade_failure_count=len(capacity_or_ro_failures),
                runbook_steps=runbook,
            )
        )

    # Case 2 (CRITICAL): Stuck/Zombie Jobs + Failure Storm even if DD isn't flagged read-only yet
    elif has_stuck and storm_detected:
        stuck_ids = [
            f"{j.job_id} ({j.client}, {max(0.0, (now - j.started_at).total_seconds() / 3600.0):.1f}h, state={j.state})"
            for j in stuck_jobs
        ]
        incidents.append(
            IncidentAdvisory(
                incident_code="STUCK_ZOMBIE_STORM",
                severity="CRITICAL",
                recommended_action="SUGGEST_RESTART_NETWORKER_SERVICE",
                suggest_networker_restart=True,
                title="Stuck/Zombie NetWorker Jobs & Failure Storm — Suggest Restart NetWorker Service",
                summary=(
                    f"Detected {len(stuck_jobs)} stuck/zombie active job(s) alongside "
                    f"{len(capacity_or_ro_failures)} capacity/media failures — recommend restarting NetWorker service "
                    "to release hung sessions."
                ),
                affected_dds=affected_dd_names,
                readonly_devices=[],
                stuck_job_ids=stuck_ids,
                cascade_failure_count=len(capacity_or_ro_failures),
                runbook_steps=[
                    "Inspect stuck job PIDs and confirm no active restores are in progress.",
                    "Restart NetWorker service (`systemctl restart networker`) to clear zombie `nsrmmd`/`nsrjobd` sessions.",
                    "Verify DD capacity and re-run SmartWorker dry-run.",
                ],
            )
        )

    # Case 3 (WARNING): Read-only DD or device observed before a full failure storm hits
    elif has_readonly:
        ro_dev_names = [d.name for d in readonly_devices]
        incidents.append(
            IncidentAdvisory(
                incident_code="DEVICE_READONLY",
                severity="WARNING",
                recommended_action="SUGGEST_CLEAR_READONLY_AND_FREE_SPACE",
                suggest_networker_restart=False,
                title="Data Domain or DD Boost Device Marked Read-Only",
                summary=(
                    f"Detected {len(readonly_dds)} read-only DD(s) and {len(readonly_devices)} read-only "
                    f"device(s) [{', '.join(ro_dev_names) or 'none'}]. Backups targeting these devices will fail until resolved."
                ),
                affected_dds=affected_dd_names,
                readonly_devices=ro_dev_names,
                stuck_job_ids=[],
                cascade_failure_count=len(capacity_or_ro_failures),
                runbook_steps=[
                    "Check DD filesystem capacity (`df` and `filesys status`) and free space if near 100%.",
                    "Verify no hung NetWorker `nsrmmd` processes are locking the DD Boost device.",
                    "Set device(s) back to Read-Write (`read only: No; enabled: Yes`) via `nsradmin`.",
                ],
            )
        )

    # Case 4 (WARNING): Stuck/zombie jobs observed on their own
    elif has_stuck:
        stuck_ids = [
            f"{j.job_id} ({j.client}, {max(0.0, (now - j.started_at).total_seconds() / 3600.0):.1f}h, state={j.state})"
            for j in stuck_jobs
        ]
        incidents.append(
            IncidentAdvisory(
                incident_code="STUCK_ZOMBIE_JOBS",
                severity="WARNING",
                recommended_action="SUGGEST_INSPECT_STUCK_JOBS",
                suggest_networker_restart=False,
                title=f"{len(stuck_jobs)} Stuck / Zombie NetWorker Job(s) Detected",
                summary=(
                    f"Found {len(stuck_jobs)} active job(s) exceeding {cfg.stuck_job_hours:.0f}h or marked stale/zombie. "
                    "If sessions cannot be canceled via `jobkill`, restart NetWorker service."
                ),
                affected_dds=affected_dd_names,
                readonly_devices=[],
                stuck_job_ids=stuck_ids,
                cascade_failure_count=len(capacity_or_ro_failures),
                runbook_steps=[
                    "Attempt `jobkill -j <job_id>` on stuck sessions.",
                    "If jobs remain zombie or hold DD Boost device locks, restart NetWorker service (`systemctl restart networker`).",
                ],
            )
        )

    return incidents, readonly_devices, stuck_jobs
