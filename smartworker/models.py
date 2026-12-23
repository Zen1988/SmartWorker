"""Core domain models for SmartWorker."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(slots=True)
class DataDomainStatus:
    """Live capacity and cleaning telemetry for a Data Domain appliance."""

    name: str
    total_gib: float
    used_gib: float
    cleanable_gib: float
    status: str = "healthy"  # healthy | read_only | degraded | offline
    last_clean_at: datetime | None = None
    clean_running: bool = False
    mtree_usage_gib: dict[str, float] = field(default_factory=dict)
    source_backend: str = "unknown"  # rest | ssh | mock
    cloud_tier_enabled: bool = False
    cloud_total_gib: float = 0.0
    cloud_used_gib: float = 0.0
    cloud_unit_name: str | None = None
    data_movement_running: bool = False
    mtrees: list[MTreeTelemetry] = field(default_factory=list)

    @property
    def avail_gib(self) -> float:
        return max(0.0, self.total_gib - self.used_gib)

    @property
    def used_pct(self) -> float:
        if self.total_gib <= 0:
            return 0.0
        return (self.used_gib / self.total_gib) * 100.0

    @property
    def cloud_used_pct(self) -> float:
        if not self.cloud_tier_enabled or self.cloud_total_gib <= 0:
            return 0.0
        return (self.cloud_used_gib / self.cloud_total_gib) * 100.0


@dataclass(slots=True)
class MTreeTelemetry:
    """Live per-MTree compression and Retention Lock (immutability) telemetry from Data Domain."""

    dd_name: str
    mtree_path: str
    pre_comp_gib: float = 0.0
    post_comp_gib: float = 0.0
    global_comp_factor: float | None = None
    local_comp_factor: float | None = None
    total_comp_ratio: float | None = None
    compression_enabled: bool = True
    retention_lock_enabled: bool = False
    retention_lock_mode: str = "disabled"  # disabled | governance | compliance
    min_retention_days: float | None = None
    max_retention_days: float | None = None
    dd_default_retention_days: float | None = None
    automatic_retention_lock: bool = False
    locked_files_count: int = 0
    locked_gib: float = 0.0
    expired_locked_files_count: int = 0
    expired_unreclaimed_gib: float = 0.0
    earliest_unlock_at: datetime | None = None
    stale_snapshots: list[str] = field(default_factory=list)
    replication_lag_hours: float | None = None
    orphaned_files_count: int = 0
    orphaned_gib: float = 0.0
    dd_clean_enabled: bool = True
    dd_last_clean_at: datetime | None = None

    @property
    def effective_comp_ratio(self) -> float | None:
        if self.total_comp_ratio is not None and self.total_comp_ratio > 0:
            return self.total_comp_ratio
        if self.pre_comp_gib > 0 and self.post_comp_gib > 0:
            return self.pre_comp_gib / self.post_comp_gib
        if self.global_comp_factor is not None and self.local_comp_factor is not None:
            return self.global_comp_factor * self.local_comp_factor
        return None


@dataclass(slots=True)
class WorkflowTree:
    """Represents a movable NetWorker backup tree (Policy -> Workflow -> Pool -> DD)."""

    policy_name: str
    workflow_name: str
    action_name: str
    pool_name: str
    target_dd: str
    clients: list[str]
    retention_days: int
    latest_full_logical_gib: float
    daily_incr_logical_gib: float
    current_post_comp_gib: float
    clone_dd: str | None = None
    steering_locked: bool = False
    is_running: bool = False
    mtree_name: str | None = None
    immutability_enabled: bool = False

    @property
    def tree_id(self) -> str:
        return f"{self.policy_name}/{self.workflow_name}/{self.action_name}"


@dataclass(slots=True)
class SavesetRecord:
    """A NetWorker saveset record (typically full backups for growth tracking)."""

    ssid: str
    client: str
    saveset_name: str
    level: str  # full | incr | diff | synth_full
    completed_at: datetime
    logical_gib: float
    post_comp_gib: float | None = None
    policy_name: str = ""
    workflow_name: str = ""
    target_dd: str = ""
    saveset_type: str = "filesystem"  # filesystem | vmware | database
    vm_name: str | None = None
    vcenter: str | None = None
    cbt_enabled: bool | None = None
    vmdk_sizes_gib: dict[str, float] = field(default_factory=dict)

    @property
    def object_key(self) -> str:
        if self.saveset_type == "vmware" and self.vm_name:
            return f"vm:{self.vm_name}"
        return f"{self.client}:{self.saveset_name}"

    @property
    def dedup_ratio(self) -> float | None:
        if self.post_comp_gib is not None and self.post_comp_gib > 0:
            return self.logical_gib / self.post_comp_gib
        return None


@dataclass(slots=True)
class FileIndexEntry:
    """A file/path entry from NetWorker Client File Index (CFI / nsrinfo)."""

    path: str
    size_bytes: int
    mtime: datetime | None = None


@dataclass(slots=True)
class FileDelta:
    """Change in size for a specific file or directory between two full backups."""

    path: str
    previous_gib: float
    current_gib: float
    delta_gib: float
    status: str  # new | grown | vmdk_grown | cbt_reset


@dataclass(slots=True)
class FailedJob:
    """A failed NetWorker workflow/action job returned by NetWorker."""

    job_id: str
    policy_name: str
    workflow_name: str
    action_name: str
    client: str
    failed_at: datetime
    exit_code: int
    error_message: str
    log_excerpt: str = ""
    target_dd: str = ""


@dataclass(slots=True)
class DriftEvent:
    """Out-of-band change detected between live NetWorker state and SmartWorker DB."""

    tree_id: str
    previous_dd: str
    live_dd: str
    previous_pool: str
    live_pool: str
    detected_at: datetime
    note: str


@dataclass(slots=True)
class RetryDecision:
    """Deterministic classification and action for a failed NetWorker job."""

    job_id: str
    tree_id: str
    client: str
    category: str  # credential_auth | capacity_full | config_missing | transient | unknown
    matched_rule_id: str | None
    matched_pattern: str | None
    decision: str  # RETRY | BLOCK_CREDENTIAL | BLOCK_CAPACITY | BLOCK_CONFIG | SKIP_MAX_RETRIES | SKIP_OUTSIDE_WINDOW | ALERT_UNKNOWN
    reason: str
    executed: bool = False
    execution_ok: bool | None = None
    execution_message: str = ""


@dataclass(slots=True)
class GrowthAnomaly:
    """Detected backup growth anomaly with transparent baseline math and drill-down."""

    object_key: str
    client: str
    saveset_name: str
    saveset_type: str
    workflow_name: str
    target_dd: str
    anomaly_type: str  # NEW_OBJECT | SIZE_JUMP | DEDUP_DROP
    latest_ssid: str
    previous_ssid: str | None
    actual_gib: float
    expected_gib: float
    median_gib: float
    linear_slope_gib_per_day: float
    delta_gib: float
    delta_pct: float
    history_count: int
    reason: str
    top_contributors: list[FileDelta] = field(default_factory=list)


@dataclass(slots=True)
class SteeringCandidateEvaluation:
    """Full transparent calculation record for a single steering candidate."""

    tree_id: str
    policy_name: str
    workflow_name: str
    action_name: str
    source_dd: str
    target_dd: str
    target_pool: str | None
    retention_days: int
    latest_full_logical_gib: float
    daily_incr_logical_gib: float
    current_source_post_comp_gib: float
    projected_target_initial_gib: float
    projected_target_steady_gib: float
    projected_target_add_gib: float
    source_effective_pct_before: float
    source_effective_pct_after: float
    target_pct_before: float
    target_pct_after: float
    decision: str  # SELECTED | SKIP_TARGET_CEILING | SKIP_CLONE_CONFLICT | SKIP_ANOMALY_BLOAT | SKIP_LOCKED | SKIP_COOLDOWN | SKIP_RUNNING | SKIP_GOAL_MET
    reason: str
    executed: bool = False
    execution_ok: bool | None = None
    execution_message: str = ""


@dataclass(slots=True)
class StaleSaveset:
    """An expired, recyclable, aborted, incomplete, or suspect saveset on Active Tier."""

    ssid: str
    cloneid: str
    client: str
    saveset_name: str
    target_dd: str
    volume: str
    pool_name: str
    created_at: datetime
    state: str  # expired | recyclable | aborted | incomplete | suspect
    logical_gib: float
    estimated_post_comp_gib: float
    retention_expires_at: datetime | None = None
    mtree_name: str | None = None
    retention_lock_expires_at: datetime | None = None
    dependent_child_ssids: list[str] = field(default_factory=list)


@dataclass(slots=True)
class CleanupDecision:
    """Deterministic decision for a single stale/expired/aborted saveset."""

    ssid: str
    cloneid: str
    client: str
    saveset_name: str
    target_dd: str
    state: str
    age_hours: float
    estimated_reclaim_gib: float
    decision: str  # PURGE | SKIP_GRACE_PERIOD | SKIP_UNEXPIRED | SKIP_DISABLED_TYPE
    reason: str
    executed: bool = False
    execution_ok: bool | None = None
    execution_message: str = ""


@dataclass(slots=True)
class MaintenanceAction:
    """System-level cleanup/reclamation trigger (nsrim -X, DD filesys clean, DD data-movement)."""

    action_type: str  # NSRIM_EXPIRE | DD_FILESYS_CLEAN | DD_DATA_MOVEMENT
    target: str
    expected_reclaim_gib: float
    reason: str
    executed: bool = False
    execution_ok: bool | None = None
    execution_message: str = ""


@dataclass(slots=True)
class CloudTierCandidate:
    """An active-tier saveset eligible to be moved (oldest first) to Cloud Tier."""

    ssid: str
    cloneid: str
    client: str
    saveset_name: str
    target_dd: str
    pool_name: str
    mtree_name: str
    created_at: datetime
    logical_gib: float
    estimated_post_comp_gib: float
    retention_expires_at: datetime | None = None
    already_on_cloud_tier: bool = False


@dataclass(slots=True)
class CloudTierDecision:
    """Deterministic calculation for moving an oldest object from Active Tier -> Cloud Tier."""

    ssid: str
    cloneid: str
    client: str
    saveset_name: str
    source_dd: str
    cloud_target: str
    age_days: int
    estimated_active_relief_gib: float
    projected_cloud_add_gib: float
    active_pct_before: float
    active_pct_after: float
    cloud_pct_before: float
    cloud_pct_after: float
    decision: str  # MOVE_TO_CLOUD | SKIP_TOO_RECENT | SKIP_CLOUD_CEILING | SKIP_NO_CLOUD_TIER | SKIP_ALREADY_CLOUD | SKIP_GOAL_MET
    reason: str
    executed: bool = False
    execution_ok: bool | None = None
    execution_message: str = ""


@dataclass(slots=True)
class NetWorkerDevice:
    """State of a NetWorker DD Boost device (tracks read-only / service / disabled flags)."""

    name: str
    pool_name: str
    target_dd: str
    access_info: str = ""
    enabled: bool = True
    read_only: bool = False
    service_mode: bool = False
    active_sessions: int = 0
    volume_name: str = ""


@dataclass(slots=True)
class ActiveJob:
    """An active NetWorker job with start timestamp to detect stale/stuck/zombie processes."""

    job_id: str
    policy_name: str
    workflow_name: str
    action_name: str
    client: str
    started_at: datetime
    state: str = "ACTIVE"  # ACTIVE | STALE | ZOMBIE | HUNG
    device_name: str = ""
    target_dd: str = ""
    pid: int | None = None


@dataclass(slots=True)
class IncidentAdvisory:
    """High-level operational incident & remediation recommendation (e.g., restart NetWorker service)."""

    incident_code: str  # READONLY_ZOMBIE_CASCADE | DD_READONLY_STORM | STUCK_ZOMBIE_JOBS | DEVICE_READONLY
    severity: str  # CRITICAL | WARNING
    recommended_action: str  # SUGGEST_RESTART_NETWORKER_SERVICE | SUGGEST_CLEAR_READONLY_AND_FREE_SPACE | SUGGEST_INSPECT_STUCK_JOBS
    suggest_networker_restart: bool
    title: str
    summary: str
    affected_dds: list[str] = field(default_factory=list)
    readonly_devices: list[str] = field(default_factory=list)
    stuck_job_ids: list[str] = field(default_factory=list)
    cascade_failure_count: int = 0
    runbook_steps: list[str] = field(default_factory=list)


@dataclass(slots=True)
class WorkflowSchedule:
    """Represents a NetWorker workflow/action backup schedule and retention policy."""

    policy_name: str
    workflow_name: str
    action_name: str
    clients: list[str]
    saveset_scope: str = "All"  # e.g. All | /data | vm:* | RMAN:/oradata | RMAN:ARCHIVELOG
    workload_type: str = "filesystem"  # filesystem | vmware | database | db_logs
    cadence: str = "daily"  # hourly | daily | weekly | monthly | custom
    start_time: str = "22:00"  # 24-hour HH:MM
    interval_hours: float | None = None  # e.g. 1.0 or 4.0 for hourly/periodic backups
    estimated_duration_min: int = 60
    day_levels: dict[str, str] = field(default_factory=dict)  # sun..sat -> full|synth_full|incr|diff|logs|skip
    monthly_day: int | None = None  # 1..31 when cadence == 'monthly'
    blackout_windows: list[str] = field(default_factory=list)  # e.g. ["22:00-01:30"]
    retention_days: int = 30
    browse_days: int | None = None
    pool_name: str = ""
    target_dd: str = ""
    enabled: bool = True
    schedule_name: str = ""

    @property
    def tree_id(self) -> str:
        return f"{self.policy_name}/{self.workflow_name}/{self.action_name}"


@dataclass(slots=True)
class ScheduleConflict:
    """Detected overlapping backup schedule causing false-positive NetWorker failures or lock contention."""

    conflict_id: str
    conflict_type: str  # DAILY_WEEKLY_COLLISION | HOURLY_WINDOW_COLLISION | WEEKLY_MONTHLY_COLLISION | SAME_CLIENT_OVERLAP
    severity: str  # CRITICAL | WARNING
    client: str
    saveset_scope: str
    workflow_a: str
    workflow_b: str
    overlap_days: list[str] = field(default_factory=list)
    overlap_window: str = ""
    false_positive_job_ids: list[str] = field(default_factory=list)
    summary: str = ""
    impact: str = ""


@dataclass(slots=True)
class ScheduleMergeSuggestion:
    """Actionable consolidated schedule proposal showing how Hourly, Daily, Weekly, and Monthly coexist without conflict."""

    suggestion_id: str
    client: str
    saveset_scope: str
    source_workflows: list[str]
    strategy: str  # MERGE_DAILY_WEEKLY_SINGLE_WORKFLOW | MERGE_WITH_HOURLY_BLACKOUT | MERGE_WEEKLY_MONTHLY_OVERRIDE | STAGGER_WINDOWS
    proposed_workflow_name: str
    proposed_schedule_matrix: dict[str, str] = field(default_factory=dict)
    proposed_retention_days: int = 15
    proposed_browse_days: int = 15
    hourly_cadence: str | None = None
    eliminated_conflicts: int = 0
    rationale: str = ""
    implementation_steps: list[str] = field(default_factory=list)


@dataclass(slots=True)
class ScheduleGap:
    """Detected backup coverage or retention/recovery-chain gap (e.g., 7-day retention unable to retain 2 full backups)."""

    gap_id: str
    gap_type: str  # INSUFFICIENT_FULL_RETENTION | BELOW_MIN_FULL_COPIES | NO_FULL_BACKUP | UNCOVERED_DAYS | LONG_INCREMENTAL_CHAIN | BROWSE_WINDOW_GAP | DISABLED_COVERAGE
    severity: str  # CRITICAL | WARNING
    client: str
    workflow_id: str
    current_retention_days: int | None = None
    recommended_retention_days: int | None = None
    full_interval_days: int | None = None
    guaranteed_full_copies: int | None = None
    required_full_copies: int = 2
    actual_full_copies_on_disk: int | None = None
    uncovered_days: list[str] = field(default_factory=list)
    title: str = ""
    summary: str = ""
    recommendation: str = ""


@dataclass(slots=True)
class ScheduleChangeResult:
    """Audit record for a single-click orchestrated schedule change (merge, gap fix, or onboarding)."""

    change_id: str
    change_type: str  # APPLY_MERGE | FIX_RETENTION_GAP | FIX_COVERAGE_GAP | FIX_NO_FULL_GAP | FIX_BROWSE_GAP | FIX_DISABLED_GAP | TRIGGER_FULL_COPY | ONBOARD_CLIENT
    target_id: str  # suggestion_id, gap_id, or client name
    client: str
    executed: bool
    ok: bool
    summary: str
    actions_taken: list[str] = field(default_factory=list)
    updated_workflows: list[str] = field(default_factory=list)
    disabled_workflows: list[str] = field(default_factory=list)


@dataclass(slots=True)
class OnboardingRequest:
    """User-facing request to onboard a new client by simply specifying recovery retention days."""

    client: str
    desired_recovery_days: int = 7  # User only needs to specify how many days to recover back!
    saveset_scope: str = "All"
    workload_type: str = "filesystem"  # filesystem | vmware | database | db_logs
    include_hourly: bool = False
    hourly_interval_hours: float = 1.0
    estimated_full_gib: float = 500.0
    full_cadence: str = "auto"  # auto | weekly | daily
    preferred_start_time: str | None = None
    preferred_full_day: str | None = None
    policy_name: str | None = None


@dataclass(slots=True)
class OnboardingPlan:
    """Smart, conflict-free, recovery-guaranteed onboarding blueprint computed from an OnboardingRequest."""

    request_client: str
    desired_recovery_days: int
    effective_retention_days: int
    effective_browse_days: int
    full_interval_days: int
    guaranteed_full_copies: int
    recoverability_proof: str
    selected_dd: str
    selected_pool: str
    dd_selection_reason: str
    chosen_start_time: str
    chosen_full_day: str
    hourly_blackout_window: str | None
    proposed_schedules: list[WorkflowSchedule] = field(default_factory=list)
    schedule_matrix: dict[str, str] = field(default_factory=dict)
    conflicts_verified_zero: bool = True
    gaps_verified_zero: bool = True
    notes: list[str] = field(default_factory=list)


@dataclass(slots=True)
class BackupJobOutcome:
    """A recent completed NetWorker backup job (succeeded or failed) for file-level truth verification."""

    job_id: str
    policy_name: str
    workflow_name: str
    action_name: str
    client: str
    saveset_name: str
    nw_status: str  # success | failed
    completed_at: datetime
    ssid: str = ""
    level: str = "incr"
    reported_size_gib: float = 0.0
    error_message: str = ""


@dataclass(slots=True)
class BackupVerificationResult:
    """4-quadrant verification cross-checking NetWorker reported status against actual file size & timestamp.

    Verdicts:
      - CONFIRMED_SUCCESS         (OK)       : NW=success AND non-zero file(s) with timestamp found
      - WARN_SUCCESS_NO_FILE      (WARNING)  : NW=success BUT no file or 0 bytes (warn, may be empty incr or false positive)
      - WARN_FAIL_BUT_FILE_EXISTS (WARNING)  : NW=failed  BUT non-zero file(s) exist (warn, may be partial or post-script fail)
      - CONFIRMED_ISSUE           (CRITICAL) : NW=failed  AND no file / 0 bytes (confirmed real backup failure!)
    """

    job_id: str
    policy_name: str
    workflow_name: str
    client: str
    saveset_name: str
    ssid: str
    nw_reported_status: str  # success | failed
    file_count: int
    nonzero_file_count: int
    total_file_bytes: int
    latest_file_timestamp: datetime | None
    backup_timestamp: datetime
    has_valid_nonzero_file: bool
    verdict: str  # CONFIRMED_SUCCESS | WARN_SUCCESS_NO_FILE | WARN_FAIL_BUT_FILE_EXISTS | CONFIRMED_ISSUE
    severity: str  # OK | WARNING | CRITICAL
    summary: str
    sample_files: list[str] = field(default_factory=list)


@dataclass(slots=True)
class PolicyTrendDayPoint:
    """Single day bucket for 14-day policy backup size trending."""

    date: str  # YYYY-MM-DD
    logical_gib: float
    post_comp_gib: float
    backup_count: int


@dataclass(slots=True)
class PolicyTrendSummary:
    """14-day (2-week) backup size trend summary for one NetWorker Protection Policy."""

    policy_name: str
    workflows: list[str]
    clients_count: int
    schedule_count: int
    days_window: int
    latest_day_logical_gib: float
    avg_daily_logical_gib: float
    peak_daily_logical_gib: float
    total_window_logical_gib: float
    total_window_post_comp_gib: float
    delta_pct_vs_avg: float
    trend_direction: str  # up | down | stable
    daily_points: list[PolicyTrendDayPoint] = field(default_factory=list)


@dataclass(slots=True)
class DataDomainProjection:
    """Before vs. Projected After summary for one Data Domain."""

    name: str
    total_gib: float
    current_used_gib: float
    current_used_pct: float
    cleanable_gib: float
    existing_pending_reclaim_gib: float
    effective_used_gib: float
    effective_used_pct: float
    new_inbound_projected_gib: float
    new_outbound_reclaim_gib: float
    projected_immediate_used_gib: float
    projected_immediate_pct: float
    projected_after_reclaim_used_gib: float
    projected_after_reclaim_pct: float
    cleanup_reclaim_gib: float = 0.0
    cloud_offload_relief_gib: float = 0.0
    cloud_used_pct_before: float | None = None
    cloud_used_pct_after: float | None = None


@dataclass(slots=True)
class CompressionAnomaly:
    """Detected compression/dedup inconsistency (e.g., 1x compression when peers achieve 30x)."""

    anomaly_id: str
    scope: str  # mtree | saveset
    dd_name: str
    mtree_path: str
    client: str = ""
    saveset_name: str = ""
    policy_name: str = ""
    workflow_name: str = ""
    actual_comp_ratio: float = 1.0
    global_comp_factor: float | None = None
    local_comp_factor: float | None = None
    peer_median_comp_ratio: float = 0.0
    peer_count: int = 0
    ratio_vs_peer_pct: float = 0.0
    pre_comp_gib: float = 0.0
    post_comp_gib: float = 0.0
    wasted_post_comp_gib: float = 0.0
    immutability_enabled: bool = False
    retention_lock_mode: str = "disabled"
    issue_code: str = "COMPRESSION_NOT_HAPPENING_1X"  # COMPRESSION_NOT_HAPPENING_1X | PEER_COMPRESSION_INCONSISTENT | IMMUTABLE_UNCOMPRESSED_BLOAT
    severity: str = "WARNING"  # CRITICAL | WARNING
    summary: str = ""
    probable_causes: list[str] = field(default_factory=list)
    recommended_actions: list[str] = field(default_factory=list)


@dataclass(slots=True)
class ImmutabilityFinding:
    """Detected DD MTree Retention Lock (Immutability) policy mismatch or stalled MTree cleanup."""

    finding_id: str
    dd_name: str
    mtree_path: str
    policy_name: str
    workflow_name: str
    pool_name: str
    category: str  # POLICY_MISMATCH | MATCH_CLEANUP_STALLED
    issue_code: str
    severity: str  # CRITICAL | WARNING
    retention_lock_mode: str  # disabled | governance | compliance
    nw_retention_days: int
    mtree_min_days: float | None = None
    mtree_max_days: float | None = None
    dd_default_retention_days: float | None = None
    policies_match: bool = False
    reclaimable_or_blocked_gib: float = 0.0
    earliest_unlock_at: datetime | None = None
    can_auto_resolve: bool = True
    resolution_action: str = ""
    alternative_actions: list[str] = field(default_factory=list)
    summary: str = ""
    root_cause: str = ""
    resolution_steps: list[str] = field(default_factory=list)
    exact_commands: list[str] = field(default_factory=list)


@dataclass(slots=True)
class ImmutabilityResolutionResult:
    """Audit record for resolving an immutability policy mismatch or stalled MTree cleanup."""

    resolution_id: str
    finding_id: str
    action: str
    dd_name: str
    mtree_path: str
    executed: bool
    ok: bool
    summary: str
    actions_taken: list[str] = field(default_factory=list)
    estimated_reclaim_gib: float = 0.0


@dataclass(slots=True)
class RunReport:
    """Complete deterministic output of a SmartWorker run (dry-run or apply)."""

    run_id: str
    started_at: datetime
    completed_at: datetime
    mode: str  # dry_run | apply
    active_jobs_detected: int
    aborted_reason: str | None
    dd_statuses: list[DataDomainStatus]
    drift_events: list[DriftEvent]
    reclaimed_pending_count: int
    retry_decisions: list[RetryDecision]
    growth_anomalies: list[GrowthAnomaly]
    steering_evaluations: list[SteeringCandidateEvaluation]
    dd_projections: list[DataDomainProjection]
    notes: list[str] = field(default_factory=list)
    cleanup_decisions: list[CleanupDecision] = field(default_factory=list)
    maintenance_actions: list[MaintenanceAction] = field(default_factory=list)
    cloud_tier_decisions: list[CloudTierDecision] = field(default_factory=list)
    incidents: list[IncidentAdvisory] = field(default_factory=list)
    readonly_devices: list[NetWorkerDevice] = field(default_factory=list)
    stuck_jobs: list[ActiveJob] = field(default_factory=list)
    schedules_scanned: int = 0
    schedule_conflicts: list[ScheduleConflict] = field(default_factory=list)
    schedule_merge_suggestions: list[ScheduleMergeSuggestion] = field(default_factory=list)
    schedule_gaps: list[ScheduleGap] = field(default_factory=list)
    backup_verifications: list[BackupVerificationResult] = field(default_factory=list)
    policy_trends: list[PolicyTrendSummary] = field(default_factory=list)
    compression_anomalies: list[CompressionAnomaly] = field(default_factory=list)
    immutability_findings: list[ImmutabilityFinding] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize run report to JSON-compatible dictionary."""
        def _convert(obj: Any) -> Any:
            if isinstance(obj, datetime):
                return obj.isoformat()
            if hasattr(obj, "__dataclass_fields__"):
                return {k: _convert(getattr(obj, k)) for k in obj.__dataclass_fields__}
            if isinstance(obj, list):
                return [_convert(x) for x in obj]
            if isinstance(obj, dict):
                return {k: _convert(v) for k, v in obj.items()}
            return obj

        return _convert(self)
