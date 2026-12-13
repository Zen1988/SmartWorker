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
