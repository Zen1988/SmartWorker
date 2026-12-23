"""Abstract interfaces and auto-fallback wrappers for NetWorker & Data Domain adapters."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from datetime import datetime

from smartworker.models import (
    ActiveJob,
    BackupJobOutcome,
    CloudTierCandidate,
    DataDomainStatus,
    FailedJob,
    FileIndexEntry,
    MTreeTelemetry,
    NetWorkerDevice,
    SavesetRecord,
    StaleSaveset,
    WorkflowSchedule,
    WorkflowTree,
)

log = logging.getLogger(__name__)


class AdapterError(RuntimeError):
    """Raised when an adapter call fails (connectivity, auth, parse, command error)."""


class NetWorkerAdapter(ABC):
    """Interface to query and mutate a Dell EMC NetWorker server."""

    backend_name: str = "base"

    @abstractmethod
    def count_active_jobs(self) -> int:
        """Return count of currently active backup/clone jobs."""

    def list_active_jobs(self) -> list[ActiveJob]:
        """Return detailed active jobs (used to distinguish healthy jobs vs. stuck/zombie jobs)."""
        return []

    def list_devices(self) -> list[NetWorkerDevice]:
        """Return NetWorker DD Boost device states (read_only, enabled, service_mode, sessions)."""
        return []

    @abstractmethod
    def list_failed_jobs(self, since: datetime) -> list[FailedJob]:
        """Return failed backup/action jobs since `since` with error/log text."""

    @abstractmethod
    def list_workflow_trees(self) -> list[WorkflowTree]:
        """Return all movable Policy/Workflow/Action trees with current pool/DD/sizing."""

    @abstractmethod
    def list_recent_full_savesets(self, since: datetime) -> list[SavesetRecord]:
        """Return recent full (and synthetic full) savesets for growth analysis."""

    @abstractmethod
    def get_file_index_entries(
        self, client: str, saveset_name: str, ssid: str
    ) -> list[FileIndexEntry]:
        """Return Client File Index entries for a specific browsable saveset."""

    @abstractmethod
    def restart_failed_job(self, job: FailedJob) -> tuple[bool, str]:
        """Restart only the failed action/items for `job`."""

    @abstractmethod
    def steer_workflow(
        self, tree: WorkflowTree, target_pool: str, target_dd: str
    ) -> tuple[bool, str]:
        """Update the workflow backup action's destination pool to point to `target_dd`."""

    def list_stale_savesets(self) -> list[StaleSaveset]:
        """Return expired, recyclable, aborted, incomplete, or suspect savesets."""
        return []

    def purge_saveset(self, saveset: StaleSaveset) -> tuple[bool, str]:
        """Delete a stale/expired/aborted saveset (`nsrmm -y -d -S ssid/cloneid` or REST)."""
        raise AdapterError(f"{self.backend_name} adapter does not implement purge_saveset")

    def run_nsrim_expire(self) -> tuple[bool, str]:
        """Run NetWorker media DB expiration & DD Boost space reconciliation (`nsrim -X`)."""
        raise AdapterError(f"{self.backend_name} adapter does not implement run_nsrim_expire")

    def list_cloud_tier_candidates(self) -> list[CloudTierCandidate]:
        """Return valid Active Tier savesets eligible for oldest-first Cloud Tier offload."""
        return []

    def stage_saveset_to_cloud(
        self, candidate: CloudTierCandidate, target_cloud_pool: str
    ) -> tuple[bool, str]:
        """Move an active-tier saveset to a Cloud Tier pool (`nsrstage -m`)."""
        raise AdapterError(f"{self.backend_name} adapter does not implement stage_saveset_to_cloud")

    def list_workflow_schedules(self) -> list[WorkflowSchedule]:
        """Return workflow/action schedules, cadence, day levels, and retention/browse policies."""
        return []

    def apply_workflow_schedule(self, schedule: WorkflowSchedule) -> tuple[bool, str]:
        """Create or update a NetWorker workflow/action schedule, retention, browse, and blackout settings."""
        raise AdapterError(f"{self.backend_name} adapter does not implement apply_workflow_schedule")

    def disable_workflow_schedule(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        """Disable a redundant/overlapping NetWorker workflow/action schedule."""
        raise AdapterError(f"{self.backend_name} adapter does not implement disable_workflow_schedule")

    def trigger_full_backup(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        """Start an immediate Full backup run for a workflow (e.g. when < 2 full copies exist on disk)."""
        raise AdapterError(f"{self.backend_name} adapter does not implement trigger_full_backup")

    def verify_login(self) -> tuple[bool, str]:
        """Authenticate / verify active connectivity to NetWorker (used by startup/periodic poller)."""
        self.count_active_jobs()
        return True, f"Authenticated & verified NetWorker connectivity ({self.backend_name})"

    def list_recent_backup_outcomes(self, since: datetime) -> list[BackupJobOutcome]:
        """Return recent succeeded & failed backup jobs for actual file-size/timestamp verification."""
        return []

    def list_recent_savesets_all_levels(self, since: datetime) -> list[SavesetRecord]:
        """Return all saveset levels (full + incr + logs) since `since` for 14-day policy trending."""
        return self.list_recent_full_savesets(since)


class DataDomainAdapter(ABC):
    """Interface to query telemetry and trigger maintenance on a single Data Domain appliance."""

    backend_name: str = "base"

    @abstractmethod
    def get_status(self) -> DataDomainStatus:
        """Return live Active + Cloud Tier capacity, cleanable bytes, clean status, and MTree usage."""

    def start_filesys_clean(self) -> tuple[bool, str]:
        """Trigger Data Domain Active Tier garbage collection (`filesys clean start`)."""
        raise AdapterError(f"{self.backend_name} adapter does not implement start_filesys_clean")

    def start_data_movement(self, mtrees: list[str] | None = None) -> tuple[bool, str]:
        """Trigger Data Domain Cloud Tier movement (`data-movement start`)."""
        raise AdapterError(f"{self.backend_name} adapter does not implement start_data_movement")

    def list_mtree_telemetry(self) -> list[MTreeTelemetry]:
        """Return per-MTree compression, Retention Lock (immutability), and snapshot telemetry."""
        return []

    def set_mtree_retention_lock_bounds(
        self,
        mtree_path: str,
        min_days: int | None = None,
        max_days: int | None = None,
    ) -> tuple[bool, str]:
        """Update MTree Retention Lock min/max retention period on Data Domain."""
        raise AdapterError(f"{self.backend_name} adapter does not implement set_mtree_retention_lock_bounds")

    def revert_governance_retention_lock(
        self,
        mtree_path: str,
        paths: list[str] | None = None,
    ) -> tuple[bool, str]:
        """Revert Governance-mode Retention Lock on expired files (Compliance mode is never reverted)."""
        raise AdapterError(f"{self.backend_name} adapter does not implement revert_governance_retention_lock")

    def expire_mtree_snapshots(
        self,
        mtree_path: str,
        snapshot_names: list[str],
    ) -> tuple[bool, str]:
        """Expire stale/unneeded Data Domain snapshots pinning expired blocks on an MTree."""
        raise AdapterError(f"{self.backend_name} adapter does not implement expire_mtree_snapshots")


class FallbackNetWorkerAdapter(NetWorkerAdapter):
    """Tries primary (REST) adapter first and falls back to secondary (CLI) on error."""

    backend_name = "auto"

    def __init__(self, primary: NetWorkerAdapter, secondary: NetWorkerAdapter) -> None:
        self.primary = primary
        self.secondary = secondary

    def _call(self, method: str, *args, **kwargs):
        try:
            return getattr(self.primary, method)(*args, **kwargs)
        except Exception as exc:
            log.warning(
                "NetWorker %s.%s failed (%s); falling back to %s",
                self.primary.backend_name,
                method,
                exc,
                self.secondary.backend_name,
            )
            return getattr(self.secondary, method)(*args, **kwargs)

    def count_active_jobs(self) -> int:
        return self._call("count_active_jobs")

    def list_active_jobs(self) -> list[ActiveJob]:
        return self._call("list_active_jobs")

    def list_devices(self) -> list[NetWorkerDevice]:
        return self._call("list_devices")

    def list_failed_jobs(self, since: datetime) -> list[FailedJob]:
        return self._call("list_failed_jobs", since)

    def list_workflow_trees(self) -> list[WorkflowTree]:
        return self._call("list_workflow_trees")

    def list_recent_full_savesets(self, since: datetime) -> list[SavesetRecord]:
        return self._call("list_recent_full_savesets", since)

    def get_file_index_entries(
        self, client: str, saveset_name: str, ssid: str
    ) -> list[FileIndexEntry]:
        return self._call("get_file_index_entries", client, saveset_name, ssid)

    def restart_failed_job(self, job: FailedJob) -> tuple[bool, str]:
        return self._call("restart_failed_job", job)

    def steer_workflow(
        self, tree: WorkflowTree, target_pool: str, target_dd: str
    ) -> tuple[bool, str]:
        return self._call("steer_workflow", tree, target_pool, target_dd)

    def list_stale_savesets(self) -> list[StaleSaveset]:
        return self._call("list_stale_savesets")

    def purge_saveset(self, saveset: StaleSaveset) -> tuple[bool, str]:
        return self._call("purge_saveset", saveset)

    def run_nsrim_expire(self) -> tuple[bool, str]:
        return self._call("run_nsrim_expire")

    def list_cloud_tier_candidates(self) -> list[CloudTierCandidate]:
        return self._call("list_cloud_tier_candidates")

    def stage_saveset_to_cloud(
        self, candidate: CloudTierCandidate, target_cloud_pool: str
    ) -> tuple[bool, str]:
        return self._call("stage_saveset_to_cloud", candidate, target_cloud_pool)

    def list_workflow_schedules(self) -> list[WorkflowSchedule]:
        return self._call("list_workflow_schedules")

    def apply_workflow_schedule(self, schedule: WorkflowSchedule) -> tuple[bool, str]:
        return self._call("apply_workflow_schedule", schedule)

    def disable_workflow_schedule(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        return self._call("disable_workflow_schedule", policy_name, workflow_name, action_name)

    def trigger_full_backup(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        return self._call("trigger_full_backup", policy_name, workflow_name, action_name)

    def verify_login(self) -> tuple[bool, str]:
        return self._call("verify_login")

    def list_recent_backup_outcomes(self, since: datetime) -> list[BackupJobOutcome]:
        return self._call("list_recent_backup_outcomes", since)

    def list_recent_savesets_all_levels(self, since: datetime) -> list[SavesetRecord]:
        return self._call("list_recent_savesets_all_levels", since)


class FallbackDataDomainAdapter(DataDomainAdapter):
    """Tries DD REST API first, automatically falling back to DD SSH CLI if REST is unavailable."""

    backend_name = "auto"

    def __init__(self, primary: DataDomainAdapter, secondary: DataDomainAdapter) -> None:
        self.primary = primary
        self.secondary = secondary

    def _call(self, method: str, *args, **kwargs):
        try:
            return getattr(self.primary, method)(*args, **kwargs)
        except Exception as exc:
            log.warning(
                "Data Domain %s.%s failed (%s); falling back to %s",
                self.primary.backend_name,
                method,
                exc,
                self.secondary.backend_name,
            )
            return getattr(self.secondary, method)(*args, **kwargs)

    def get_status(self) -> DataDomainStatus:
        return self._call("get_status")

    def start_filesys_clean(self) -> tuple[bool, str]:
        return self._call("start_filesys_clean")

    def start_data_movement(self, mtrees: list[str] | None = None) -> tuple[bool, str]:
        return self._call("start_data_movement", mtrees)

    def list_mtree_telemetry(self) -> list[MTreeTelemetry]:
        return self._call("list_mtree_telemetry")

    def set_mtree_retention_lock_bounds(
        self,
        mtree_path: str,
        min_days: int | None = None,
        max_days: int | None = None,
    ) -> tuple[bool, str]:
        return self._call("set_mtree_retention_lock_bounds", mtree_path, min_days, max_days)

    def revert_governance_retention_lock(
        self,
        mtree_path: str,
        paths: list[str] | None = None,
    ) -> tuple[bool, str]:
        return self._call("revert_governance_retention_lock", mtree_path, paths)

    def expire_mtree_snapshots(
        self,
        mtree_path: str,
        snapshot_names: list[str],
    ) -> tuple[bool, str]:
        return self._call("expire_mtree_snapshots", mtree_path, snapshot_names)
