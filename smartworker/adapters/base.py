"""Abstract interfaces and auto-fallback wrappers for NetWorker & Data Domain adapters."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from datetime import datetime

from smartworker.models import (
    DataDomainStatus,
    FailedJob,
    FileIndexEntry,
    SavesetRecord,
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


class DataDomainAdapter(ABC):
    """Interface to query telemetry from a single Data Domain appliance."""

    backend_name: str = "base"

    @abstractmethod
    def get_status(self) -> DataDomainStatus:
        """Return live capacity, cleanable bytes, clean status, and MTree usage."""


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


class FallbackDataDomainAdapter(DataDomainAdapter):
    """Tries DD REST API first, automatically falling back to DD SSH CLI if REST is unavailable."""

    backend_name = "auto"

    def __init__(self, primary: DataDomainAdapter, secondary: DataDomainAdapter) -> None:
        self.primary = primary
        self.secondary = secondary

    def get_status(self) -> DataDomainStatus:
        try:
            return self.primary.get_status()
        except Exception as exc:
            log.warning(
                "Data Domain %s failed (%s); falling back to %s",
                self.primary.backend_name,
                exc,
                self.secondary.backend_name,
            )
            return self.secondary.get_status()
