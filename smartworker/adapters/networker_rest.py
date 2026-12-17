"""Dell EMC NetWorker REST API v3 adapter (nwrestapi)."""

from __future__ import annotations

import base64
import json
import ssl
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any

from smartworker.adapters.base import AdapterError, NetWorkerAdapter
from smartworker.config import NetWorkerConfig
from smartworker.models import (
    ActiveJob,
    BackupJobOutcome,
    CloudTierCandidate,
    FailedJob,
    FileIndexEntry,
    NetWorkerDevice,
    SavesetRecord,
    StaleSaveset,
    WorkflowSchedule,
    WorkflowTree,
)

BYTES_PER_GIB = 1024.0 ** 3


def _parse_nw_time(val: str | None) -> datetime:
    if not val:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def _extract_dd_host_from_device_path(access_info: str) -> str:
    """Extract DD short hostname from DD Boost path like 'dd01.corp.local:/nw/pool1'."""
    if not access_info:
        return ""
    host = access_info.split(":", 1)[0].strip()
    return host.split(".", 1)[0]


def _parse_retention_days(val: str | int | None) -> int:
    if isinstance(val, int):
        return val
    if not val:
        return 30
    text = str(val).strip().lower()
    parts = text.split()
    try:
        num = int(parts[0])
    except (ValueError, IndexError):
        return 30
    unit = parts[1] if len(parts) > 1 else "days"
    if unit.startswith("week"):
        return num * 7
    if unit.startswith("month"):
        return num * 30
    if unit.startswith("year"):
        return num * 365
    return num


class NetWorkerRestAdapter(NetWorkerAdapter):
    """Adapter communicating with NetWorker REST API v3 on port 9090."""

    backend_name = "rest"

    def __init__(self, cfg: NetWorkerConfig, password: str) -> None:
        self.cfg = cfg
        self.password = password
        self.base_url = f"https://{cfg.host}:{cfg.rest_port}/nwrestapi/v3/global"
        self._ssl_ctx = ssl.create_default_context()
        if not cfg.verify_ssl:
            self._ssl_ctx.check_hostname = False
            self._ssl_ctx.verify_mode = ssl.CERT_NONE

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        expect_json: bool = True,
    ) -> Any:
        url = f"{self.base_url}{path}"
        token = base64.b64encode(f"{self.cfg.username}:{self.password}".encode("utf-8")).decode("ascii")
        headers = {
            "Authorization": f"Basic {token}",
            "Accept": "application/json" if expect_json else "text/plain",
        }
        data: bytes | None = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.timeout_sec, context=self._ssl_ctx) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                if not expect_json:
                    return raw
                return json.loads(raw) if raw.strip() else {}
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            raise AdapterError(f"NetWorker REST {method} {path} failed: {exc}") from exc

    def count_active_jobs(self) -> int:
        payload = self._request("GET", "/jobs?q=jobState:ACTIVE")
        jobs = payload.get("jobs", [])
        return len(jobs)

    def list_active_jobs(self) -> list[ActiveJob]:
        payload = self._request("GET", "/jobs?q=jobState:ACTIVE")
        results: list[ActiveJob] = []
        for item in payload.get("jobs", []):
            results.append(
                ActiveJob(
                    job_id=str(item.get("id", "")),
                    policy_name=str(item.get("policyName", "")),
                    workflow_name=str(item.get("workflowName", "")),
                    action_name=str(item.get("actionName", "")),
                    client=str(item.get("clientHostname", item.get("name", ""))),
                    started_at=_parse_nw_time(item.get("startTime")),
                    state=str(item.get("jobState", "ACTIVE")).upper(),
                    device_name=str(item.get("deviceName", "")),
                    target_dd="",
                    pid=int(item["processId"]) if item.get("processId") else None,
                )
            )
        return results

    def list_devices(self) -> list[NetWorkerDevice]:
        payload = self._request("GET", "/devices")
        devices: list[NetWorkerDevice] = []
        for dev in payload.get("devices", []):
            access = str(dev.get("deviceAccessInformation", ""))
            dd_name = _extract_dd_host_from_device_path(access)
            pools = dev.get("pools") or ([dev["pool"]] if dev.get("pool") else [])
            pool_name = str(pools[0]) if pools else ""
            enabled_val = str(dev.get("enabled", "Yes")).lower()
            ro_val = str(dev.get("readOnly", "No")).lower()
            devices.append(
                NetWorkerDevice(
                    name=str(dev.get("name", "")),
                    pool_name=pool_name,
                    target_dd=dd_name,
                    access_info=access,
                    enabled=enabled_val in ("yes", "true", "enabled"),
                    read_only=ro_val in ("yes", "true") or enabled_val == "read-only",
                    service_mode=enabled_val == "service",
                    active_sessions=int(dev.get("activeSessions", 0) or 0),
                    volume_name=str(dev.get("volumeName", "")),
                )
            )
        return devices

    def list_failed_jobs(self, since: datetime) -> list[FailedJob]:
        payload = self._request("GET", "/jobs?q=completionStatus:Failed")
        results: list[FailedJob] = []
        for item in payload.get("jobs", []):
            failed_at = _parse_nw_time(item.get("endTime") or item.get("startTime"))
            if failed_at < since:
                continue
            job_id = str(item.get("id", ""))
            log_text = ""
            if job_id:
                try:
                    log_text = str(self._request("GET", f"/jobs/{job_id}/log", expect_json=False))
                except AdapterError:
                    log_text = ""
            results.append(
                FailedJob(
                    job_id=job_id,
                    policy_name=str(item.get("policyName", "")),
                    workflow_name=str(item.get("workflowName", "")),
                    action_name=str(item.get("actionName", "")),
                    client=str(item.get("clientHostname", item.get("name", ""))),
                    failed_at=failed_at,
                    exit_code=int(item.get("exitCode", 1) or 1),
                    error_message=str(item.get("message", "")),
                    log_excerpt=log_text[-4000:],
                    target_dd="",
                )
            )
        return results

    def _build_pool_to_dd_map(self) -> dict[str, str]:
        """Map NetWorker media pool name -> Data Domain short hostname via /devices."""
        payload = self._request("GET", "/devices")
        pool_map: dict[str, str] = {}
        for dev in payload.get("devices", []):
            access = str(dev.get("deviceAccessInformation", ""))
            dd_name = _extract_dd_host_from_device_path(access)
            if not dd_name:
                continue
            for pool in dev.get("pools", []) or []:
                pool_map[str(pool)] = dd_name
            if dev.get("pool"):
                pool_map[str(dev["pool"])] = dd_name
        return pool_map

    def list_workflow_trees(self) -> list[WorkflowTree]:
        pool_to_dd = self._build_pool_to_dd_map()
        policies_resp = self._request("GET", "/protectionpolicies")
        trees: list[WorkflowTree] = []

        for pol in policies_resp.get("protectionPolicies", []):
            pol_name = str(pol.get("name", ""))
            wf_resp = self._request(
                "GET", f"/protectionpolicies/{urllib.parse.quote(pol_name)}/workflows"
            )
            for wf in wf_resp.get("workflows", []):
                wf_name = str(wf.get("name", ""))
                actions = wf.get("actions", []) or []
                clone_dd: str | None = None
                for act in actions:
                    act_data = act.get("actionSpecificData", {}) or {}
                    if "clone" in act_data:
                        clone_pool = act_data["clone"].get("destinationPool", "")
                        if clone_pool in pool_to_dd:
                            clone_dd = pool_to_dd[clone_pool]

                for act in actions:
                    act_data = act.get("actionSpecificData", {}) or {}
                    backup = act_data.get("backup")
                    if not backup:
                        continue
                    act_name = str(act.get("name", "backup"))
                    traditional = backup.get("backupSpecificData", {}).get("traditional", {})
                    pool_name = str(
                        backup.get("destinationPool")
                        or traditional.get("destinationPool")
                        or ""
                    )
                    target_dd = pool_to_dd.get(pool_name, "")
                    retention = _parse_retention_days(backup.get("retentionPeriod"))
                    trees.append(
                        WorkflowTree(
                            policy_name=pol_name,
                            workflow_name=wf_name,
                            action_name=act_name,
                            pool_name=pool_name,
                            target_dd=target_dd,
                            clients=list(wf.get("protectionGroups", []) or []),
                            retention_days=retention,
                            latest_full_logical_gib=0.0,
                            daily_incr_logical_gib=0.0,
                            current_post_comp_gib=0.0,
                            clone_dd=clone_dd,
                            is_running=str(wf.get("state", "")).lower() == "running",
                        )
                    )
        return trees

    def list_recent_full_savesets(self, since: datetime) -> list[SavesetRecord]:
        payload = self._request("GET", "/backups?q=level:full")
        records: list[SavesetRecord] = []
        for item in payload.get("backups", []):
            completed = _parse_nw_time(item.get("completionTime") or item.get("creationTime"))
            if completed < since:
                continue
            size_obj = item.get("size", {})
            size_bytes = float(size_obj.get("value", 0.0) if isinstance(size_obj, dict) else (size_obj or 0.0))
            ss_name = str(item.get("name", ""))
            is_vm = ss_name.startswith("vm:") or bool(item.get("vmInformation"))
            vm_info = item.get("vmInformation", {}) or {}
            records.append(
                SavesetRecord(
                    ssid=str(item.get("id", item.get("shortId", ""))),
                    client=str(item.get("clientHostname", "")),
                    saveset_name=ss_name,
                    level=str(item.get("level", "full")).lower(),
                    completed_at=completed,
                    logical_gib=size_bytes / BYTES_PER_GIB,
                    post_comp_gib=None,
                    policy_name=str(item.get("policyName", "")),
                    workflow_name=str(item.get("workflowName", "")),
                    target_dd="",
                    saveset_type="vmware" if is_vm else "filesystem",
                    vm_name=vm_info.get("vmName") if is_vm else None,
                    vcenter=vm_info.get("vCenterHostname") if is_vm else None,
                )
            )
        return records

    def get_file_index_entries(
        self, client: str, saveset_name: str, ssid: str
    ) -> list[FileIndexEntry]:
        payload = self._request("GET", f"/backups/{urllib.parse.quote(ssid)}/files")
        entries: list[FileIndexEntry] = []
        for item in payload.get("files", []):
            entries.append(
                FileIndexEntry(
                    path=str(item.get("path", item.get("name", ""))),
                    size_bytes=int(item.get("size", 0) or 0),
                    mtime=_parse_nw_time(item.get("modifiedTime")) if item.get("modifiedTime") else None,
                )
            )
        return entries

    def restart_failed_job(self, job: FailedJob) -> tuple[bool, str]:
        p = urllib.parse.quote(job.policy_name)
        w = urllib.parse.quote(job.workflow_name)
        self._request("POST", f"/protectionpolicies/{p}/workflows/{w}/op/restart", body={})
        return True, f"REST restart issued for {job.policy_name}/{job.workflow_name}"

    def steer_workflow(
        self, tree: WorkflowTree, target_pool: str, target_dd: str
    ) -> tuple[bool, str]:
        p = urllib.parse.quote(tree.policy_name)
        w = urllib.parse.quote(tree.workflow_name)
        wf = self._request("GET", f"/protectionpolicies/{p}/workflows/{w}")
        updated = False
        for act in wf.get("actions", []) or []:
            if act.get("name") == tree.action_name:
                backup = (act.get("actionSpecificData") or {}).get("backup")
                if backup is not None:
                    backup["destinationPool"] = target_pool
                    updated = True
        if not updated:
            return False, f"Action '{tree.action_name}' not found in workflow '{tree.workflow_name}'"
        self._request("PUT", f"/protectionpolicies/{p}/workflows/{w}", body=wf)
        return True, f"Updated {tree.tree_id} destinationPool -> {target_pool} ({target_dd})"

    def list_stale_savesets(self) -> list[StaleSaveset]:
        pool_to_dd = self._build_pool_to_dd_map()
        payload = self._request("GET", "/backups")
        stale: list[StaleSaveset] = []
        for item in payload.get("backups", []):
            flags = str(item.get("saveSetFlags", "")).lower()
            status_str = str(item.get("status", "")).lower()
            state: str | None = None
            if "aborted" in status_str or "a" in flags:
                state = "aborted"
            elif "incomplete" in status_str or "i" in flags:
                state = "incomplete"
            elif "suspect" in status_str:
                state = "suspect"
            elif "recyclable" in status_str or "e" in flags:
                state = "recyclable"
            elif "expired" in status_str:
                state = "expired"
            if state is None:
                continue
            size_obj = item.get("size", {})
            size_bytes = float(size_obj.get("value", 0.0) if isinstance(size_obj, dict) else (size_obj or 0.0))
            logical_gib = size_bytes / BYTES_PER_GIB
            pool_name = str(item.get("poolName", ""))
            stale.append(
                StaleSaveset(
                    ssid=str(item.get("id", item.get("shortId", ""))),
                    cloneid=str(item.get("cloneId", "")),
                    client=str(item.get("clientHostname", "")),
                    saveset_name=str(item.get("name", "")),
                    target_dd=pool_to_dd.get(pool_name, ""),
                    volume=str(item.get("volumeName", "")),
                    pool_name=pool_name,
                    created_at=_parse_nw_time(item.get("creationTime")),
                    retention_expires_at=_parse_nw_time(item.get("retentionTime")) if item.get("retentionTime") else None,
                    state=state,
                    logical_gib=logical_gib,
                    estimated_post_comp_gib=logical_gib / 3.0,
                )
            )
        return stale

    def purge_saveset(self, saveset: StaleSaveset) -> tuple[bool, str]:
        self._request("DELETE", f"/backups/{urllib.parse.quote(saveset.ssid)}")
        return True, f"REST DELETE /backups/{saveset.ssid} purged ({saveset.state})"

    def list_cloud_tier_candidates(self) -> list[CloudTierCandidate]:
        pool_to_dd = self._build_pool_to_dd_map()
        payload = self._request("GET", "/backups")
        candidates: list[CloudTierCandidate] = []
        for item in payload.get("backups", []):
            status_str = str(item.get("status", "")).lower()
            if any(bad in status_str for bad in ("aborted", "incomplete", "suspect", "recyclable", "expired")):
                continue
            size_obj = item.get("size", {})
            size_bytes = float(size_obj.get("value", 0.0) if isinstance(size_obj, dict) else (size_obj or 0.0))
            logical_gib = size_bytes / BYTES_PER_GIB
            pool_name = str(item.get("poolName", ""))
            candidates.append(
                CloudTierCandidate(
                    ssid=str(item.get("id", item.get("shortId", ""))),
                    cloneid=str(item.get("cloneId", "")),
                    client=str(item.get("clientHostname", "")),
                    saveset_name=str(item.get("name", "")),
                    target_dd=pool_to_dd.get(pool_name, ""),
                    pool_name=pool_name,
                    mtree_name="",
                    created_at=_parse_nw_time(item.get("creationTime")),
                    retention_expires_at=_parse_nw_time(item.get("retentionTime")) if item.get("retentionTime") else None,
                    logical_gib=logical_gib,
                    estimated_post_comp_gib=logical_gib / 3.0,
                )
            )
        candidates.sort(key=lambda c: c.created_at)
        return candidates

    def list_workflow_schedules(self) -> list[WorkflowSchedule]:
        """Query NetWorker Protection Policies, Workflows, Actions, and Protection Groups for schedule audit."""
        pool_to_dd = self._build_pool_to_dd_map()
        group_to_clients: dict[str, list[str]] = {}
        try:
            groups_resp = self._request("GET", "/protectiongroups")
            for grp in groups_resp.get("protectionGroups", []) or []:
                gname = str(grp.get("name", ""))
                work_items = grp.get("workItemQueries") or grp.get("clients") or []
                if isinstance(work_items, list) and work_items:
                    group_to_clients[gname] = [str(x) for x in work_items]
        except AdapterError:
            group_to_clients = {}

        policies_resp = self._request("GET", "/protectionpolicies")
        schedules: list[WorkflowSchedule] = []
        day_keys = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")

        for pol in policies_resp.get("protectionPolicies", []):
            pol_name = str(pol.get("name", ""))
            wf_resp = self._request(
                "GET", f"/protectionpolicies/{urllib.parse.quote(pol_name)}/workflows"
            )
            for wf in wf_resp.get("workflows", []):
                wf_name = str(wf.get("name", ""))
                wf_enabled = bool(wf.get("enabled", True))
                start_time = str(wf.get("startTime", "22:00") or "22:00")[:5]
                raw_interval = str(wf.get("startInterval", wf.get("interval", "")) or "").strip()
                interval_hours: float | None = None
                if ":" in raw_interval:
                    try:
                        hh, mm = raw_interval.split(":", 1)
                        total_h = int(hh) + int(mm) / 60.0
                        if 0 < total_h < 24.0:
                            interval_hours = total_h
                    except ValueError:
                        interval_hours = None

                groups = list(wf.get("protectionGroups", []) or [])
                clients: list[str] = []
                for g in groups:
                    clients.extend(group_to_clients.get(str(g), [str(g)]))
                if not clients:
                    clients = [wf_name]

                for act in wf.get("actions", []) or []:
                    act_data = act.get("actionSpecificData", {}) or {}
                    backup = act_data.get("backup")
                    if not backup:
                        continue
                    act_name = str(act.get("name", "backup"))
                    traditional = backup.get("backupSpecificData", {}).get("traditional", {})
                    pool_name = str(
                        backup.get("destinationPool")
                        or traditional.get("destinationPool")
                        or ""
                    )
                    retention = _parse_retention_days(backup.get("retentionPeriod"))
                    browse_raw = backup.get("browsePeriod") or traditional.get("browsePeriod")
                    browse_days = _parse_retention_days(browse_raw) if browse_raw else None

                    activities = act.get("scheduleActivities") or []
                    period = str(act.get("schedulePeriod", "Week") or "Week").lower()
                    day_levels: dict[str, str] = {}
                    if isinstance(activities, list) and len(activities) >= 7:
                        for d_key, act_lvl in zip(day_keys, activities[:7]):
                            lvl = str(act_lvl).strip().lower()
                            day_levels[d_key] = "incr" if lvl in ("incremental", "incr", "1", "2", "3", "4", "5", "6", "7", "8", "9") else lvl

                    if interval_hours is not None:
                        cadence = "hourly"
                    elif "month" in period:
                        cadence = "monthly"
                    elif day_levels and sum(1 for v in day_levels.values() if v != "skip") <= 1:
                        cadence = "weekly"
                    else:
                        cadence = "daily"

                    schedules.append(
                        WorkflowSchedule(
                            policy_name=pol_name,
                            workflow_name=wf_name,
                            action_name=act_name,
                            clients=clients,
                            saveset_scope=str(traditional.get("saveSet", "All") or "All"),
                            workload_type="vmware" if "vproxy" in str(backup.get("backupType", "")).lower() else "filesystem",
                            cadence=cadence,
                            start_time=start_time,
                            interval_hours=interval_hours,
                            estimated_duration_min=180 if cadence in ("weekly", "monthly") else (15 if cadence == "hourly" else 45),
                            day_levels=day_levels,
                            retention_days=retention,
                            browse_days=browse_days,
                            pool_name=pool_name,
                            target_dd=pool_to_dd.get(pool_name, ""),
                            enabled=wf_enabled and bool(act.get("enabled", True)),
                            schedule_name=str(act.get("scheduleName", "")),
                        )
                    )
        return schedules

    def apply_workflow_schedule(self, schedule: WorkflowSchedule) -> tuple[bool, str]:
        """Create or update a NetWorker Protection Policy Workflow & Backup Action via REST API v3."""
        day_keys = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
        activities = [schedule.day_levels.get(d, "incr") for d in day_keys]
        p = urllib.parse.quote(schedule.policy_name)
        w = urllib.parse.quote(schedule.workflow_name)

        interval_str = ""
        if schedule.cadence == "hourly" and schedule.interval_hours:
            hrs = int(schedule.interval_hours)
            mins = int(round((schedule.interval_hours - hrs) * 60))
            interval_str = f"{hrs:02d}:{mins:02d}"

        try:
            wf = self._request("GET", f"/protectionpolicies/{p}/workflows/{w}")
            exists = True
        except AdapterError:
            exists = False
            wf = {
                "name": schedule.workflow_name,
                "enabled": schedule.enabled,
                "startTime": schedule.start_time,
                "protectionGroups": list(schedule.clients),
                "actions": [
                    {
                        "name": schedule.action_name,
                        "enabled": schedule.enabled,
                        "schedulePeriod": "Week",
                        "scheduleActivities": activities,
                        "actionSpecificData": {
                            "backup": {
                                "destinationPool": schedule.pool_name,
                                "retentionPeriod": f"{schedule.retention_days} Days",
                                "browsePeriod": f"{schedule.browse_days or schedule.retention_days} Days",
                            }
                        },
                    }
                ],
            }

        wf["enabled"] = schedule.enabled
        wf["startTime"] = schedule.start_time
        if interval_str:
            wf["startInterval"] = interval_str
        if schedule.blackout_windows:
            wf["comment"] = f"SmartWorker blackout: {','.join(schedule.blackout_windows)}"

        for act in wf.get("actions", []) or []:
            if act.get("name") == schedule.action_name:
                act["enabled"] = schedule.enabled
                act["schedulePeriod"] = "Week"
                act["scheduleActivities"] = activities
                backup = (act.get("actionSpecificData") or {}).get("backup")
                if backup is not None:
                    if schedule.pool_name:
                        backup["destinationPool"] = schedule.pool_name
                    backup["retentionPeriod"] = f"{schedule.retention_days} Days"
                    backup["browsePeriod"] = f"{schedule.browse_days or schedule.retention_days} Days"

        if exists:
            self._request("PUT", f"/protectionpolicies/{p}/workflows/{w}", body=wf)
            return True, f"REST PUT updated workflow schedule '{schedule.tree_id}' (ret={schedule.retention_days}d)"
        self._request("POST", f"/protectionpolicies/{p}/workflows", body=wf)
        return True, f"REST POST created workflow schedule '{schedule.tree_id}' (ret={schedule.retention_days}d)"

    def disable_workflow_schedule(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        p = urllib.parse.quote(policy_name)
        w = urllib.parse.quote(workflow_name)
        wf = self._request("GET", f"/protectionpolicies/{p}/workflows/{w}")
        wf["enabled"] = False
        for act in wf.get("actions", []) or []:
            if act.get("name") == action_name:
                act["enabled"] = False
        self._request("PUT", f"/protectionpolicies/{p}/workflows/{w}", body=wf)
        return True, f"REST PUT disabled redundant workflow '{policy_name}/{workflow_name}/{action_name}'"

    def trigger_full_backup(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        p = urllib.parse.quote(policy_name)
        w = urllib.parse.quote(workflow_name)
        self._request(
            "POST",
            f"/protectionpolicies/{p}/workflows/{w}/op/backup",
            body={"actions": [{"name": action_name, "level": "full"}]},
        )
        return True, f"REST POST started immediate Full backup for '{policy_name}/{workflow_name}/{action_name}'"

    def list_recent_backup_outcomes(self, since: datetime) -> list[BackupJobOutcome]:
        payload = self._request("GET", "/jobs?q=type:save job")
        outcomes: list[BackupJobOutcome] = []
        for item in payload.get("jobs", []):
            comp_at = _parse_nw_time(item.get("endTime") or item.get("startTime"))
            if comp_at < since:
                continue
            status_raw = str(item.get("completionStatus", "")).lower()
            if status_raw not in ("succeeded", "failed", "succeeded with warning"):
                continue
            nw_status = "success" if status_raw.startswith("succeeded") else "failed"
            size_obj = item.get("dataSize", item.get("size", 0))
            size_b = float(size_obj.get("value", 0.0) if isinstance(size_obj, dict) else (size_obj or 0.0))
            outcomes.append(
                BackupJobOutcome(
                    job_id=str(item.get("id", "")),
                    policy_name=str(item.get("policyName", "")),
                    workflow_name=str(item.get("workflowName", "")),
                    action_name=str(item.get("actionName", "backup")),
                    client=str(item.get("clientHostname", item.get("name", ""))),
                    saveset_name=str(item.get("saveSetName", item.get("name", "All"))),
                    nw_status=nw_status,
                    completed_at=comp_at,
                    ssid=str(item.get("saveSetId", item.get("shortId", ""))),
                    level=str(item.get("level", "incr")).lower(),
                    reported_size_gib=size_b / BYTES_PER_GIB,
                    error_message=str(item.get("message", "")),
                )
            )
        return outcomes

    def list_recent_savesets_all_levels(self, since: datetime) -> list[SavesetRecord]:
        payload = self._request("GET", "/backups")
        records: list[SavesetRecord] = []
        for item in payload.get("backups", []):
            completed = _parse_nw_time(item.get("completionTime") or item.get("creationTime"))
            if completed < since:
                continue
            size_obj = item.get("size", {})
            size_bytes = float(size_obj.get("value", 0.0) if isinstance(size_obj, dict) else (size_obj or 0.0))
            records.append(
                SavesetRecord(
                    ssid=str(item.get("id", item.get("shortId", ""))),
                    client=str(item.get("clientHostname", "")),
                    saveset_name=str(item.get("name", "")),
                    level=str(item.get("level", "incr")).lower(),
                    completed_at=completed,
                    logical_gib=size_bytes / BYTES_PER_GIB,
                    policy_name=str(item.get("policyName", "")),
                    workflow_name=str(item.get("workflowName", "")),
                )
            )
        return records
