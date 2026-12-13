"""Dell EMC NetWorker CLI adapter (mminfo, nsradmin, nsrinfo, nsrworkflow, jobquery).

Supports both local execution (on the NetWorker server) and remote SSH execution.
Standalone parser functions are exposed for clean unit testing.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
from datetime import datetime, timezone
from typing import Any

from smartworker.adapters.base import AdapterError, NetWorkerAdapter
from smartworker.config import NetWorkerConfig
from smartworker.models import (
    ActiveJob,
    CloudTierCandidate,
    FailedJob,
    FileIndexEntry,
    NetWorkerDevice,
    SavesetRecord,
    StaleSaveset,
    WorkflowTree,
)

BYTES_PER_GIB = 1024.0 ** 3


def _parse_nw_datetime(ts_str: str, epoch_str: str = "") -> datetime:
    if epoch_str.isdigit():
        return datetime.fromtimestamp(int(epoch_str), tz=timezone.utc)
    for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y %I:%M:%S %p", "%m/%d/%y %H:%M:%S", "%m/%d/%Y"):
        try:
            return datetime.strptime(ts_str.strip(), fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return datetime.now(timezone.utc)


def parse_mminfo_stale_csv(
    text: str,
    pool_to_dd: dict[str, str] | None = None,
    default_comp_ratio: float = 3.0,
) -> list[StaleSaveset]:
    """Parse pipe-delimited stale savesets from:
    `mminfo -xc| -q 'ssrecycle;incomplete;suspect' -r 'ssid,cloneid,client,name,ssflags,clflags,savetime(22),ssretent(22),totalsize,volume,pool,nsavetime'`
    """
    pool_map = pool_to_dd or {}
    results: list[StaleSaveset] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.lower().startswith("ssid|"):
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 11:
            continue
        ssid, cloneid, client, name, ssflags, clflags, savetime_str, retent_str, size_str, volume, pool = parts[:11]
        nsavetime = parts[11] if len(parts) > 11 else ""
        try:
            size_bytes = float(size_str)
        except ValueError:
            continue

        flags = f"{ssflags}{clflags}".lower()
        if "a" in ssflags.lower():
            state = "aborted"
        elif "i" in ssflags.lower():
            state = "incomplete"
        elif "s" in clflags.lower():
            state = "suspect"
        elif "e" in flags:
            state = "recyclable"
        else:
            state = "expired"

        logical_gib = size_bytes / BYTES_PER_GIB
        results.append(
            StaleSaveset(
                ssid=ssid,
                cloneid=cloneid,
                client=client,
                saveset_name=name,
                target_dd=pool_map.get(pool, ""),
                volume=volume,
                pool_name=pool,
                created_at=_parse_nw_datetime(savetime_str, nsavetime),
                retention_expires_at=_parse_nw_datetime(retent_str) if retent_str and retent_str.lower() != "forever" else None,
                state=state,
                logical_gib=logical_gib,
                estimated_post_comp_gib=logical_gib / max(default_comp_ratio, 1.0),
            )
        )
    return results


def parse_nsradmin_blocks(text: str) -> list[dict[str, str]]:
    """Parse key: value; blocks emitted by `nsradmin` or `jobquery`."""
    blocks: list[dict[str, str]] = []
    current: dict[str, str] = {}
    last_key: str | None = None

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            if current:
                blocks.append(current)
                current = {}
                last_key = None
            continue
        if ":" in line and not line.startswith(","):
            key, val = line.split(":", 1)
            key = key.strip().lower()
            val = val.strip().rstrip(";").strip()
            current[key] = val
            last_key = key
        elif last_key is not None:
            current[last_key] = (current[last_key] + " " + line.rstrip(";").strip()).strip()

    if current:
        blocks.append(current)
    return blocks


def parse_mminfo_csv(text: str) -> list[SavesetRecord]:
    """Parse pipe-delimited output from:
    `mminfo -xc| -q 'level=full' -r 'ssid,client,name,level,savetime(22),totalsize,pool,nsavetime'`
    """
    records: list[SavesetRecord] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.lower().startswith("ssid|"):
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 6:
            continue
        ssid, client, name, level, savetime_str, totalsize_str = parts[:6]
        nsavetime = parts[7] if len(parts) > 7 else ""
        try:
            size_bytes = float(totalsize_str)
        except ValueError:
            continue
        completed_at = datetime.now(timezone.utc)
        if nsavetime.isdigit():
            completed_at = datetime.fromtimestamp(int(nsavetime), tz=timezone.utc)
        else:
            for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y %I:%M:%S %p", "%m/%d/%y %H:%M:%S"):
                try:
                    completed_at = datetime.strptime(savetime_str, fmt).replace(tzinfo=timezone.utc)
                    break
                except ValueError:
                    continue
        is_vm = name.startswith("vm:")
        vm_name = None
        if is_vm:
            # Typical format: vm:502a...:vcenter.local or vm:prod-db-01
            tokens = name.split(":")
            vm_name = tokens[1] if len(tokens) > 1 else name
        records.append(
            SavesetRecord(
                ssid=ssid,
                client=client,
                saveset_name=name,
                level=level.lower(),
                completed_at=completed_at,
                logical_gib=size_bytes / BYTES_PER_GIB,
                saveset_type="vmware" if is_vm else "filesystem",
                vm_name=vm_name,
            )
        )
    return records


def parse_nsrinfo_verbose(text: str) -> list[FileIndexEntry]:
    """Parse verbose output from `nsrinfo -V -t <nsavetime> <client>`.

    Example lines:
      /data/dumps/export_20261212.tar, size=212600881152, off=0, app=backup(1)
      /data/logs/app.log, size=45097156608, ...
    """
    entries: list[FileIndexEntry] = []
    pattern = re.compile(r"^(?P<path>.+?),\s*size=(?P<size>\d+)", re.IGNORECASE)
    for line in text.splitlines():
        line = line.strip()
        match = pattern.match(line)
        if not match:
            continue
        entries.append(
            FileIndexEntry(
                path=match.group("path").strip(),
                size_bytes=int(match.group("size")),
            )
        )
    return entries


class NetWorkerCliAdapter(NetWorkerAdapter):
    """NetWorker CLI wrapper (local or via SSH)."""

    backend_name = "cli"

    def __init__(self, cfg: NetWorkerConfig) -> None:
        self.cfg = cfg

    def _bin(self, name: str) -> str:
        if self.cfg.cli_bin_dir:
            return os.path.join(self.cfg.cli_bin_dir, name)
        return name

    def _run_cmd(self, args: list[str], stdin_text: str | None = None) -> str:
        if self.cfg.cli_via_ssh:
            remote_cmd = " ".join(shlex.quote(a) for a in args)
            cmd = ["ssh", "-o", "BatchMode=yes", "-o", f"ConnectTimeout={self.cfg.timeout_sec}"]
            if self.cfg.ssh_key_path:
                cmd.extend(["-i", self.cfg.ssh_key_path])
            cmd.extend([f"{self.cfg.ssh_user}@{self.cfg.host}", remote_cmd])
        else:
            cmd = args

        try:
            proc = subprocess.run(
                cmd,
                input=stdin_text,
                capture_output=True,
                text=True,
                timeout=self.cfg.timeout_sec,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise AdapterError(f"NetWorker CLI execution failed ({args[0]}): {exc}") from exc

        if proc.returncode != 0:
            raise AdapterError(
                f"NetWorker CLI {args[0]} exited {proc.returncode}: {proc.stderr.strip() or proc.stdout.strip()}"
            )
        return proc.stdout

    def count_active_jobs(self) -> int:
        query = ". type: save job; job state: ACTIVE\nprint\n"
        out = self._run_cmd([self._bin("jobquery")], stdin_text=query)
        return len(parse_nsradmin_blocks(out))

    def list_active_jobs(self) -> list[ActiveJob]:
        query = ". type: save job; job state: ACTIVE\nprint\n"
        out = self._run_cmd([self._bin("jobquery")], stdin_text=query)
        jobs: list[ActiveJob] = []
        for blk in parse_nsradmin_blocks(out):
            start_ts = blk.get("start time", "")
            started_at = (
                datetime.fromtimestamp(int(start_ts), tz=timezone.utc)
                if start_ts.isdigit()
                else datetime.now(timezone.utc)
            )
            pid_str = blk.get("process id", "")
            jobs.append(
                ActiveJob(
                    job_id=blk.get("job id", ""),
                    policy_name=blk.get("policy name", ""),
                    workflow_name=blk.get("workflow name", ""),
                    action_name=blk.get("action name", ""),
                    client=blk.get("host", blk.get("name", "")),
                    started_at=started_at,
                    state=blk.get("job state", "ACTIVE").upper(),
                    device_name=blk.get("device", ""),
                    pid=int(pid_str) if pid_str.isdigit() else None,
                )
            )
        return jobs

    def list_devices(self) -> list[NetWorkerDevice]:
        dev_out = self._run_cmd(
            [self._bin("nsradmin"), "-i", "-"],
            stdin_text=". type: NSR device\nshow name; device access information; pool; enabled; read only; volume name\nprint\n",
        )
        devices: list[NetWorkerDevice] = []
        for blk in parse_nsradmin_blocks(dev_out):
            access = blk.get("device access information", "")
            dd_name = access.split(":", 1)[0].strip().split(".", 1)[0] if ":" in access else ""
            enabled_str = blk.get("enabled", "Yes").lower()
            ro_str = blk.get("read only", "No").lower()
            devices.append(
                NetWorkerDevice(
                    name=blk.get("name", ""),
                    pool_name=blk.get("pool", ""),
                    target_dd=dd_name,
                    access_info=access,
                    enabled=enabled_str in ("yes", "true"),
                    read_only=ro_str in ("yes", "true") or enabled_str == "read-only",
                    service_mode=enabled_str == "service",
                    volume_name=blk.get("volume name", ""),
                )
            )
        return devices

    def list_failed_jobs(self, since: datetime) -> list[FailedJob]:
        query = ". completion status: failed\nprint\n"
        out = self._run_cmd([self._bin("jobquery")], stdin_text=query)
        jobs: list[FailedJob] = []
        for blk in parse_nsradmin_blocks(out):
            end_ts = blk.get("end time", "")
            failed_at = datetime.now(timezone.utc)
            if end_ts.isdigit():
                failed_at = datetime.fromtimestamp(int(end_ts), tz=timezone.utc)
            if failed_at < since:
                continue
            jobs.append(
                FailedJob(
                    job_id=blk.get("job id", ""),
                    policy_name=blk.get("policy name", ""),
                    workflow_name=blk.get("workflow name", ""),
                    action_name=blk.get("action name", ""),
                    client=blk.get("host", blk.get("name", "")),
                    failed_at=failed_at,
                    exit_code=int(blk.get("exit code", "1") or 1),
                    error_message=blk.get("error message", ""),
                    log_excerpt=blk.get("completion notice", ""),
                )
            )
        return jobs

    def list_workflow_trees(self) -> list[WorkflowTree]:
        dev_out = self._run_cmd(
            [self._bin("nsradmin"), "-i", "-"],
            stdin_text=". type: NSR device\nshow name; media type; device access information; pool\nprint\n",
        )
        pool_to_dd: dict[str, str] = {}
        for blk in parse_nsradmin_blocks(dev_out):
            access = blk.get("device access information", "")
            pool = blk.get("pool", "")
            if access and pool and ":" in access:
                dd_host = access.split(":", 1)[0].strip().split(".", 1)[0]
                pool_to_dd[pool] = dd_host

        wf_out = self._run_cmd(
            [self._bin("nsradmin"), "-i", "-"],
            stdin_text=". type: NSR Protection Policy Action\nprint\n",
        )
        trees: list[WorkflowTree] = []
        for blk in parse_nsradmin_blocks(wf_out):
            action_type = blk.get("action type", "").lower()
            if "backup" not in action_type:
                continue
            pool_name = blk.get("destination pool", "")
            trees.append(
                WorkflowTree(
                    policy_name=blk.get("policy name", ""),
                    workflow_name=blk.get("workflow name", ""),
                    action_name=blk.get("name", "backup"),
                    pool_name=pool_name,
                    target_dd=pool_to_dd.get(pool_name, ""),
                    clients=[],
                    retention_days=30,
                    latest_full_logical_gib=0.0,
                    daily_incr_logical_gib=0.0,
                    current_post_comp_gib=0.0,
                )
            )
        return trees

    def list_recent_full_savesets(self, since: datetime) -> list[SavesetRecord]:
        since_str = since.strftime("%m/%d/%Y %H:%M:%S")
        out = self._run_cmd(
            [
                self._bin("mminfo"),
                "-xc|",
                "-q",
                f"level=full,savetime>={since_str}",
                "-r",
                "ssid,client,name,level,savetime(22),totalsize,pool,nsavetime",
            ]
        )
        return parse_mminfo_csv(out)

    def get_file_index_entries(
        self, client: str, saveset_name: str, ssid: str
    ) -> list[FileIndexEntry]:
        # Resolve nsavetime from ssid first
        nsave = self._run_cmd([self._bin("mminfo"), "-q", f"ssid={ssid}", "-r", "nsavetime"]).strip()
        if not nsave:
            return []
        nsave_val = nsave.splitlines()[-1].strip()
        out = self._run_cmd([self._bin("nsrinfo"), "-V", "-t", nsave_val, client])
        entries = parse_nsrinfo_verbose(out)
        if saveset_name and saveset_name != "All":
            filtered = [e for e in entries if e.path.startswith(saveset_name)]
            return filtered or entries
        return entries

    def restart_failed_job(self, job: FailedJob) -> tuple[bool, str]:
        self._run_cmd(
            [
                self._bin("nsrworkflow"),
                "-p",
                job.policy_name,
                "-w",
                job.workflow_name,
                "-R",
                "most_recent",
            ]
        )
        return True, f"CLI nsrworkflow -R issued for {job.policy_name}/{job.workflow_name}"

    def steer_workflow(
        self, tree: WorkflowTree, target_pool: str, target_dd: str
    ) -> tuple[bool, str]:
        script = (
            f". type: NSR Protection Policy Action; policy name: {tree.policy_name}; "
            f"workflow name: {tree.workflow_name}; name: {tree.action_name}\n"
            f"update destination pool: {target_pool}\n"
        )
        self._run_cmd([self._bin("nsradmin"), "-i", "-"], stdin_text=script)
        return True, f"CLI nsradmin updated {tree.tree_id} destination pool -> {target_pool} ({target_dd})"

    def _pool_to_dd_map(self) -> dict[str, str]:
        dev_out = self._run_cmd(
            [self._bin("nsradmin"), "-i", "-"],
            stdin_text=". type: NSR device\nshow name; device access information; pool\nprint\n",
        )
        pool_to_dd: dict[str, str] = {}
        for blk in parse_nsradmin_blocks(dev_out):
            access = blk.get("device access information", "")
            pool = blk.get("pool", "")
            if access and pool and ":" in access:
                pool_to_dd[pool] = access.split(":", 1)[0].strip().split(".", 1)[0]
        return pool_to_dd

    def list_stale_savesets(self) -> list[StaleSaveset]:
        pool_to_dd = self._pool_to_dd_map()
        out = self._run_cmd(
            [
                self._bin("mminfo"),
                "-xc|",
                "-q",
                "ssrecycle;incomplete;suspect",
                "-r",
                "ssid,cloneid,client,name,ssflags,clflags,savetime(22),ssretent(22),totalsize,volume,pool,nsavetime",
            ]
        )
        return parse_mminfo_stale_csv(out, pool_to_dd=pool_to_dd)

    def purge_saveset(self, saveset: StaleSaveset) -> tuple[bool, str]:
        target = f"{saveset.ssid}/{saveset.cloneid}" if saveset.cloneid else saveset.ssid
        self._run_cmd([self._bin("nsrmm"), "-y", "-d", "-S", target])
        return True, f"CLI nsrmm -y -d -S {target} purged ({saveset.state})"

    def run_nsrim_expire(self) -> tuple[bool, str]:
        self._run_cmd([self._bin("nsrim"), "-X"])
        return True, "CLI nsrim -X completed (media DB expiration & DD Boost space check)"

    def list_cloud_tier_candidates(self) -> list[CloudTierCandidate]:
        pool_to_dd = self._pool_to_dd_map()
        out = self._run_cmd(
            [
                self._bin("mminfo"),
                "-xc|",
                "-q",
                "!ssrecycle,!incomplete,!suspect",
                "-r",
                "ssid,cloneid,client,name,savetime(22),ssretent(22),totalsize,pool,nsavetime",
            ]
        )
        candidates: list[CloudTierCandidate] = []
        for line in out.splitlines():
            line = line.strip()
            if not line or line.lower().startswith("ssid|"):
                continue
            parts = [p.strip() for p in line.split("|")]
            if len(parts) < 8:
                continue
            ssid, cloneid, client, name, savetime_str, retent_str, size_str, pool = parts[:8]
            nsavetime = parts[8] if len(parts) > 8 else ""
            try:
                logical_gib = float(size_str) / BYTES_PER_GIB
            except ValueError:
                continue
            candidates.append(
                CloudTierCandidate(
                    ssid=ssid,
                    cloneid=cloneid,
                    client=client,
                    saveset_name=name,
                    target_dd=pool_to_dd.get(pool, ""),
                    pool_name=pool,
                    mtree_name="",
                    created_at=_parse_nw_datetime(savetime_str, nsavetime),
                    retention_expires_at=_parse_nw_datetime(retent_str) if retent_str and retent_str.lower() != "forever" else None,
                    logical_gib=logical_gib,
                    estimated_post_comp_gib=logical_gib / 3.0,
                )
            )
        candidates.sort(key=lambda c: c.created_at)
        return candidates

    def stage_saveset_to_cloud(
        self, candidate: CloudTierCandidate, target_cloud_pool: str
    ) -> tuple[bool, str]:
        target = f"{candidate.ssid}/{candidate.cloneid}" if candidate.cloneid else candidate.ssid
        self._run_cmd([self._bin("nsrstage"), "-b", target_cloud_pool, "-m", "-S", target])
        return True, f"CLI nsrstage -b {target_cloud_pool} -m -S {target} moved to Cloud Tier"
