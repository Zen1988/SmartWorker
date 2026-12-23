"""Role-Gated Direct NetWorker & Data Domain CLI Wrapper.

Allows backup teams to inspect and operate NetWorker via SmartWorker WITHOUT requiring
direct SSH/RDP or full NetWorker NMC admin access:
  - Strict command allowlist (no raw bash, no shell metacharacters `; | & $ \` > <`)
  - Enforces minimum RBAC role per command (`viewer`, `operator`, `senior_operator`, `admin`)
  - Read-only `nsradmin-print` explicitly rejects mutating verbs (`update`, `create`, `delete`)
  - Supports both Live NetWorker/DD execution (local or SSH) and Mock simulator execution
"""

from __future__ import annotations

import re
import shlex
import time
from dataclasses import dataclass
from typing import Any

from smartworker.adapters.mock import MockEnvironment
from smartworker.config import SmartWorkerConfig
from smartworker.security import role_at_least


@dataclass(frozen=True, slots=True)
class CliCommandSpec:
    command_id: str
    binary: str
    target_system: str  # networker | datadomain
    min_role: str  # viewer | operator | senior_operator | admin
    read_only: bool
    description: str
    example_args: str


CLI_COMMAND_CATALOG: dict[str, CliCommandSpec] = {
    # ---- Viewer (Read-Only) ----
    "mminfo": CliCommandSpec(
        command_id="mminfo",
        binary="mminfo",
        target_system="networker",
        min_role="viewer",
        read_only=True,
        description="Query NetWorker media database (savesets, volumes, retention, expiry)",
        example_args="-avot -t 'last week'",
    ),
    "jobquery": CliCommandSpec(
        command_id="jobquery",
        binary="jobquery",
        target_system="networker",
        min_role="viewer",
        read_only=True,
        description="Inspect active, failed, or recent NetWorker backup jobs",
        example_args="completion status: failed",
    ),
    "nsrinfo": CliCommandSpec(
        command_id="nsrinfo",
        binary="nsrinfo",
        target_system="networker",
        min_role="viewer",
        read_only=True,
        description="Browse Client File Index (CFI) files for a client saveset",
        example_args="-V app01.corp.local",
    ),
    "nsradmin-print": CliCommandSpec(
        command_id="nsradmin-print",
        binary="nsradmin",
        target_system="networker",
        min_role="viewer",
        read_only=True,
        description="Read-only nsradmin query (print only; update/delete/create strictly blocked)",
        example_args="type: NSR device",
    ),
    "dd-df": CliCommandSpec(
        command_id="dd-df",
        binary="df",
        target_system="datadomain",
        min_role="viewer",
        read_only=True,
        description="Show Data Domain Active Tier & Cloud Tier capacity usage",
        example_args="dd01",
    ),
    "dd-filesys-status": CliCommandSpec(
        command_id="dd-filesys-status",
        binary="filesys status",
        target_system="datadomain",
        min_role="viewer",
        read_only=True,
        description="Check Data Domain filesystem status and read-only/clean state",
        example_args="dd01",
    ),
    "dd-mtree-list": CliCommandSpec(
        command_id="dd-mtree-list",
        binary="mtree list",
        target_system="datadomain",
        min_role="viewer",
        read_only=True,
        description="List Data Domain MTrees and space usage",
        example_args="dd01",
    ),
    "dd-mtree-compression": CliCommandSpec(
        command_id="dd-mtree-compression",
        binary="mtree show compression",
        target_system="datadomain",
        min_role="viewer",
        read_only=True,
        description="Show Data Domain MTree pre-comp, post-comp, global/local/total compression ratios",
        example_args="dd01 /data/col1/nw_dd01_vm",
    ),
    "dd-mtree-rl-show": CliCommandSpec(
        command_id="dd-mtree-rl-show",
        binary="mtree retention-lock status",
        target_system="datadomain",
        min_role="viewer",
        read_only=True,
        description="Inspect Data Domain MTree Retention Lock mode (Governance/Compliance) & min/max periods",
        example_args="dd01 /data/col1/nw_dd01_web",
    ),
    "dd-snapshot-list": CliCommandSpec(
        command_id="dd-snapshot-list",
        binary="snapshot list",
        target_system="datadomain",
        min_role="viewer",
        read_only=True,
        description="List Data Domain MTree snapshots (check for stale snapshots pinning expired space)",
        example_args="dd01 /data/col1/nw_dd01_vm",
    ),
    # ---- Operator (Safe Daily Ops) ----
    "nsrworkflow-restart": CliCommandSpec(
        command_id="nsrworkflow-restart",
        binary="nsrworkflow",
        target_system="networker",
        min_role="operator",
        read_only=False,
        description="Restart failed items on a NetWorker workflow (`nsrworkflow -p <P> -w <W> -R most_recent`)",
        example_args="-p Prod_Web -w wf_web_tier -R most_recent",
    ),
    "nsrworkflow-start": CliCommandSpec(
        command_id="nsrworkflow-start",
        binary="nsrworkflow",
        target_system="networker",
        min_role="operator",
        read_only=False,
        description="Start a NetWorker workflow on demand (`nsrworkflow -p <P> -w <W>`)",
        example_args="-p Prod_FS -w wf_app_files",
    ),
    "jobkill": CliCommandSpec(
        command_id="jobkill",
        binary="jobkill",
        target_system="networker",
        min_role="operator",
        read_only=False,
        description="Cancel a stuck or zombie NetWorker job (`jobkill -j <job_id>`)",
        example_args="-j job-zombie-701",
    ),
    # ---- Senior Operator (Capacity & Maintenance) ----
    "nsrim": CliCommandSpec(
        command_id="nsrim",
        binary="nsrim",
        target_system="networker",
        min_role="senior_operator",
        read_only=False,
        description="Run NetWorker media DB expiration & DD Boost space check (`nsrim -X`)",
        example_args="-X",
    ),
    "nsrstage": CliCommandSpec(
        command_id="nsrstage",
        binary="nsrstage",
        target_system="networker",
        min_role="senior_operator",
        read_only=False,
        description="Stage/move savesets to Cloud Tier or target pool (`nsrstage -b <pool> -m -S <ssid>`)",
        example_args="-b DD01_CloudTier_Pool -m -S ss-ct-old-45d/2001",
    ),
    "nsrmm-delete": CliCommandSpec(
        command_id="nsrmm-delete",
        binary="nsrmm",
        target_system="networker",
        min_role="senior_operator",
        read_only=False,
        description="Purge an expired/aborted saveset (`nsrmm -y -d -S <ssid/cloneid>`)",
        example_args="-y -d -S ss-stale-exp-1/1001",
    ),
    "dd-clean-start": CliCommandSpec(
        command_id="dd-clean-start",
        binary="filesys clean start",
        target_system="datadomain",
        min_role="senior_operator",
        read_only=False,
        description="Start Data Domain Active Tier garbage collection (`filesys clean start`)",
        example_args="dd01",
    ),
    "dd-snapshot-expire": CliCommandSpec(
        command_id="dd-snapshot-expire",
        binary="snapshot expire",
        target_system="datadomain",
        min_role="senior_operator",
        read_only=False,
        description="Expire a stale DD MTree snapshot pinning deleted savesets (`snapshot expire <snap> mtree <path>`)",
        example_args="dd01 snap-nw-vm-expired-20261115 /data/col1/nw_dd01_vm",
    ),
    # ---- Admin (Full Policy/Device Config) ----
    "nsradmin-update": CliCommandSpec(
        command_id="nsradmin-update",
        binary="nsradmin",
        target_system="networker",
        min_role="admin",
        read_only=False,
        description="Scoped nsradmin resource update (e.g., clear read-only device or update retention)",
        example_args=". type: NSR device; name: dd01_dev1 | update read only: No",
    ),
    "dd-mtree-rl-set": CliCommandSpec(
        command_id="dd-mtree-rl-set",
        binary="mtree retention-lock set",
        target_system="datadomain",
        min_role="admin",
        read_only=False,
        description="Align DD MTree min/max retention-lock period (`<dd> min|max <days> <mtree_path>`)",
        example_args="dd01 min 14 /data/col1/nw_dd01_web",
    ),
    "dd-mtree-rl-revert": CliCommandSpec(
        command_id="dd-mtree-rl-revert",
        binary="mtree retention-lock revert",
        target_system="datadomain",
        min_role="admin",
        read_only=False,
        description="Revert Governance-mode Retention Lock on expired files (Compliance mode strictly blocked)",
        example_args="dd01 /data/col1/nw_dd01_vm",
    ),
}

_SHELL_METACHAR_RE = re.compile(r"[;&`><]|\$\(|\\n|\r")
_NSRADMIN_MUTATION_RE = re.compile(r"\b(update|create|delete|edit|visual)\b", re.IGNORECASE)


def list_cli_commands_for_role(role: str) -> list[dict[str, Any]]:
    """Return full command catalog annotated with whether `role` is permitted to execute each command."""
    out: list[dict[str, Any]] = []
    for spec in CLI_COMMAND_CATALOG.values():
        out.append(
            {
                "command_id": spec.command_id,
                "binary": spec.binary,
                "target_system": spec.target_system,
                "min_role": spec.min_role,
                "read_only": spec.read_only,
                "allowed": role_at_least(role, spec.min_role),
                "description": spec.description,
                "example_args": spec.example_args,
            }
        )
    return out


def validate_cli_request(command_id: str, args_str: str, caller_role: str) -> tuple[CliCommandSpec, list[str]]:
    """Validate command allowlist, RBAC role permission, and argument safety (no shell injection)."""
    spec = CLI_COMMAND_CATALOG.get(command_id.strip())
    if spec is None:
        raise ValueError(
            f"Command '{command_id}' is not in the SmartWorker NetWorker CLI allowlist."
        )

    if not role_at_least(caller_role, spec.min_role):
        raise PermissionError(
            f"Role '{caller_role}' is not authorized to run '{spec.command_id}' (requires '{spec.min_role}' or higher)."
        )

    cleaned = (args_str or "").strip()
    # Allow `|` separator ONLY for nsradmin-update separating selector and update clause
    if command_id != "nsradmin-update":
        if "|" in cleaned or _SHELL_METACHAR_RE.search(cleaned):
            raise ValueError("Shell metacharacters (;, |, &, `, >, <, $()) are strictly blocked.")
    else:
        if _SHELL_METACHAR_RE.search(cleaned):
            raise ValueError("Shell metacharacters (;, &, `, >, <, $()) are strictly blocked.")

    if command_id == "nsradmin-print" and _NSRADMIN_MUTATION_RE.search(cleaned):
        raise PermissionError(
            "Read-only `nsradmin-print` blocks mutating verbs (update/create/delete). Requires `nsradmin-update` (admin role)."
        )

    try:
        tokens = shlex.split(cleaned) if cleaned else []
    except ValueError as exc:
        raise ValueError(f"Invalid command argument quoting: {exc}") from exc

    return spec, tokens


def _execute_mock_cli(
    spec: CliCommandSpec,
    args_str: str,
    tokens: list[str],
    mock_env: MockEnvironment,
) -> tuple[int, str]:
    cid = spec.command_id

    if cid == "mminfo":
        header = f"{'SSID':<18} {'CLIENT':<26} {'SAVESET':<22} {'LVL':<6} {'SIZE_GIB':>9} {'DD':<6} {'COMPLETED'}"
        lines = [header, "-" * len(header)]
        filter_text = args_str.lower()
        for ss in mock_env.savesets:
            if "stale" in filter_text or "recycle" in filter_text:
                continue
            lines.append(
                f"{ss.ssid:<18} {ss.client:<26} {ss.saveset_name[:22]:<22} {ss.level:<6} "
                f"{ss.logical_gib:>9.1f} {ss.target_dd or '-':<6} {ss.completed_at.strftime('%Y-%m-%d %H:%M')}"
            )
        if not ("level=full" in filter_text):
            lines.append("\n-- Stale / Recyclable / Aborted Savesets --")
            for st in mock_env.stale_savesets:
                lines.append(
                    f"{st.ssid:<18} {st.client:<26} {st.saveset_name[:22]:<22} {st.state:<6} "
                    f"{st.logical_gib:>9.1f} {st.target_dd or '-':<6} {st.created_at.strftime('%Y-%m-%d %H:%M')}"
                )
        return 0, "\n".join(lines)

    if cid == "jobquery":
        lines = []
        if mock_env.active_job_records:
            lines.append("=== ACTIVE / STUCK JOBS ===")
            for j in mock_env.active_job_records:
                lines.append(
                    f"job id: {j.job_id}; policy: {j.policy_name}; workflow: {j.workflow_name}; "
                    f"client: {j.client}; state: {j.state}; device: {j.device_name}; pid: {j.pid}"
                )
        lines.append("=== RECENT FAILED JOBS ===")
        for fj in mock_env.failed_jobs:
            lines.append(
                f"job id: {fj.job_id}; workflow: {fj.policy_name}/{fj.workflow_name}; "
                f"client: {fj.client}; error: {fj.error_message}"
            )
        return 0, "\n".join(lines) or "No matching jobs found."

    if cid == "nsrinfo":
        target = tokens[-1] if tokens else "app01.corp.local"
        lines = [f"scanning client `{target}' for saveset index entries..."]
        for ssid, entries in mock_env.file_indexes.items():
            lines.append(f"\n[SSID: {ssid}]")
            for e in entries:
                lines.append(f"  {e.path}, size={e.size_bytes} ({e.size_bytes / (1024**3):.1f} GiB)")
        return 0, "\n".join(lines)

    if cid == "nsradmin-print":
        q = args_str.lower()
        lines = []
        if "device" in q:
            for dev in mock_env.devices:
                lines.append(
                    f"                        type: NSR device;\n"
                    f"                        name: {dev.name};\n"
                    f"                        pool: {dev.pool_name};\n"
                    f"   device access information: {dev.access_info};\n"
                    f"                     enabled: {'Yes' if dev.enabled else 'No'};\n"
                    f"                   read only: {'Yes' if dev.read_only else 'No'};\n"
                    f"                 volume name: {dev.volume_name};\n"
                )
        else:
            for s in mock_env.schedules:
                acts = ", ".join(s.day_levels.get(d, "skip") for d in ("sun", "mon", "tue", "wed", "thu", "fri", "sat"))
                lines.append(
                    f"                        type: NSR Protection Policy Action;\n"
                    f"                 policy name: {s.policy_name};\n"
                    f"               workflow name: {s.workflow_name};\n"
                    f"                        name: {s.action_name};\n"
                    f"                  start time: {s.start_time};\n"
                    f"         schedule activities: {acts};\n"
                    f"            retention period: {s.retention_days} days;\n"
                    f"               browse period: {s.browse_days or s.retention_days} days;\n"
                    f"            destination pool: {s.pool_name};\n"
                    f"                     enabled: {'Yes' if s.enabled else 'No'};\n"
                    f"                     clients: {', '.join(s.clients)};\n"
                )
        return 0, "\n".join(lines)

    if cid in (
        "dd-df",
        "dd-filesys-status",
        "dd-mtree-list",
        "dd-clean-start",
        "dd-mtree-compression",
        "dd-mtree-rl-show",
        "dd-snapshot-list",
        "dd-snapshot-expire",
        "dd-mtree-rl-set",
        "dd-mtree-rl-revert",
    ):
        dd_name = tokens[0].lower() if tokens else "dd01"
        dd = mock_env.data_domains.get(dd_name)
        if dd is None:
            return 1, f"Data Domain '{dd_name}' not found (available: {', '.join(sorted(mock_env.data_domains))})"
        if cid == "dd-df":
            return 0, (
                f"Data Domain {dd.name} Active Tier:\n"
                f"  Size GiB: {dd.total_gib:,.1f} | Used GiB: {dd.used_gib:,.1f} ({dd.used_pct:.1f}%) | "
                f"Avail GiB: {dd.avail_gib:,.1f} | Cleanable GiB: {dd.cleanable_gib:,.1f}\n"
                f"Cloud Tier ({dd.cloud_unit_name or 'disabled'}):\n"
                f"  Enabled: {dd.cloud_tier_enabled} | Used: {dd.cloud_used_gib:,.1f} / {dd.cloud_total_gib:,.1f} GiB ({dd.cloud_used_pct:.1f}%)"
            )
        if cid == "dd-filesys-status":
            return 0, (
                f"Data Domain {dd.name} filesystem status: {dd.status.upper()}\n"
                f"Clean running: {dd.clean_running} | Last clean: {dd.last_clean_at.isoformat() if dd.last_clean_at else 'unknown'}\n"
                f"Data movement running: {dd.data_movement_running}"
            )
        if cid == "dd-mtree-list":
            rows = [f"  {mt:<32} {gib:>10,.1f} GiB" for mt, gib in dd.mtree_usage_gib.items()]
            return 0, f"MTrees on {dd.name}:\n" + "\n".join(rows)
        if cid == "dd-clean-start":
            dd.clean_running = True
            return 0, f"[MOCK] Started Active Tier cleaning (`filesys clean start`) on {dd.name}."
        if cid == "dd-mtree-compression":
            target_mt = tokens[1] if len(tokens) > 1 else None
            mt_list = [m for m in dd.mtrees if not target_mt or m.mtree_path == target_mt]
            if not mt_list:
                return 1, f"No matching MTree on {dd.name} for '{target_mt}'"
            rows = [f"{'MTREE':<30} {'PRE-COMP':>10} {'POST-COMP':>10} {'GLOBAL':>8} {'LOCAL':>8} {'TOTAL':>8}"]
            for m in mt_list:
                rows.append(
                    f"{m.mtree_path:<30} {m.pre_comp_gib:>9,.1f}G {m.post_comp_gib:>9,.1f}G "
                    f"{(m.global_comp_factor or 1.0):>7.2f}x {(m.local_comp_factor or 1.0):>7.2f}x "
                    f"{(m.effective_comp_ratio or 1.0):>7.2f}x"
                )
            return 0, "\n".join(rows)
        if cid == "dd-mtree-rl-show":
            target_mt = tokens[1] if len(tokens) > 1 else None
            mt_list = [m for m in dd.mtrees if not target_mt or m.mtree_path == target_mt]
            if not mt_list:
                return 1, f"No matching MTree on {dd.name} for '{target_mt}'"
            lines = []
            for m in mt_list:
                lines.append(
                    f"MTree: {m.mtree_path} | Mode: {m.retention_lock_mode} | Enabled: {m.retention_lock_enabled} | "
                    f"Min: {m.min_retention_days}d | Max: {m.max_retention_days}d | "
                    f"DD Default: {m.dd_default_retention_days}d | Expired Locked Files: {m.expired_locked_files_count}"
                )
            return 0, "\n".join(lines)
        if cid == "dd-snapshot-list":
            target_mt = tokens[1] if len(tokens) > 1 else None
            mt_list = [m for m in dd.mtrees if not target_mt or m.mtree_path == target_mt]
            lines = []
            for m in mt_list:
                snaps = ", ".join(m.stale_snapshots) if m.stale_snapshots else "none"
                lines.append(f"{m.mtree_path}: stale_snapshots=[{snaps}]")
            return 0, "\n".join(lines) or f"No snapshots found on {dd.name}."
        if cid == "dd-snapshot-expire":
            if len(tokens) < 3:
                return 1, "Usage: <dd_name> <snapshot_name> <mtree_path>"
            snap_name, mt_path = tokens[1], tokens[2]
            for m in dd.mtrees:
                if m.mtree_path == mt_path and snap_name in m.stale_snapshots:
                    m.stale_snapshots.remove(snap_name)
                    return 0, f"[MOCK] Expired snapshot '{snap_name}' on {dd.name}:{mt_path}"
            return 1, f"Snapshot '{snap_name}' not found on {dd.name}:{mt_path}"
        if cid == "dd-mtree-rl-set":
            if len(tokens) < 4 or tokens[1].lower() not in ("min", "max"):
                return 1, "Usage: <dd_name> min|max <days> <mtree_path>"
            bound, days_val, mt_path = tokens[1].lower(), float(tokens[2]), tokens[3]
            for m in dd.mtrees:
                if m.mtree_path == mt_path:
                    if bound == "min":
                        m.min_retention_days = days_val
                    else:
                        m.max_retention_days = days_val
                    return 0, f"[MOCK] Set {bound}-retention-period={days_val:g}d on {dd.name}:{mt_path}"
            return 1, f"MTree '{mt_path}' not found on {dd.name}"
        if cid == "dd-mtree-rl-revert":
            if len(tokens) < 2:
                return 1, "Usage: <dd_name> <mtree_path>"
            mt_path = tokens[1]
            for m in dd.mtrees:
                if m.mtree_path == mt_path:
                    if m.retention_lock_mode == "compliance":
                        return 1, f"[MOCK] BLOCKED: {dd.name}:{mt_path} is in Compliance mode — cannot revert!"
                    cnt = m.expired_locked_files_count
                    m.expired_locked_files_count = 0
                    return 0, f"[MOCK] Reverted Governance retention-lock on {cnt} expired file(s) in {dd.name}:{mt_path}"
            return 1, f"MTree '{mt_path}' not found on {dd.name}"

    if cid in ("nsrworkflow-restart", "nsrworkflow-start"):
        return 0, f"[MOCK] Executed `nsrworkflow {args_str}` successfully (exit=0)."

    if cid == "jobkill":
        jid = tokens[-1] if tokens else ""
        before = len(mock_env.active_job_records)
        mock_env.active_job_records = [j for j in mock_env.active_job_records if j.job_id != jid]
        removed = before - len(mock_env.active_job_records)
        return 0, f"[MOCK] Sent cancel signal via `jobkill {args_str}` (removed {removed} active job(s))."

    if cid == "nsrim":
        return 0, "[MOCK] Executed `nsrim -X`: media database expiration & DD Boost space reconciliation complete."

    if cid == "nsrstage":
        return 0, f"[MOCK] Executed `nsrstage {args_str}`: saveset staged to Cloud Tier pool."

    if cid == "nsrmm-delete":
        return 0, f"[MOCK] Executed `nsrmm {args_str}`: expired/aborted saveset purged from media DB."

    if cid == "nsradmin-update":
        if "read only: no" in args_str.lower():
            for dev in mock_env.devices:
                if dev.name.lower() in args_str.lower():
                    dev.read_only = False
                    return 0, f"[MOCK] nsradmin updated device '{dev.name}': read only -> No"
        return 0, f"[MOCK] nsradmin update applied: {args_str}"

    return 1, f"Unhandled command '{cid}'"


def execute_wrapped_cli(
    command_id: str,
    args_str: str,
    caller_role: str,
    cfg: SmartWorkerConfig,
    mock: bool,
    mock_env: MockEnvironment | None = None,
) -> dict[str, Any]:
    """Validate role & safety, then run a wrapped NetWorker or Data Domain CLI command."""
    spec, tokens = validate_cli_request(command_id, args_str, caller_role)
    t0 = time.monotonic()

    if mock:
        env = mock_env or MockEnvironment()
        exit_code, output = _execute_mock_cli(spec, args_str, tokens, env)
        elapsed_ms = round((time.monotonic() - t0) * 1000.0, 2)
        return {
            "command_id": spec.command_id,
            "executed_command": f"{spec.binary} {args_str}".strip(),
            "target_system": spec.target_system,
            "min_role": spec.min_role,
            "read_only": spec.read_only,
            "mock_mode": True,
            "exit_code": exit_code,
            "ok": exit_code == 0,
            "duration_ms": elapsed_ms,
            "output": output,
        }

    # Live execution via NetWorkerCliAdapter or DataDomainSshAdapter (zero shell=True!)
    if spec.target_system == "networker":
        from smartworker.adapters.networker_cli import NetWorkerCliAdapter

        adapter = NetWorkerCliAdapter(cfg.networker)
        if spec.command_id == "jobquery":
            stdin_txt = f". {args_str}\nprint\n" if args_str else ". job state: ACTIVE\nprint\n"
            out = adapter._run_cmd([adapter._bin("jobquery")], stdin_text=stdin_txt)
        elif spec.command_id == "nsradmin-print":
            stdin_txt = f". {args_str}\nprint\n" if args_str else ". type: NSR device\nprint\n"
            out = adapter._run_cmd([adapter._bin("nsradmin"), "-i", "-"], stdin_text=stdin_txt)
        elif spec.command_id == "nsradmin-update":
            parts = [p.strip() for p in args_str.split("|", 1)]
            stdin_txt = "\n".join(parts) + "\n"
            out = adapter._run_cmd([adapter._bin("nsradmin"), "-i", "-"], stdin_text=stdin_txt)
        else:
            out = adapter._run_cmd([adapter._bin(spec.binary), *tokens])
        elapsed_ms = round((time.monotonic() - t0) * 1000.0, 2)
        return {
            "command_id": spec.command_id,
            "executed_command": f"{spec.binary} {args_str}".strip(),
            "target_system": spec.target_system,
            "min_role": spec.min_role,
            "read_only": spec.read_only,
            "mock_mode": False,
            "exit_code": 0,
            "ok": True,
            "duration_ms": elapsed_ms,
            "output": out,
        }

    # Live Data Domain SSH command
    from smartworker.adapters.datadomain_ssh import DataDomainSshAdapter

    dd_name = tokens[0] if tokens else (cfg.data_domains[0].name if cfg.data_domains else "")
    dd_cfg = next((d for d in cfg.data_domains if d.name == dd_name), None)
    if dd_cfg is None:
        raise ValueError(f"Configured Data Domain '{dd_name}' not found.")
    dd_ssh = DataDomainSshAdapter(dd_cfg)
    remote_cmd = spec.binary
    if spec.command_id == "dd-mtree-compression" and len(tokens) > 1:
        remote_cmd = f"mtree show compression {tokens[1]}"
    elif spec.command_id == "dd-mtree-rl-show" and len(tokens) > 1:
        remote_cmd = f"mtree retention-lock status mtree {tokens[1]}"
    elif spec.command_id == "dd-snapshot-list" and len(tokens) > 1:
        remote_cmd = f"snapshot list mtree {tokens[1]}"
    elif spec.command_id == "dd-snapshot-expire":
        if len(tokens) < 3:
            raise ValueError("Usage: <dd_name> <snapshot_name> <mtree_path>")
        remote_cmd = f"snapshot expire {tokens[1]} mtree {tokens[2]}"
    elif spec.command_id == "dd-mtree-rl-set":
        if len(tokens) < 4 or tokens[1].lower() not in ("min", "max"):
            raise ValueError("Usage: <dd_name> min|max <days> <mtree_path>")
        bound_kw = "min-retention-period" if tokens[1].lower() == "min" else "max-retention-period"
        remote_cmd = f"mtree retention-lock set {bound_kw} {int(float(tokens[2]))}day mtree {tokens[3]}"
    elif spec.command_id == "dd-mtree-rl-revert":
        if len(tokens) < 2:
            raise ValueError("Usage: <dd_name> <mtree_path>")
        remote_cmd = f"mtree retention-lock revert {tokens[1]}"
    out = dd_ssh._run_ssh(remote_cmd)
    elapsed_ms = round((time.monotonic() - t0) * 1000.0, 2)
    return {
        "command_id": spec.command_id,
        "executed_command": f"ssh {dd_cfg.name} '{remote_cmd}'",
        "target_system": "datadomain",
        "min_role": spec.min_role,
        "read_only": spec.read_only,
        "mock_mode": False,
        "exit_code": 0,
        "ok": True,
        "duration_ms": elapsed_ms,
        "output": out,
    }
