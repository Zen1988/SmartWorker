"""Dell EMC Data Domain SSH CLI adapter (`df`, `filesys clean status`, `mtree list`).

Works even when Data Domain web/REST (port 3009) is disabled or firewalled.
Standalone parser functions are exposed for direct unit testing.
"""

from __future__ import annotations

import re
import subprocess
from datetime import datetime, timezone

from smartworker.adapters.base import AdapterError, DataDomainAdapter
from smartworker.config import DataDomainNodeConfig
from smartworker.models import DataDomainStatus, MTreeTelemetry


def parse_dd_duration_days(text: str | None) -> float | None:
    """Parse DDOS retention duration strings ('12 hours', '14 days', '1 year', '30d', '720h') into days."""
    if not text:
        return None
    raw = text.strip().lower()
    if raw in ("none", "n/a", "-", "disabled", "not set"):
        return None
    m = re.search(
        r"(?P<val>\d+(?:\.\d+)?)\s*(?P<unit>years?|yrs?|y|months?|mos?|weeks?|wks?|w|days?|d|hours?|hrs?|h|minutes?|mins?|m)\b",
        raw,
    )
    if not m:
        # Bare numeric value assumed to be days
        num_m = re.match(r"^\d+(?:\.\d+)?$", raw)
        return float(num_m.group(0)) if num_m else None
    val = float(m.group("val"))
    unit = m.group("unit")
    if unit.startswith("y"):
        return val * 365.0
    if unit.startswith("mo"):
        return val * 30.0
    if unit.startswith("w"):
        return val * 7.0
    if unit.startswith("d"):
        return val
    if unit.startswith("h"):
        return val / 24.0
    if unit.startswith("m"):
        return val / 1440.0
    return None


def parse_dd_mtree_compression(text: str) -> dict[str, float | None]:
    """Parse `mtree show compression <path>` output.

    Example DDOS output:
      Total:
        Pre-Comp (GiB): 30000.0
        Post-Comp (GiB): 1000.0
        Global-Comp Factor: 15.0x
        Local-Comp Factor: 2.0x
        Total-Comp Factor: 30.0x

    Or tabular row format:
      /data/col1/nw_dd01_web  30000.0  1000.0  15.0x  2.0x  30.0x
    """
    pre_comp: float | None = None
    post_comp: float | None = None
    g_comp: float | None = None
    l_comp: float | None = None
    t_comp: float | None = None

    m_pre = re.search(r"pre-comp[^0-9]*([0-9.,]+)", text, re.IGNORECASE)
    m_post = re.search(r"post-comp[^0-9]*([0-9.,]+)", text, re.IGNORECASE)
    m_g = re.search(r"global-comp[^0-9]*([0-9.,]+)\s*x?", text, re.IGNORECASE)
    m_l = re.search(r"local-comp[^0-9]*([0-9.,]+)\s*x?", text, re.IGNORECASE)
    m_t = re.search(r"total-comp[^0-9]*([0-9.,]+)\s*x?", text, re.IGNORECASE)

    if m_pre:
        pre_comp = float(m_pre.group(1).replace(",", ""))
    if m_post:
        post_comp = float(m_post.group(1).replace(",", ""))
    if m_g:
        g_comp = float(m_g.group(1).replace(",", ""))
    if m_l:
        l_comp = float(m_l.group(1).replace(",", ""))
    if m_t:
        t_comp = float(m_t.group(1).replace(",", ""))

    # Fallback tabular parser if key-value labels weren't matched
    if pre_comp is None or t_comp is None:
        row_re = re.compile(
            r"^(?:/data/col1/\S+|Last\s+\d+\s+days|Total)\s+"
            r"(?P<pre>[0-9.,]+)\s+(?P<post>[0-9.,]+)\s+"
            r"(?P<g>[0-9.,]+)x\s+(?P<l>[0-9.,]+)x\s+(?P<t>[0-9.,]+)x",
            re.IGNORECASE,
        )
        for line in text.splitlines():
            rm = row_re.match(line.strip())
            if rm:
                pre_comp = float(rm.group("pre").replace(",", ""))
                post_comp = float(rm.group("post").replace(",", ""))
                g_comp = float(rm.group("g").replace(",", ""))
                l_comp = float(rm.group("l").replace(",", ""))
                t_comp = float(rm.group("t").replace(",", ""))
                break

    if t_comp is None and pre_comp and post_comp and post_comp > 0:
        t_comp = pre_comp / post_comp

    return {
        "pre_comp_gib": pre_comp,
        "post_comp_gib": post_comp,
        "global_comp_factor": g_comp,
        "local_comp_factor": l_comp,
        "total_comp_ratio": t_comp,
    }


def parse_dd_mtree_retention_lock(text: str) -> dict[str, object]:
    """Parse `mtree retention-lock status mtree <path>` and `mtree retention-lock show ...` output."""
    lower = text.lower()
    mode = "disabled"
    if "compliance" in lower:
        mode = "compliance"
    elif "governance" in lower:
        mode = "governance"

    enabled = mode != "disabled" and ("enabled" in lower or "status: enabled" in lower or "mode:" in lower)
    if re.search(r"status\s*:\s*disabled", lower) or "not enabled" in lower:
        enabled = False
        mode = "disabled"

    min_days: float | None = None
    max_days: float | None = None
    default_days: float | None = None
    auto_lock = False

    m_min = re.search(r"min(?:imum)?[- ]retention[- ]period\s*[:=]\s*([^\n]+)", text, re.IGNORECASE)
    if m_min:
        min_days = parse_dd_duration_days(m_min.group(1))
    m_max = re.search(r"max(?:imum)?[- ]retention[- ]period\s*[:=]\s*([^\n]+)", text, re.IGNORECASE)
    if m_max:
        max_days = parse_dd_duration_days(m_max.group(1))
    m_def = re.search(r"(?:automatic|default)[- ]retention[- ]period\s*[:=]\s*([^\n]+)", text, re.IGNORECASE)
    if m_def:
        default_days = parse_dd_duration_days(m_def.group(1))
    if re.search(r"automatic[- ]retention[- ]lock\s*[:=]\s*enabled", lower):
        auto_lock = True

    return {
        "retention_lock_enabled": enabled,
        "retention_lock_mode": mode,
        "min_retention_days": min_days,
        "max_retention_days": max_days,
        "dd_default_retention_days": default_days,
        "automatic_retention_lock": auto_lock,
    }


def parse_dd_mtree_snapshots(text: str) -> list[str]:
    """Parse `snapshot list mtree <path>` output and return stale/expired snapshot names."""
    stale: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("-") or line.lower().startswith("snapshot"):
            continue
        parts = line.split()
        if not parts:
            continue
        lower = line.lower()
        if "expired" in lower or "stale" in lower or "deleted" in lower:
            stale.append(parts[0])
    return stale


def parse_dd_df_output(text: str) -> tuple[float, float, float]:
    """Parse Active Tier row from Data Domain `df` output.

    Example DD `df` output:
      Resource           Size GiB    Used GiB   Avail GiB   Use%   Cleanable GiB*
      ----------------   --------   ---------   ---------   ----   --------------
      /data: pre-comp           -   412500.0           -      -                -
      /data: post-comp   100000.0    86500.0     13500.0    86%           2100.0
      /ddvar                 49.2       12.1        34.6    26%                -

    Returns: (total_gib, used_gib, cleanable_gib)
    """
    pattern = re.compile(
        r"/data:\s*post-comp\s+(?P<total>[0-9.,]+)\s+(?P<used>[0-9.,]+)\s+"
        r"(?P<avail>[0-9.,]+)\s+\d+%\s+(?P<cleanable>[0-9.,]+|-)",
        re.IGNORECASE,
    )
    for line in text.splitlines():
        m = pattern.search(line)
        if m:
            total = float(m.group("total").replace(",", ""))
            used = float(m.group("used").replace(",", ""))
            clean_raw = m.group("cleanable").replace(",", "")
            cleanable = 0.0 if clean_raw == "-" else float(clean_raw)
            return total, used, cleanable
    raise AdapterError("Unable to locate '/data: post-comp' line in Data Domain `df` output")


def parse_dd_clean_status(text: str) -> tuple[bool, datetime | None]:
    """Parse `filesys clean status` output.

    Returns: (is_running, last_clean_completed_at)
    """
    lower = text.lower()
    is_running = "cleaning" in lower and ("in progress" in lower or "phase" in lower and "finished" not in lower)

    # Example: "Cleaning finished at 2026/12/10 09:42:11."
    m = re.search(
        r"finished\s+at\s+(\d{4}/\d{2}/\d{2}\s+\d{2}:\d{2}:\d{2})",
        text,
        re.IGNORECASE,
    )
    last_clean: datetime | None = None
    if m:
        try:
            last_clean = datetime.strptime(m.group(1), "%Y/%m/%d %H:%M:%S").replace(tzinfo=timezone.utc)
        except ValueError:
            last_clean = None
    return is_running, last_clean


def parse_dd_mtree_list(text: str) -> dict[str, float]:
    """Parse `mtree list` output into {mtree_name: pre_comp_gib}."""
    result: dict[str, float] = {}
    pattern = re.compile(r"^(?P<name>/data/col1/\S+)\s+(?P<gib>[0-9.,]+)\s+", re.IGNORECASE)
    for line in text.splitlines():
        m = pattern.match(line.strip())
        if m:
            result[m.group("name")] = float(m.group("gib").replace(",", ""))
    return result


def parse_dd_cloud_df_output(text: str) -> tuple[bool, float, float, str | None]:
    """Parse Cloud Tier section from Data Domain `df` output (if Cloud Tier is configured).

    Example:
      Cloud Tier:
      Resource           Size GiB    Used GiB   Avail GiB   Use%
      ----------------   --------   ---------   ---------   ----
      cloud-unit-s3      200000.0     80000.0    120000.0    40%
      /data: post-comp   200000.0     80000.0    120000.0    40%

    Returns: (enabled, total_gib, used_gib, unit_name)
    """
    in_cloud = False
    unit_name: str | None = None
    row_pattern = re.compile(
        r"^(?P<res>\S+(?:\s+post-comp)?)\s+(?P<total>[0-9.,]+)\s+(?P<used>[0-9.,]+)\s+(?P<avail>[0-9.,]+)\s+\d+%",
        re.IGNORECASE,
    )
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if line.lower().startswith("cloud tier"):
            in_cloud = True
            continue
        if not in_cloud:
            continue
        if not line or line.startswith("-") or line.lower().startswith("resource"):
            continue
        m = row_pattern.match(line)
        if m:
            res = m.group("res")
            total = float(m.group("total").replace(",", ""))
            used = float(m.group("used").replace(",", ""))
            if not res.lower().startswith("/data"):
                unit_name = res
            return True, total, used, unit_name or "cloud-tier"
    return False, 0.0, 0.0, None


def parse_dd_data_movement_status(text: str) -> bool:
    """Return True if `data-movement status` indicates movement is currently running."""
    lower = text.lower()
    return "running" in lower or "in progress" in lower


class DataDomainSshAdapter(DataDomainAdapter):
    """Queries Data Domain over SSH using standard DDOS CLI commands."""

    backend_name = "ssh"

    def __init__(self, cfg: DataDomainNodeConfig) -> None:
        self.cfg = cfg

    def _run_ssh(self, remote_cmd: str) -> str:
        cmd = [
            "ssh",
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={self.cfg.timeout_sec}",
        ]
        if self.cfg.ssh_key_path:
            cmd.extend(["-i", self.cfg.ssh_key_path])
        cmd.extend([f"{self.cfg.ssh_user}@{self.cfg.host}", remote_cmd])
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self.cfg.timeout_sec,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise AdapterError(f"Data Domain SSH '{remote_cmd}' failed for {self.cfg.name}: {exc}") from exc
        if proc.returncode != 0:
            raise AdapterError(
                f"Data Domain SSH '{remote_cmd}' exited {proc.returncode}: {proc.stderr.strip() or proc.stdout.strip()}"
            )
        return proc.stdout

    def list_mtree_telemetry(self) -> list[MTreeTelemetry]:
        """Collect per-MTree compression, retention-lock (immutability), and snapshot telemetry via SSH."""
        mtree_usage: dict[str, float] = {}
        try:
            mtree_usage = parse_dd_mtree_list(self._run_ssh("mtree list"))
        except AdapterError:
            return []

        telemetry: list[MTreeTelemetry] = []
        for mtree_path, pre_gib in mtree_usage.items():
            comp: dict[str, float | None] = {}
            try:
                comp = parse_dd_mtree_compression(self._run_ssh(f"mtree show compression {mtree_path}"))
            except AdapterError:
                comp = {}

            rl: dict[str, object] = {}
            try:
                rl_out = self._run_ssh(
                    f"mtree retention-lock status mtree {mtree_path} && "
                    f"mtree retention-lock show min-retention-period mtree {mtree_path} && "
                    f"mtree retention-lock show max-retention-period mtree {mtree_path}"
                )
                rl = parse_dd_mtree_retention_lock(rl_out)
            except AdapterError:
                rl = {}

            stale_snaps: list[str] = []
            try:
                stale_snaps = parse_dd_mtree_snapshots(self._run_ssh(f"snapshot list mtree {mtree_path}"))
            except AdapterError:
                stale_snaps = []

            pre_val = float(comp.get("pre_comp_gib") or pre_gib or 0.0)
            post_val = float(comp.get("post_comp_gib") or 0.0)
            telemetry.append(
                MTreeTelemetry(
                    dd_name=self.cfg.name,
                    mtree_path=mtree_path,
                    pre_comp_gib=pre_val,
                    post_comp_gib=post_val,
                    global_comp_factor=comp.get("global_comp_factor"),
                    local_comp_factor=comp.get("local_comp_factor"),
                    total_comp_ratio=comp.get("total_comp_ratio"),
                    retention_lock_enabled=bool(rl.get("retention_lock_enabled", False)),
                    retention_lock_mode=str(rl.get("retention_lock_mode", "disabled")),
                    min_retention_days=rl.get("min_retention_days"),  # type: ignore[arg-type]
                    max_retention_days=rl.get("max_retention_days"),  # type: ignore[arg-type]
                    dd_default_retention_days=rl.get("dd_default_retention_days"),  # type: ignore[arg-type]
                    automatic_retention_lock=bool(rl.get("automatic_retention_lock", False)),
                    stale_snapshots=stale_snaps,
                )
            )
        return telemetry

    def get_status(self) -> DataDomainStatus:
        df_out = self._run_ssh("df")
        total_gib, used_gib, cleanable_gib = parse_dd_df_output(df_out)
        cloud_enabled, cloud_total_gib, cloud_used_gib, cloud_unit = parse_dd_cloud_df_output(df_out)

        clean_running = False
        last_clean_at: datetime | None = None
        try:
            clean_out = self._run_ssh("filesys clean status")
            clean_running, last_clean_at = parse_dd_clean_status(clean_out)
        except AdapterError:
            pass

        dm_running = False
        if cloud_enabled:
            try:
                dm_out = self._run_ssh("data-movement status")
                dm_running = parse_dd_data_movement_status(dm_out)
            except AdapterError:
                pass

        mtree_usage: dict[str, float] = {}
        try:
            mtree_out = self._run_ssh("mtree list")
            mtree_usage = parse_dd_mtree_list(mtree_out)
        except AdapterError:
            pass

        status = "healthy"
        try:
            fs_out = self._run_ssh("filesys status").lower()
            if "read-only" in fs_out or "read only" in fs_out:
                status = "read_only"
            elif "disabled" in fs_out or "down" in fs_out:
                status = "offline"
        except AdapterError:
            pass

        return DataDomainStatus(
            name=self.cfg.name,
            total_gib=total_gib,
            used_gib=used_gib,
            cleanable_gib=cleanable_gib,
            status=status,
            last_clean_at=last_clean_at,
            clean_running=clean_running,
            mtree_usage_gib=mtree_usage,
            source_backend="ssh",
            cloud_tier_enabled=cloud_enabled,
            cloud_total_gib=cloud_total_gib,
            cloud_used_gib=cloud_used_gib,
            cloud_unit_name=cloud_unit,
            data_movement_running=dm_running,
        )

    def start_filesys_clean(self) -> tuple[bool, str]:
        self._run_ssh("filesys clean start")
        return True, f"DD SSH `filesys clean start` triggered on {self.cfg.name}"

    def start_data_movement(self, mtrees: list[str] | None = None) -> tuple[bool, str]:
        if mtrees and len(mtrees) == 1:
            self._run_ssh(f"data-movement start mtree {mtrees[0]}")
            return True, f"DD SSH `data-movement start mtree {mtrees[0]}` triggered on {self.cfg.name}"
        self._run_ssh("data-movement start")
        return True, f"DD SSH `data-movement start` triggered on {self.cfg.name}"

    def set_mtree_retention_lock_bounds(
        self,
        mtree_path: str,
        min_days: int | None = None,
        max_days: int | None = None,
    ) -> tuple[bool, str]:
        actions: list[str] = []
        if min_days is not None:
            self._run_ssh(f"mtree retention-lock set min-retention-period {int(min_days)}day mtree {mtree_path}")
            actions.append(f"min-retention-period={int(min_days)}d")
        if max_days is not None:
            self._run_ssh(f"mtree retention-lock set max-retention-period {int(max_days)}day mtree {mtree_path}")
            actions.append(f"max-retention-period={int(max_days)}d")
        return True, f"DD SSH updated retention-lock on {self.cfg.name}:{mtree_path} ({', '.join(actions)})"

    def revert_governance_retention_lock(
        self,
        mtree_path: str,
        paths: list[str] | None = None,
    ) -> tuple[bool, str]:
        if paths:
            for p in paths:
                self._run_ssh(f"mtree retention-lock revert {p}")
            return True, f"DD SSH reverted Governance retention-lock on {len(paths)} path(s) in {mtree_path}"
        self._run_ssh(f"mtree retention-lock revert {mtree_path}")
        return True, f"DD SSH reverted Governance retention-lock on expired files in {self.cfg.name}:{mtree_path}"

    def expire_mtree_snapshots(
        self,
        mtree_path: str,
        snapshot_names: list[str],
    ) -> tuple[bool, str]:
        for snap in snapshot_names:
            self._run_ssh(f"snapshot expire {snap} mtree {mtree_path}")
        return True, f"DD SSH expired {len(snapshot_names)} snapshot(s) on {self.cfg.name}:{mtree_path}"
