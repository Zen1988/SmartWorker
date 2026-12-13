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
from smartworker.models import DataDomainStatus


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

    def get_status(self) -> DataDomainStatus:
        df_out = self._run_ssh("df")
        total_gib, used_gib, cleanable_gib = parse_dd_df_output(df_out)

        clean_running = False
        last_clean_at: datetime | None = None
        try:
            clean_out = self._run_ssh("filesys clean status")
            clean_running, last_clean_at = parse_dd_clean_status(clean_out)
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
        )
