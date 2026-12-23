"""IETF RFC 5424 Syslog Emitter (UDP RFC 5426 / TCP RFC 6587 / TLS RFC 5425).

Toggleable on/off via `[syslog]` config or live REST API (`PUT /api/v1/syslog/config`).
Formats strict RFC 5424 messages with Structured Data (`[smartworker@<PEN> key="val"]`):
  `<PRI>1 YYYY-MM-DDTHH:MM:SS.ffffffZ HOSTNAME APP-NAME PROCID MSGID STRUCTURED-DATA MSG`
"""

from __future__ import annotations

import os
import socket
import ssl
from datetime import datetime, timezone
from typing import Any

from smartworker.config import SyslogConfig
from smartworker.models import RunReport

# RFC 5424 Table 2 — Syslog Message Severities
SYSLOG_SEVERITY: dict[str, int] = {
    "emerg": 0,
    "alert": 1,
    "crit": 2,
    "critical": 2,
    "err": 3,
    "error": 3,
    "warn": 4,
    "warning": 4,
    "notice": 5,
    "info": 6,
    "ok": 6,
    "debug": 7,
}


def _escape_sd_param_value(val: Any) -> str:
    """Escape RFC 5424 Section 6.3.3 PARAM-VALUE characters: '\\', '\"', ']'."""
    s = str(val if val is not None else "")
    s = s.replace("\\", "\\\\").replace('"', '\\"').replace("]", "\\]")
    return s.replace("\n", " ").replace("\r", " ")


def _sanitize_sd_name(name: str) -> str:
    """RFC 5424 SD-NAME allows printable US-ASCII except '=', ' ', ']', '\"' (max 32 chars)."""
    clean = "".join(ch for ch in name if 33 <= ord(ch) <= 126 and ch not in ('=', ' ', ']', '"'))
    return (clean or "param")[:32]


def format_rfc5424_message(
    message: str,
    severity: str = "info",
    msgid: str = "SMARTWORKER",
    structured_data: dict[str, Any] | None = None,
    facility: int = 16,
    app_name: str = "smartworker",
    hostname: str | None = None,
    procid: str | int | None = None,
    enterprise_id: int = 49152,
    timestamp: datetime | None = None,
) -> str:
    """Format a strict IETF RFC 5424 syslog message string."""
    sev_num = SYSLOG_SEVERITY.get(severity.strip().lower(), 6)
    fac_num = max(0, min(23, int(facility)))
    pri = fac_num * 8 + sev_num

    ts = timestamp or datetime.now(timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    ts_str = ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    host = (hostname or socket.gethostname() or "-").split()[0][:255]
    app = (app_name or "smartworker").split()[0][:48]
    pid = str(procid if procid is not None else os.getpid())[:128]
    mid = (msgid or "-").split()[0][:32]

    if structured_data:
        params = " ".join(
            f'{_sanitize_sd_name(k)}="{_escape_sd_param_value(v)}"'
            for k, v in structured_data.items()
            if v is not None and v != ""
        )
        sd_str = f"[smartworker@{enterprise_id} {params}]" if params else "-"
    else:
        sd_str = "-"

    clean_msg = (message or "").replace("\r", " ").replace("\n", " ").strip()
    return f"<{pri}>1 {ts_str} {host} {app} {pid} {mid} {sd_str} {clean_msg}"


class SyslogEmitter:
    """Sends RFC 5424 syslog events over UDP, TCP (RFC 6587), or TLS (RFC 5425)."""

    def __init__(self, cfg: SyslogConfig) -> None:
        self.cfg = cfg

    def _passes_severity(self, severity: str) -> bool:
        sev_num = SYSLOG_SEVERITY.get(severity.strip().lower(), 6)
        min_num = SYSLOG_SEVERITY.get(self.cfg.min_severity.strip().lower(), 6)
        # Lower numeric value = higher severity in RFC 5424 (0=emerg .. 7=debug)
        return sev_num <= min_num

    def send_raw(self, rfc5424_msg: str, timeout_sec: float = 5.0) -> tuple[bool, str]:
        """Transmit an already-formatted RFC 5424 message over configured transport."""
        payload = rfc5424_msg.encode("utf-8")
        proto = (self.cfg.protocol or "udp").strip().lower()

        try:
            if proto == "udp":
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                    sock.settimeout(timeout_sec)
                    sock.sendto(payload, (self.cfg.host, int(self.cfg.port)))
                return True, f"Sent RFC 5424 UDP packet ({len(payload)}B) to {self.cfg.host}:{self.cfg.port}"

            # RFC 6587 framing for TCP/TLS
            if (self.cfg.tcp_framing or "octet").lower() == "octet":
                framed = f"{len(payload)} ".encode("ascii") + payload
            else:
                framed = payload + b"\n"

            with socket.create_connection((self.cfg.host, int(self.cfg.port)), timeout=timeout_sec) as raw_sock:
                if proto == "tls":
                    ctx = ssl.create_default_context()
                    if not self.cfg.verify_ssl:
                        ctx.check_hostname = False
                        ctx.verify_mode = ssl.CERT_NONE
                    with ctx.wrap_socket(raw_sock, server_hostname=self.cfg.host) as tls_sock:
                        tls_sock.sendall(framed)
                    return True, f"Sent RFC 5424/5425 TLS frame ({len(framed)}B) to {self.cfg.host}:{self.cfg.port}"
                raw_sock.sendall(framed)
                return True, f"Sent RFC 5424/6587 TCP frame ({len(framed)}B) to {self.cfg.host}:{self.cfg.port}"
        except Exception as exc:
            return False, f"Syslog {proto.upper()} send to {self.cfg.host}:{self.cfg.port} failed: {exc}"

    def emit(
        self,
        message: str,
        severity: str = "info",
        msgid: str = "SMARTWORKER",
        structured_data: dict[str, Any] | None = None,
        dry_run: bool = False,
        force: bool = False,
    ) -> dict[str, Any]:
        """Format and optionally send one RFC 5424 syslog message."""
        formatted = format_rfc5424_message(
            message=message,
            severity=severity,
            msgid=msgid,
            structured_data=structured_data,
            facility=self.cfg.facility,
            app_name=self.cfg.app_name,
            enterprise_id=self.cfg.enterprise_id,
        )
        if not force and not self.cfg.enabled:
            return {
                "emitted": False,
                "ok": True,
                "reason": "Syslog disabled (`syslog.enabled = false`).",
                "rfc5424_message": formatted,
            }
        if not force and not self._passes_severity(severity):
            return {
                "emitted": False,
                "ok": True,
                "reason": f"Severity '{severity}' below min_severity '{self.cfg.min_severity}'.",
                "rfc5424_message": formatted,
            }
        if dry_run:
            return {
                "emitted": False,
                "ok": True,
                "reason": f"[DRY-RUN] RFC 5424 message ready for {self.cfg.protocol.upper()} {self.cfg.host}:{self.cfg.port}",
                "rfc5424_message": formatted,
            }
        ok, detail = self.send_raw(formatted)
        return {
            "emitted": ok,
            "ok": ok,
            "reason": detail,
            "rfc5424_message": formatted,
        }

    def emit_run_report(
        self,
        report: RunReport,
        instance_id: str = "nw-prod-1",
        dry_run: bool = False,
    ) -> list[dict[str, Any]]:
        """Emit RFC 5424 syslog events for backup verifications, incidents, conflicts, and retention gaps."""
        if not self.cfg.enabled and not dry_run:
            return []

        events: list[dict[str, Any]] = []
        for v in report.backup_verifications:
            sev = "critical" if v.verdict == "CONFIRMED_ISSUE" else ("warning" if v.severity == "WARNING" else "info")
            events.append(
                self.emit(
                    message=v.summary,
                    severity=sev,
                    msgid="BACKUP_VERIFY",
                    structured_data={
                        "instance": instance_id,
                        "run_id": report.run_id,
                        "client": v.client,
                        "policy": v.policy_name,
                        "nw_status": v.nw_reported_status,
                        "verdict": v.verdict,
                        "file_count": v.file_count,
                        "total_bytes": v.total_file_bytes,
                    },
                    dry_run=dry_run,
                )
            )

        for inc in report.incidents:
            events.append(
                self.emit(
                    message=f"{inc.title}: {inc.summary}",
                    severity="critical" if inc.severity == "CRITICAL" else "warning",
                    msgid="INCIDENT",
                    structured_data={
                        "instance": instance_id,
                        "code": inc.incident_code,
                        "action": inc.recommended_action,
                        "restart_nw": str(inc.suggest_networker_restart).lower(),
                    },
                    dry_run=dry_run,
                )
            )

        for g in report.schedule_gaps:
            events.append(
                self.emit(
                    message=f"{g.title}: {g.recommendation}",
                    severity="error" if g.severity == "CRITICAL" else "warning",
                    msgid="RETENTION_GAP",
                    structured_data={
                        "instance": instance_id,
                        "client": g.client,
                        "gap_type": g.gap_type,
                        "current_days": g.current_retention_days,
                        "recommended_days": g.recommended_retention_days,
                    },
                    dry_run=dry_run,
                )
            )

        for ca in report.compression_anomalies:
            events.append(
                self.emit(
                    message=ca.summary,
                    severity="critical" if ca.severity == "CRITICAL" else "warning",
                    msgid="COMP_ANOMALY",
                    structured_data={
                        "instance": instance_id,
                        "anomaly_id": ca.anomaly_id,
                        "dd": ca.dd_name,
                        "mtree": ca.mtree_path,
                        "issue_code": ca.issue_code,
                        "actual_ratio": f"{ca.actual_comp_ratio:.2f}x",
                        "peer_median": f"{ca.peer_median_comp_ratio:.1f}x",
                        "immutable": str(ca.immutability_enabled).lower(),
                    },
                    dry_run=dry_run,
                )
            )

        for f in report.immutability_findings:
            events.append(
                self.emit(
                    message=f.summary,
                    severity="critical" if f.severity == "CRITICAL" else "warning",
                    msgid="IMMUTABILITY_AUDIT",
                    structured_data={
                        "instance": instance_id,
                        "finding_id": f.finding_id,
                        "dd": f.dd_name,
                        "mtree": f.mtree_path,
                        "category": f.category,
                        "issue_code": f.issue_code,
                        "mode": f.retention_lock_mode,
                        "nw_days": f.nw_retention_days,
                        "action": f.resolution_action,
                    },
                    dry_run=dry_run,
                )
            )

        return events
