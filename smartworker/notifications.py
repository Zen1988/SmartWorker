"""Genuine Backup Failure Email Alerter & Daily Digest Notifier.

Sends clean, low-noise email alerts to NetWorker admins / schedule watchers:
  - Strictly separates GENUINE backup failures from FALSE_POSITIVE_SCHEDULE_CONFLICT noise
    (so admins are not woken up by overlapping-schedule false alarms).
  - Supports daily-once digest deduplication so SmartWorker emails once per day on schedule
    unless explicitly forced.
  - Pure Python stdlib (`smtplib` + `email.message.EmailMessage`) with STARTTLS, SSL,
    optional SMTP auth (from env or encrypted vault), and dry-run HTML/text preview.
"""

from __future__ import annotations

import smtplib
import ssl
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.message import EmailMessage
from typing import Any

from smartworker.config import AlertConfig
from smartworker.models import RunReport


# Decisions representing genuine backup failures needing operator attention
GENUINE_FAILURE_DECISIONS: set[str] = {
    "BLOCK_CREDENTIAL",
    "BLOCK_CAPACITY",
    "BLOCK_CONFIG",
    "BLOCK_DD_READONLY",
    "ALERT_UNKNOWN",
    "SKIP_MAX_RETRIES",
}


@dataclass(slots=True)
class AlertEvaluation:
    """Result of evaluating a RunReport for genuine backup failure email notification."""

    should_send: bool
    reason: str
    subject: str
    recipients: list[str]
    genuine_failures_count: int
    suppressed_false_positives_count: int
    critical_incidents_count: int
    critical_schedule_gaps_count: int
    text_body: str
    html_body: str
    sent: bool = False
    send_ok: bool | None = None
    send_message: str = ""
    genuine_failures: list[dict[str, Any]] = field(default_factory=list)


def _extract_genuine_failures(report: RunReport, cfg: AlertConfig) -> tuple[list[dict[str, Any]], int]:
    """Filter RunReport.retry_decisions into genuine failures vs suppressed false positives."""
    genuine: list[dict[str, Any]] = []
    suppressed_fp = 0

    for d in report.retry_decisions:
        if d.decision == "FALSE_POSITIVE_SCHEDULE_CONFLICT":
            suppressed_fp += 1
            if not cfg.suppress_false_positives:
                genuine.append(
                    {
                        "job_id": d.job_id,
                        "tree_id": d.tree_id,
                        "client": d.client,
                        "decision": d.decision,
                        "category": d.category,
                        "reason": d.reason,
                    }
                )
            continue

        # Genuine failures: hard blocks, unknown errors, retry-cap exhaustion, or failed retry execution
        is_failed_retry = d.decision == "RETRY" and d.executed and d.execution_ok is False
        if d.decision in GENUINE_FAILURE_DECISIONS or is_failed_retry:
            genuine.append(
                {
                    "job_id": d.job_id,
                    "tree_id": d.tree_id,
                    "client": d.client,
                    "decision": d.decision,
                    "category": d.category,
                    "reason": d.reason,
                }
            )

    # Also include CONFIRMED_ISSUE from 4-quadrant file-size/timestamp verification
    seen_ids = {g["job_id"] for g in genuine}
    for v in report.backup_verifications:
        if v.verdict == "CONFIRMED_ISSUE" and v.job_id not in seen_ids:
            genuine.append(
                {
                    "job_id": v.job_id,
                    "tree_id": f"{v.policy_name}/{v.workflow_name}",
                    "client": v.client,
                    "decision": "CONFIRMED_ISSUE",
                    "category": "file_verification",
                    "reason": v.summary,
                }
            )
            seen_ids.add(v.job_id)

    return genuine, suppressed_fp


def build_alert_evaluation(
    report: RunReport,
    cfg: AlertConfig,
    instance_id: str = "nw-prod-1",
    already_sent_today: bool = False,
    force: bool = False,
) -> AlertEvaluation:
    """Evaluate a RunReport and render plain-text + HTML email bodies for genuine failures."""
    genuine, suppressed_fp = _extract_genuine_failures(report, cfg)
    verify_warnings = [v for v in report.backup_verifications if v.severity == "WARNING"]
    crit_incidents = [i for i in report.incidents if i.severity == "CRITICAL"] if cfg.include_critical_incidents else []
    crit_gaps = [g for g in report.schedule_gaps if g.severity == "CRITICAL"] if cfg.include_critical_schedule_gaps else []

    total_alerts = len(genuine) + len(crit_incidents) + len(crit_gaps)
    status_tag = "ACTION REQUIRED" if total_alerts > 0 else "ALL CLEAR"
    subject = (
        f"{cfg.subject_prefix} [{instance_id}] {status_tag}: "
        f"{len(genuine)} genuine backup fail(s), {len(crit_incidents)} critical incident(s), "
        f"{len(crit_gaps)} retention gap(s)"
    )

    # Plain-text body
    tlines: list[str] = [
        f"SmartWorker Daily Backup Health Alert — Instance: {instance_id}",
        f"Run ID: {report.run_id} | Mode: {report.mode} | Time: {report.started_at.isoformat()}",
        "-" * 76,
        f"Genuine Backup Failures : {len(genuine)}",
        f"File Verification Warnings (Inspect, not confirmed outage): {len(verify_warnings)}",
        f"Suppressed False-Positives (Schedule Conflicts): {suppressed_fp}",
        f"Critical Incidents      : {len(crit_incidents)}",
        f"Critical Retention/Coverage Gaps: {len(crit_gaps)}",
        "",
    ]

    if genuine:
        tlines.append("1) GENUINE BACKUP FAILURES (Requires Admin Attention):")
        for f in genuine:
            tlines.append(f"  - [{f['decision']}] {f['client']} | {f['tree_id']} (job={f['job_id']})")
            tlines.append(f"      Reason: {f['reason']}")
        tlines.append("")

    if verify_warnings:
        tlines.append("1b) BACKUP FILE-SIZE VERIFICATION WARNINGS (Advisory — Review File Completeness):")
        for vw in verify_warnings:
            tlines.append(
                f"  - [{vw.verdict}] {vw.client}:{vw.saveset_name} (NW={vw.nw_reported_status}, "
                f"files={vw.nonzero_file_count}/{vw.file_count}, bytes={vw.total_file_bytes})"
            )
            tlines.append(f"      Detail: {vw.summary}")
        tlines.append("")

    if crit_incidents:
        tlines.append("2) CRITICAL INFRASTRUCTURE INCIDENTS:")
        for inc in crit_incidents:
            tlines.append(f"  - [{inc.incident_code}] {inc.title}")
            tlines.append(f"      Action: {inc.recommended_action} — {inc.summary}")
        tlines.append("")

    if crit_gaps:
        tlines.append("3) CRITICAL RETENTION / COVERAGE GAPS (>= 2 Full Backups Rule):")
        for g in crit_gaps:
            tlines.append(f"  - [{g.gap_type}] {g.client} ({g.workflow_id}): {g.title}")
            tlines.append(f"      Fix: {g.recommendation}")
        tlines.append("")

    if suppressed_fp > 0:
        tlines.append(
            f"Note: {suppressed_fp} false-positive failure(s) caused by overlapping NetWorker schedules "
            "were automatically suppressed from this alert. Open SmartWorker -> Schedule Audit to apply 1-click merges."
        )

    text_body = "\n".join(tlines)

    # Clean HTML email body
    def _h(val: Any) -> str:
        return (
            str(val or "")
            .replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
        )

    fail_rows = "".join(
        f"<tr><td style='padding:6px;border-bottom:1px solid #e2e8f0;font-family:monospace;color:#b91c1c;font-weight:700;'>{_h(f['decision'])}</td>"
        f"<td style='padding:6px;border-bottom:1px solid #e2e8f0;font-family:monospace;'>{_h(f['client'])}<br><small>{_h(f['tree_id'])}</small></td>"
        f"<td style='padding:6px;border-bottom:1px solid #e2e8f0;'>{_h(f['reason'])}</td></tr>"
        for f in genuine
    )
    warn_rows = "".join(
        f"<tr><td style='padding:6px;border-bottom:1px solid #e2e8f0;font-family:monospace;color:#b45309;font-weight:700;'>{_h(vw.verdict)}</td>"
        f"<td style='padding:6px;border-bottom:1px solid #e2e8f0;font-family:monospace;'>{_h(vw.client)}:{_h(vw.saveset_name)}</td>"
        f"<td style='padding:6px;border-bottom:1px solid #e2e8f0;'>{_h(vw.summary)}</td></tr>"
        for vw in verify_warnings
    )
    gap_rows = "".join(
        f"<tr><td style='padding:6px;border-bottom:1px solid #e2e8f0;font-family:monospace;color:#b91c1c;font-weight:700;'>{_h(g.gap_type)}</td>"
        f"<td style='padding:6px;border-bottom:1px solid #e2e8f0;font-family:monospace;'>{_h(g.client)}</td>"
        f"<td style='padding:6px;border-bottom:1px solid #e2e8f0;'><strong>{_h(g.title)}</strong><br>{_h(g.recommendation)}</td></tr>"
        for g in crit_gaps
    )
    inc_rows = "".join(
        f"<div style='background:#fef2f2;border:1px solid #fecaca;padding:10px;border-radius:6px;margin-bottom:8px;'>"
        f"<strong style='color:#991b1b;'>{_h(inc.title)} ({_h(inc.recommended_action)})</strong><br>"
        f"<span>{_h(inc.summary)}</span></div>"
        for inc in crit_incidents
    )

    html_body = f"""<!DOCTYPE html>
<html><body style="font-family:Inter,Arial,sans-serif;color:#0f172a;background:#f8fafc;padding:20px;">
<div style="max-width:760px;margin:0 auto;background:#ffffff;border:1px solid #e2e8f0;border-radius:8px;padding:20px;">
  <h2 style="margin:0 0 6px;">SmartWorker Daily Backup Alert &mdash; {_h(instance_id)}</h2>
  <p style="margin:0 0 16px;color:#475569;font-size:13px;">Run {_h(report.run_id)} &middot; {_h(report.started_at.isoformat())} &middot; Suppressed {suppressed_fp} schedule-conflict false positive(s)</p>
  {inc_rows}
  {"<h3 style='margin:16px 0 8px;'>Genuine Backup Failures (" + str(len(genuine)) + ")</h3><table style='width:100%;border-collapse:collapse;font-size:13px;'><thead><tr style='background:#f1f5f9;text-align:left;'><th style='padding:6px;'>Decision</th><th style='padding:6px;'>Client / Workflow</th><th style='padding:6px;'>Reason</th></tr></thead><tbody>" + fail_rows + "</tbody></table>" if genuine else "<p style='color:#047857;'><strong>Zero genuine backup failures detected.</strong></p>"}
  {"<h3 style='margin:16px 0 8px;color:#b45309;'>Backup File Verification Warnings (" + str(len(verify_warnings)) + ")</h3><table style='width:100%;border-collapse:collapse;font-size:13px;'><thead><tr style='background:#fffbeb;text-align:left;'><th style='padding:6px;'>Verdict</th><th style='padding:6px;'>Client / Saveset</th><th style='padding:6px;'>Detail</th></tr></thead><tbody>" + warn_rows + "</tbody></table>" if verify_warnings else ""}
  {"<h3 style='margin:16px 0 8px;'>Critical Retention &amp; Coverage Gaps (" + str(len(crit_gaps)) + ")</h3><table style='width:100%;border-collapse:collapse;font-size:13px;'><thead><tr style='background:#f1f5f9;text-align:left;'><th style='padding:6px;'>Gap</th><th style='padding:6px;'>Client</th><th style='padding:6px;'>Issue &amp; Fix</th></tr></thead><tbody>" + gap_rows + "</tbody></table>" if crit_gaps else ""}
</div></body></html>"""

    # Decide whether to send
    if not force:
        if not cfg.enabled:
            return AlertEvaluation(
                should_send=False,
                reason="Email alerts disabled in configuration (`alerts.enabled = false`).",
                subject=subject,
                recipients=list(cfg.to_addrs),
                genuine_failures_count=len(genuine),
                suppressed_false_positives_count=suppressed_fp,
                critical_incidents_count=len(crit_incidents),
                critical_schedule_gaps_count=len(crit_gaps),
                text_body=text_body,
                html_body=html_body,
                genuine_failures=genuine,
            )
        if not cfg.to_addrs:
            return AlertEvaluation(
                should_send=False,
                reason="No recipient email addresses configured in `alerts.to_addrs`.",
                subject=subject,
                recipients=[],
                genuine_failures_count=len(genuine),
                suppressed_false_positives_count=suppressed_fp,
                critical_incidents_count=len(crit_incidents),
                critical_schedule_gaps_count=len(crit_gaps),
                text_body=text_body,
                html_body=html_body,
                genuine_failures=genuine,
            )
        if cfg.daily_once and already_sent_today:
            return AlertEvaluation(
                should_send=False,
                reason="Daily alert digest already sent today (daily_once=true).",
                subject=subject,
                recipients=list(cfg.to_addrs),
                genuine_failures_count=len(genuine),
                suppressed_false_positives_count=suppressed_fp,
                critical_incidents_count=len(crit_incidents),
                critical_schedule_gaps_count=len(crit_gaps),
                text_body=text_body,
                html_body=html_body,
                genuine_failures=genuine,
            )
        if cfg.only_send_on_genuine_failures and total_alerts == 0:
            return AlertEvaluation(
                should_send=False,
                reason=f"Zero genuine backup failures/critical alerts (suppressed {suppressed_fp} false-positive schedule conflict(s)).",
                subject=subject,
                recipients=list(cfg.to_addrs),
                genuine_failures_count=0,
                suppressed_false_positives_count=suppressed_fp,
                critical_incidents_count=0,
                critical_schedule_gaps_count=0,
                text_body=text_body,
                html_body=html_body,
                genuine_failures=[],
            )

    return AlertEvaluation(
        should_send=True,
        reason=f"Ready to email {len(cfg.to_addrs)} watcher(s): {len(genuine)} genuine failure(s), {len(crit_incidents)} incident(s), {len(crit_gaps)} retention gap(s).",
        subject=subject,
        recipients=list(cfg.to_addrs),
        genuine_failures_count=len(genuine),
        suppressed_false_positives_count=suppressed_fp,
        critical_incidents_count=len(crit_incidents),
        critical_schedule_gaps_count=len(crit_gaps),
        text_body=text_body,
        html_body=html_body,
        genuine_failures=genuine,
    )


def send_email_alert(
    evaluation: AlertEvaluation,
    cfg: AlertConfig,
    smtp_password: str = "",
    dry_run: bool = False,
) -> AlertEvaluation:
    """Deliver an AlertEvaluation over SMTP (or simulate cleanly when `dry_run=True`)."""
    if not evaluation.should_send and not dry_run:
        return evaluation
    if not evaluation.recipients:
        evaluation.sent = False
        evaluation.send_ok = False
        evaluation.send_message = "No recipient email addresses specified."
        return evaluation

    if dry_run:
        evaluation.sent = False
        evaluation.send_ok = True
        evaluation.send_message = (
            f"[DRY-RUN] Preview generated for {', '.join(evaluation.recipients)} via "
            f"{cfg.smtp_host}:{cfg.smtp_port} (no SMTP email transmitted)."
        )
        return evaluation

    msg = EmailMessage()
    msg["Subject"] = evaluation.subject
    msg["From"] = cfg.from_addr
    msg["To"] = ", ".join(evaluation.recipients)
    msg.set_content(evaluation.text_body)
    msg.add_alternative(evaluation.html_body, subtype="html")

    try:
        if cfg.use_ssl:
            ctx = ssl.create_default_context()
            with smtplib.SMTP_SSL(cfg.smtp_host, cfg.smtp_port, timeout=15, context=ctx) as server:
                if cfg.smtp_username:
                    server.login(cfg.smtp_username, smtp_password)
                server.send_message(msg)
        else:
            with smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=15) as server:
                if cfg.use_starttls:
                    server.starttls(context=ssl.create_default_context())
                if cfg.smtp_username:
                    server.login(cfg.smtp_username, smtp_password)
                server.send_message(msg)
        evaluation.sent = True
        evaluation.send_ok = True
        evaluation.send_message = f"Sent email alert to {', '.join(evaluation.recipients)} via {cfg.smtp_host}:{cfg.smtp_port}."
    except Exception as exc:
        evaluation.sent = False
        evaluation.send_ok = False
        evaluation.send_message = f"SMTP delivery failed ({cfg.smtp_host}:{cfg.smtp_port}): {exc}"
    return evaluation
