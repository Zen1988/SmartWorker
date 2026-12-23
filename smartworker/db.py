"""Persistent state store for SmartWorker (SQLite or HA PostgreSQL cluster)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from smartworker.db_backend import DBConnection, is_postgres_dsn, redact_dsn

from smartworker.models import (
    CleanupDecision,
    CloudTierDecision,
    CompressionAnomaly,
    DataDomainStatus,
    DriftEvent,
    GrowthAnomaly,
    ImmutabilityFinding,
    ImmutabilityResolutionResult,
    IncidentAdvisory,
    MaintenanceAction,
    RetryDecision,
    SavesetRecord,
    ScheduleChangeResult,
    ScheduleConflict,
    ScheduleGap,
    SteeringCandidateEvaluation,
    WorkflowTree,
)


SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    completed_at TEXT,
    mode TEXT NOT NULL,
    active_jobs_detected INTEGER NOT NULL DEFAULT 0,
    aborted_reason TEXT,
    summary_json TEXT
);

CREATE TABLE IF NOT EXISTS dd_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    captured_at TEXT NOT NULL,
    dd_name TEXT NOT NULL,
    total_gib REAL NOT NULL,
    used_gib REAL NOT NULL,
    used_pct REAL NOT NULL,
    cleanable_gib REAL NOT NULL,
    status TEXT NOT NULL,
    last_clean_at TEXT,
    clean_running INTEGER NOT NULL,
    source_backend TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workflow_state (
    tree_id TEXT PRIMARY KEY,
    policy_name TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    action_name TEXT NOT NULL,
    pool_name TEXT NOT NULL,
    target_dd TEXT NOT NULL,
    clone_dd TEXT,
    retention_days INTEGER NOT NULL,
    last_seen_at TEXT NOT NULL,
    last_steered_at TEXT,
    last_steered_from_dd TEXT,
    steering_locked INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS drift_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    tree_id TEXT NOT NULL,
    previous_dd TEXT NOT NULL,
    live_dd TEXT NOT NULL,
    previous_pool TEXT NOT NULL,
    live_pool TEXT NOT NULL,
    note TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pending_reclaims (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tree_id TEXT NOT NULL,
    source_dd TEXT NOT NULL,
    target_dd TEXT NOT NULL,
    moved_at TEXT NOT NULL,
    expected_expiry_at TEXT NOT NULL,
    expected_reclaim_gib REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', -- pending | reclaimed | superseded
    resolved_at TEXT,
    resolved_reason TEXT
);

CREATE TABLE IF NOT EXISTS steering_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    tree_id TEXT NOT NULL,
    source_dd TEXT NOT NULL,
    target_dd TEXT NOT NULL,
    target_pool TEXT,
    decision TEXT NOT NULL,
    reason TEXT NOT NULL,
    current_source_post_comp_gib REAL NOT NULL,
    projected_target_add_gib REAL NOT NULL,
    source_effective_pct_before REAL NOT NULL,
    source_effective_pct_after REAL NOT NULL,
    target_pct_before REAL NOT NULL,
    target_pct_after REAL NOT NULL,
    executed INTEGER NOT NULL DEFAULT 0,
    execution_ok INTEGER,
    execution_message TEXT
);

CREATE TABLE IF NOT EXISTS retry_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    job_id TEXT NOT NULL,
    tree_id TEXT NOT NULL,
    client TEXT NOT NULL,
    category TEXT NOT NULL,
    matched_rule_id TEXT,
    decision TEXT NOT NULL,
    reason TEXT NOT NULL,
    executed INTEGER NOT NULL DEFAULT 0,
    execution_ok INTEGER,
    execution_message TEXT
);

CREATE TABLE IF NOT EXISTS saveset_history (
    ssid TEXT PRIMARY KEY,
    object_key TEXT NOT NULL,
    client TEXT NOT NULL,
    saveset_name TEXT NOT NULL,
    saveset_type TEXT NOT NULL,
    level TEXT NOT NULL,
    completed_at TEXT NOT NULL,
    logical_gib REAL NOT NULL,
    post_comp_gib REAL,
    policy_name TEXT,
    workflow_name TEXT,
    target_dd TEXT,
    vm_name TEXT,
    cbt_enabled INTEGER,
    vmdk_sizes_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_saveset_obj_time
    ON saveset_history(object_key, level, completed_at);

CREATE TABLE IF NOT EXISTS growth_anomalies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    object_key TEXT NOT NULL,
    client TEXT NOT NULL,
    saveset_name TEXT NOT NULL,
    saveset_type TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    target_dd TEXT NOT NULL,
    anomaly_type TEXT NOT NULL,
    latest_ssid TEXT NOT NULL,
    previous_ssid TEXT,
    actual_gib REAL NOT NULL,
    expected_gib REAL NOT NULL,
    delta_gib REAL NOT NULL,
    delta_pct REAL NOT NULL,
    reason TEXT NOT NULL,
    contributors_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cleanup_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    ssid TEXT NOT NULL,
    cloneid TEXT NOT NULL,
    client TEXT NOT NULL,
    saveset_name TEXT NOT NULL,
    target_dd TEXT NOT NULL,
    state TEXT NOT NULL,
    age_hours REAL NOT NULL,
    estimated_reclaim_gib REAL NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT NOT NULL,
    executed INTEGER NOT NULL DEFAULT 0,
    execution_ok INTEGER,
    execution_message TEXT
);

CREATE TABLE IF NOT EXISTS maintenance_actions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    action_type TEXT NOT NULL,
    target TEXT NOT NULL,
    expected_reclaim_gib REAL NOT NULL,
    reason TEXT NOT NULL,
    executed INTEGER NOT NULL DEFAULT 0,
    execution_ok INTEGER,
    execution_message TEXT
);

CREATE TABLE IF NOT EXISTS cloud_tier_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    ssid TEXT NOT NULL,
    cloneid TEXT NOT NULL,
    client TEXT NOT NULL,
    saveset_name TEXT NOT NULL,
    source_dd TEXT NOT NULL,
    cloud_target TEXT NOT NULL,
    age_days INTEGER NOT NULL,
    estimated_active_relief_gib REAL NOT NULL,
    projected_cloud_add_gib REAL NOT NULL,
    active_pct_before REAL NOT NULL,
    active_pct_after REAL NOT NULL,
    cloud_pct_before REAL NOT NULL,
    cloud_pct_after REAL NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT NOT NULL,
    executed INTEGER NOT NULL DEFAULT 0,
    execution_ok INTEGER,
    execution_message TEXT
);

CREATE TABLE IF NOT EXISTS incidents (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    incident_code TEXT NOT NULL,
    severity TEXT NOT NULL,
    recommended_action TEXT NOT NULL,
    suggest_networker_restart INTEGER NOT NULL DEFAULT 0,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    affected_dds_json TEXT NOT NULL,
    readonly_devices_json TEXT NOT NULL,
    stuck_job_ids_json TEXT NOT NULL,
    cascade_failure_count INTEGER NOT NULL DEFAULT 0,
    runbook_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schedule_conflicts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    conflict_id TEXT NOT NULL,
    conflict_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    client TEXT NOT NULL,
    saveset_scope TEXT NOT NULL,
    workflow_a TEXT NOT NULL,
    workflow_b TEXT NOT NULL,
    overlap_days_json TEXT NOT NULL,
    overlap_window TEXT NOT NULL,
    false_positive_jobs_json TEXT NOT NULL,
    summary TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schedule_gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    gap_id TEXT NOT NULL,
    gap_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    client TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    current_retention_days INTEGER,
    recommended_retention_days INTEGER,
    guaranteed_full_copies INTEGER,
    required_full_copies INTEGER NOT NULL DEFAULT 2,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    recommendation TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schedule_changes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    applied_at TEXT NOT NULL,
    change_id TEXT NOT NULL,
    change_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    client TEXT NOT NULL,
    executed INTEGER NOT NULL DEFAULT 0,
    ok INTEGER NOT NULL DEFAULT 1,
    summary TEXT NOT NULL,
    actions_json TEXT NOT NULL,
    updated_workflows_json TEXT NOT NULL,
    disabled_workflows_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sent_at TEXT NOT NULL,
    sent_date TEXT NOT NULL,
    run_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    recipients_json TEXT NOT NULL,
    genuine_failures INTEGER NOT NULL DEFAULT 0,
    suppressed_fp INTEGER NOT NULL DEFAULT 0,
    sent INTEGER NOT NULL DEFAULT 0,
    send_ok INTEGER,
    message TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS compression_anomalies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    anomaly_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    dd_name TEXT NOT NULL,
    mtree_path TEXT NOT NULL,
    client TEXT NOT NULL,
    saveset_name TEXT NOT NULL,
    issue_code TEXT NOT NULL,
    severity TEXT NOT NULL,
    actual_comp_ratio REAL NOT NULL,
    peer_median_comp_ratio REAL NOT NULL,
    wasted_post_comp_gib REAL NOT NULL,
    immutability_enabled INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS immutability_findings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    finding_id TEXT NOT NULL,
    dd_name TEXT NOT NULL,
    mtree_path TEXT NOT NULL,
    policy_name TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    category TEXT NOT NULL,
    issue_code TEXT NOT NULL,
    severity TEXT NOT NULL,
    retention_lock_mode TEXT NOT NULL,
    nw_retention_days INTEGER NOT NULL,
    mtree_min_days REAL,
    mtree_max_days REAL,
    policies_match INTEGER NOT NULL DEFAULT 0,
    reclaimable_or_blocked_gib REAL NOT NULL DEFAULT 0,
    resolution_action TEXT NOT NULL,
    summary TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS immutability_resolutions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    applied_at TEXT NOT NULL,
    resolution_id TEXT NOT NULL,
    finding_id TEXT NOT NULL,
    action TEXT NOT NULL,
    dd_name TEXT NOT NULL,
    mtree_path TEXT NOT NULL,
    executed INTEGER NOT NULL DEFAULT 0,
    ok INTEGER NOT NULL DEFAULT 1,
    estimated_reclaim_gib REAL NOT NULL DEFAULT 0,
    summary TEXT NOT NULL,
    actions_json TEXT NOT NULL
);
"""


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _parse_iso(val: str | None) -> datetime | None:
    if not val:
        return None
    dt = datetime.fromisoformat(val)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


class StateStore:
    """SQLite or PostgreSQL-backed state & audit store for SmartWorker."""

    def __init__(self, db_path: str | Path, pg_schema: str | None = None) -> None:
        self.db_path = str(db_path)
        self.redacted_db_path = redact_dsn(self.db_path)
        self.pg_schema = pg_schema if is_postgres_dsn(self.db_path) else None
        self.conn = DBConnection(self.db_path, pg_schema=self.pg_schema)
        self.backend = self.conn.backend
        self.conn.executescript(SCHEMA_SQL)
        # Safe additive migration for existing DBs
        self.conn.ensure_column_exists("runs", "report_json", "TEXT")
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    # ---- Runs ----

    def start_run(self, run_id: str, started_at: datetime, mode: str, active_jobs: int = 0) -> None:
        self.conn.execute(
            "INSERT INTO runs (run_id, started_at, mode, active_jobs_detected) VALUES (?, ?, ?, ?)",
            (run_id, _iso(started_at), mode, active_jobs),
        )
        self.conn.commit()

    def finish_run(
        self,
        run_id: str,
        completed_at: datetime,
        aborted_reason: str | None = None,
        summary: dict[str, Any] | None = None,
        report: dict[str, Any] | None = None,
    ) -> None:
        self.conn.execute(
            "UPDATE runs SET completed_at = ?, aborted_reason = ?, summary_json = ?, report_json = ? WHERE run_id = ?",
            (
                _iso(completed_at),
                aborted_reason,
                json.dumps(summary or {}),
                json.dumps(report) if report is not None else None,
                run_id,
            ),
        )
        self.conn.commit()

    def list_recent_runs(self, limit: int = 10) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT run_id, started_at, completed_at, mode, active_jobs_detected, aborted_reason, summary_json "
            "FROM runs ORDER BY started_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            if item.get("summary_json"):
                try:
                    item["summary"] = json.loads(item["summary_json"])
                except json.JSONDecodeError:
                    item["summary"] = {}
            else:
                item["summary"] = {}
            results.append(item)
        return results

    def get_run_report(self, run_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT report_json, run_id, started_at, completed_at, mode, aborted_reason, summary_json "
            "FROM runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if not row:
            return None
        if row["report_json"]:
            return json.loads(row["report_json"])
        return dict(row)

    def list_recent_drift_events(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM drift_events ORDER BY detected_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- DD Snapshots ----

    def record_dd_snapshots(self, run_id: str, captured_at: datetime, statuses: list[DataDomainStatus]) -> None:
        self.conn.executemany(
            """
            INSERT INTO dd_snapshots
                (run_id, captured_at, dd_name, total_gib, used_gib, used_pct, cleanable_gib,
                 status, last_clean_at, clean_running, source_backend)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    _iso(captured_at),
                    s.name,
                    s.total_gib,
                    s.used_gib,
                    s.used_pct,
                    s.cleanable_gib,
                    s.status,
                    _iso(s.last_clean_at),
                    1 if s.clean_running else 0,
                    s.source_backend,
                )
                for s in statuses
            ],
        )
        self.conn.commit()

    # ---- Workflow State & Drift ----

    def get_workflow_state(self, tree_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM workflow_state WHERE tree_id = ?", (tree_id,)
        ).fetchone()
        return dict(row) if row else None

    def list_workflow_states(self) -> list[dict[str, Any]]:
        rows = self.conn.execute("SELECT * FROM workflow_state ORDER BY tree_id").fetchall()
        return [dict(r) for r in rows]

    def upsert_workflow_state(
        self,
        wf: WorkflowTree,
        seen_at: datetime,
        steered_at: datetime | None = None,
        steered_from_dd: str | None = None,
    ) -> None:
        existing = self.get_workflow_state(wf.tree_id)
        if existing is None:
            self.conn.execute(
                """
                INSERT INTO workflow_state
                    (tree_id, policy_name, workflow_name, action_name, pool_name, target_dd,
                     clone_dd, retention_days, last_seen_at, last_steered_at, last_steered_from_dd,
                     steering_locked)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    wf.tree_id,
                    wf.policy_name,
                    wf.workflow_name,
                    wf.action_name,
                    wf.pool_name,
                    wf.target_dd,
                    wf.clone_dd,
                    wf.retention_days,
                    _iso(seen_at),
                    _iso(steered_at),
                    steered_from_dd,
                    1 if wf.steering_locked else 0,
                ),
            )
        else:
            self.conn.execute(
                """
                UPDATE workflow_state
                   SET policy_name = ?, workflow_name = ?, action_name = ?,
                       pool_name = ?, target_dd = ?, clone_dd = ?, retention_days = ?,
                       last_seen_at = ?,
                       last_steered_at = COALESCE(?, last_steered_at),
                       last_steered_from_dd = COALESCE(?, last_steered_from_dd),
                       steering_locked = ?
                 WHERE tree_id = ?
                """,
                (
                    wf.policy_name,
                    wf.workflow_name,
                    wf.action_name,
                    wf.pool_name,
                    wf.target_dd,
                    wf.clone_dd,
                    wf.retention_days,
                    _iso(seen_at),
                    _iso(steered_at),
                    steered_from_dd,
                    1 if wf.steering_locked else 0,
                    wf.tree_id,
                ),
            )
        self.conn.commit()

    def record_drift_event(self, run_id: str, ev: DriftEvent) -> None:
        self.conn.execute(
            """
            INSERT INTO drift_events
                (run_id, detected_at, tree_id, previous_dd, live_dd, previous_pool, live_pool, note)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                _iso(ev.detected_at),
                ev.tree_id,
                ev.previous_dd,
                ev.live_dd,
                ev.previous_pool,
                ev.live_pool,
                ev.note,
            ),
        )
        self.conn.commit()

    # ---- Pending Reclaims ----

    def add_pending_reclaim(
        self,
        tree_id: str,
        source_dd: str,
        target_dd: str,
        moved_at: datetime,
        expected_expiry_at: datetime,
        expected_reclaim_gib: float,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO pending_reclaims
                (tree_id, source_dd, target_dd, moved_at, expected_expiry_at, expected_reclaim_gib, status)
            VALUES (?, ?, ?, ?, ?, ?, 'pending')
            """,
            (
                tree_id,
                source_dd,
                target_dd,
                _iso(moved_at),
                _iso(expected_expiry_at),
                expected_reclaim_gib,
            ),
        )
        self.conn.commit()

    def list_pending_reclaims(self, source_dd: str | None = None, status: str = "pending") -> list[dict[str, Any]]:
        if source_dd:
            rows = self.conn.execute(
                "SELECT * FROM pending_reclaims WHERE source_dd = ? AND status = ? ORDER BY moved_at",
                (source_dd, status),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM pending_reclaims WHERE status = ? ORDER BY moved_at",
                (status,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_pending_reclaim_gib(self, source_dd: str) -> float:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(expected_reclaim_gib), 0.0) AS total FROM pending_reclaims WHERE source_dd = ? AND status = 'pending'",
            (source_dd,),
        ).fetchone()
        return float(row["total"]) if row else 0.0

    def resolve_pending_reclaim(self, reclaim_id: int, resolved_at: datetime, status: str, reason: str) -> None:
        self.conn.execute(
            "UPDATE pending_reclaims SET status = ?, resolved_at = ?, resolved_reason = ? WHERE id = ?",
            (status, _iso(resolved_at), reason, reclaim_id),
        )
        self.conn.commit()

    # ---- Steering Decisions ----

    def record_steering_decisions(
        self,
        run_id: str,
        mode: str,
        decided_at: datetime,
        decisions: list[SteeringCandidateEvaluation],
    ) -> None:
        self.conn.executemany(
            """
            INSERT INTO steering_decisions
                (run_id, mode, decided_at, tree_id, source_dd, target_dd, target_pool,
                 decision, reason, current_source_post_comp_gib, projected_target_add_gib,
                 source_effective_pct_before, source_effective_pct_after,
                 target_pct_before, target_pct_after, executed, execution_ok, execution_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    mode,
                    _iso(decided_at),
                    d.tree_id,
                    d.source_dd,
                    d.target_dd,
                    d.target_pool,
                    d.decision,
                    d.reason,
                    d.current_source_post_comp_gib,
                    d.projected_target_add_gib,
                    d.source_effective_pct_before,
                    d.source_effective_pct_after,
                    d.target_pct_before,
                    d.target_pct_after,
                    1 if d.executed else 0,
                    None if d.execution_ok is None else (1 if d.execution_ok else 0),
                    d.execution_message,
                )
                for d in decisions
            ],
        )
        self.conn.commit()

    # ---- Retry History ----

    def count_executed_retries_since(self, job_id: str, tree_id: str, client: str, since: datetime) -> int:
        row = self.conn.execute(
            """
            SELECT COUNT(*) AS cnt FROM retry_history
             WHERE mode = 'apply'
               AND executed = 1
               AND decided_at >= ?
               AND (job_id = ? OR (tree_id = ? AND client = ?))
            """,
            (_iso(since), job_id, tree_id, client),
        ).fetchone()
        return int(row["cnt"]) if row else 0

    def record_retry_decisions(
        self,
        run_id: str,
        mode: str,
        decided_at: datetime,
        decisions: list[RetryDecision],
    ) -> None:
        self.conn.executemany(
            """
            INSERT INTO retry_history
                (run_id, mode, decided_at, job_id, tree_id, client, category,
                 matched_rule_id, decision, reason, executed, execution_ok, execution_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    mode,
                    _iso(decided_at),
                    d.job_id,
                    d.tree_id,
                    d.client,
                    d.category,
                    d.matched_rule_id,
                    d.decision,
                    d.reason,
                    1 if d.executed else 0,
                    None if d.execution_ok is None else (1 if d.execution_ok else 0),
                    d.execution_message,
                )
                for d in decisions
            ],
        )
        self.conn.commit()

    # ---- Saveset History & Growth Anomalies ----

    def upsert_savesets(self, savesets: list[SavesetRecord]) -> None:
        self.conn.executemany(
            """
            INSERT INTO saveset_history
                (ssid, object_key, client, saveset_name, saveset_type, level, completed_at,
                 logical_gib, post_comp_gib, policy_name, workflow_name, target_dd, vm_name,
                 cbt_enabled, vmdk_sizes_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(ssid) DO UPDATE SET
                object_key = excluded.object_key,
                client = excluded.client,
                saveset_name = excluded.saveset_name,
                saveset_type = excluded.saveset_type,
                level = excluded.level,
                completed_at = excluded.completed_at,
                logical_gib = excluded.logical_gib,
                post_comp_gib = excluded.post_comp_gib,
                policy_name = excluded.policy_name,
                workflow_name = excluded.workflow_name,
                target_dd = excluded.target_dd,
                vm_name = excluded.vm_name,
                cbt_enabled = excluded.cbt_enabled,
                vmdk_sizes_json = excluded.vmdk_sizes_json
            """,
            [
                (
                    s.ssid,
                    s.object_key,
                    s.client,
                    s.saveset_name,
                    s.saveset_type,
                    s.level,
                    _iso(s.completed_at),
                    s.logical_gib,
                    s.post_comp_gib,
                    s.policy_name,
                    s.workflow_name,
                    s.target_dd,
                    s.vm_name,
                    None if s.cbt_enabled is None else (1 if s.cbt_enabled else 0),
                    json.dumps(s.vmdk_sizes_gib),
                )
                for s in savesets
            ],
        )
        self.conn.commit()

    def get_full_history(self, object_key: str, limit: int = 20) -> list[SavesetRecord]:
        rows = self.conn.execute(
            """
            SELECT * FROM saveset_history
             WHERE object_key = ? AND level IN ('full', 'synth_full')
             ORDER BY completed_at ASC
            """,
            (object_key,),
        ).fetchall()
        records = [self._row_to_saveset(r) for r in rows]
        return records[-limit:] if len(records) > limit else records

    def has_any_saveset_history(self) -> bool:
        row = self.conn.execute("SELECT COUNT(*) AS cnt FROM saveset_history").fetchone()
        return bool(row and row["cnt"] > 0)

    def _row_to_saveset(self, row: Any) -> SavesetRecord:
        return SavesetRecord(
            ssid=row["ssid"],
            client=row["client"],
            saveset_name=row["saveset_name"],
            level=row["level"],
            completed_at=_parse_iso(row["completed_at"]) or datetime.now(timezone.utc),
            logical_gib=float(row["logical_gib"]),
            post_comp_gib=None if row["post_comp_gib"] is None else float(row["post_comp_gib"]),
            policy_name=row["policy_name"] or "",
            workflow_name=row["workflow_name"] or "",
            target_dd=row["target_dd"] or "",
            saveset_type=row["saveset_type"] or "filesystem",
            vm_name=row["vm_name"],
            cbt_enabled=None if row["cbt_enabled"] is None else bool(row["cbt_enabled"]),
            vmdk_sizes_gib=json.loads(row["vmdk_sizes_json"] or "{}"),
        )

    def record_growth_anomalies(self, run_id: str, detected_at: datetime, anomalies: list[GrowthAnomaly]) -> None:
        self.conn.executemany(
            """
            INSERT INTO growth_anomalies
                (run_id, detected_at, object_key, client, saveset_name, saveset_type,
                 workflow_name, target_dd, anomaly_type, latest_ssid, previous_ssid,
                 actual_gib, expected_gib, delta_gib, delta_pct, reason, contributors_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    _iso(detected_at),
                    a.object_key,
                    a.client,
                    a.saveset_name,
                    a.saveset_type,
                    a.workflow_name,
                    a.target_dd,
                    a.anomaly_type,
                    a.latest_ssid,
                    a.previous_ssid,
                    a.actual_gib,
                    a.expected_gib,
                    a.delta_gib,
                    a.delta_pct,
                    a.reason,
                    json.dumps(
                        [
                            {
                                "path": c.path,
                                "previous_gib": c.previous_gib,
                                "current_gib": c.current_gib,
                                "delta_gib": c.delta_gib,
                                "status": c.status,
                            }
                            for c in a.top_contributors
                        ]
                    ),
                )
                for a in anomalies
            ],
        )
        self.conn.commit()

    # ---- Stale Cleanup, Maintenance & Cloud Tier Audit ----

    def record_cleanup_decisions(
        self,
        run_id: str,
        mode: str,
        decided_at: datetime,
        decisions: list[CleanupDecision],
    ) -> None:
        self.conn.executemany(
            """
            INSERT INTO cleanup_decisions
                (run_id, mode, decided_at, ssid, cloneid, client, saveset_name, target_dd,
                 state, age_hours, estimated_reclaim_gib, decision, reason,
                 executed, execution_ok, execution_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    mode,
                    _iso(decided_at),
                    d.ssid,
                    d.cloneid,
                    d.client,
                    d.saveset_name,
                    d.target_dd,
                    d.state,
                    d.age_hours,
                    d.estimated_reclaim_gib,
                    d.decision,
                    d.reason,
                    1 if d.executed else 0,
                    None if d.execution_ok is None else (1 if d.execution_ok else 0),
                    d.execution_message,
                )
                for d in decisions
            ],
        )
        self.conn.commit()

    def record_maintenance_actions(
        self,
        run_id: str,
        mode: str,
        decided_at: datetime,
        actions: list[MaintenanceAction],
    ) -> None:
        self.conn.executemany(
            """
            INSERT INTO maintenance_actions
                (run_id, mode, decided_at, action_type, target, expected_reclaim_gib,
                 reason, executed, execution_ok, execution_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    mode,
                    _iso(decided_at),
                    a.action_type,
                    a.target,
                    a.expected_reclaim_gib,
                    a.reason,
                    1 if a.executed else 0,
                    None if a.execution_ok is None else (1 if a.execution_ok else 0),
                    a.execution_message,
                )
                for a in actions
            ],
        )
        self.conn.commit()

    def record_cloud_tier_decisions(
        self,
        run_id: str,
        mode: str,
        decided_at: datetime,
        decisions: list[CloudTierDecision],
    ) -> None:
        self.conn.executemany(
            """
            INSERT INTO cloud_tier_decisions
                (run_id, mode, decided_at, ssid, cloneid, client, saveset_name,
                 source_dd, cloud_target, age_days, estimated_active_relief_gib,
                 projected_cloud_add_gib, active_pct_before, active_pct_after,
                 cloud_pct_before, cloud_pct_after, decision, reason,
                 executed, execution_ok, execution_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    mode,
                    _iso(decided_at),
                    d.ssid,
                    d.cloneid,
                    d.client,
                    d.saveset_name,
                    d.source_dd,
                    d.cloud_target,
                    d.age_days,
                    d.estimated_active_relief_gib,
                    d.projected_cloud_add_gib,
                    d.active_pct_before,
                    d.active_pct_after,
                    d.cloud_pct_before,
                    d.cloud_pct_after,
                    d.decision,
                    d.reason,
                    1 if d.executed else 0,
                    None if d.execution_ok is None else (1 if d.execution_ok else 0),
                    d.execution_message,
                )
                for d in decisions
            ],
        )
        self.conn.commit()

    def record_incidents(
        self,
        run_id: str,
        detected_at: datetime,
        incidents: list[IncidentAdvisory],
    ) -> None:
        self.conn.executemany(
            """
            INSERT INTO incidents
                (run_id, detected_at, incident_code, severity, recommended_action,
                 suggest_networker_restart, title, summary, affected_dds_json,
                 readonly_devices_json, stuck_job_ids_json, cascade_failure_count, runbook_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    _iso(detected_at),
                    inc.incident_code,
                    inc.severity,
                    inc.recommended_action,
                    1 if inc.suggest_networker_restart else 0,
                    inc.title,
                    inc.summary,
                    json.dumps(inc.affected_dds),
                    json.dumps(inc.readonly_devices),
                    json.dumps(inc.stuck_job_ids),
                    inc.cascade_failure_count,
                    json.dumps(inc.runbook_steps),
                )
                for inc in incidents
            ],
        )
        self.conn.commit()

    def list_recent_incidents(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM incidents ORDER BY detected_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- Schedule Audit Persistence ----

    def record_schedule_audit(
        self,
        run_id: str,
        detected_at: datetime,
        conflicts: list[ScheduleConflict],
        gaps: list[ScheduleGap],
    ) -> None:
        if conflicts:
            self.conn.executemany(
                """
                INSERT INTO schedule_conflicts
                    (run_id, detected_at, conflict_id, conflict_type, severity, client,
                     saveset_scope, workflow_a, workflow_b, overlap_days_json, overlap_window,
                     false_positive_jobs_json, summary)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        run_id,
                        _iso(detected_at),
                        c.conflict_id,
                        c.conflict_type,
                        c.severity,
                        c.client,
                        c.saveset_scope,
                        c.workflow_a,
                        c.workflow_b,
                        json.dumps(c.overlap_days),
                        c.overlap_window,
                        json.dumps(c.false_positive_job_ids),
                        c.summary,
                    )
                    for c in conflicts
                ],
            )
        if gaps:
            self.conn.executemany(
                """
                INSERT INTO schedule_gaps
                    (run_id, detected_at, gap_id, gap_type, severity, client, workflow_id,
                     current_retention_days, recommended_retention_days, guaranteed_full_copies,
                     required_full_copies, title, summary, recommendation)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        run_id,
                        _iso(detected_at),
                        g.gap_id,
                        g.gap_type,
                        g.severity,
                        g.client,
                        g.workflow_id,
                        g.current_retention_days,
                        g.recommended_retention_days,
                        g.guaranteed_full_copies,
                        g.required_full_copies,
                        g.title,
                        g.summary,
                        g.recommendation,
                    )
                    for g in gaps
                ],
            )
        self.conn.commit()

    def list_recent_schedule_conflicts(self, limit: int = 30) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM schedule_conflicts ORDER BY detected_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    def list_recent_schedule_gaps(self, limit: int = 30) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM schedule_gaps ORDER BY detected_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    def record_schedule_changes(
        self,
        applied_at: datetime,
        changes: list[ScheduleChangeResult],
    ) -> None:
        if not changes:
            return
        self.conn.executemany(
            """
            INSERT INTO schedule_changes
                (applied_at, change_id, change_type, target_id, client, executed, ok,
                 summary, actions_json, updated_workflows_json, disabled_workflows_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    _iso(applied_at),
                    c.change_id,
                    c.change_type,
                    c.target_id,
                    c.client,
                    1 if c.executed else 0,
                    1 if c.ok else 0,
                    c.summary,
                    json.dumps(c.actions_taken),
                    json.dumps(c.updated_workflows),
                    json.dumps(c.disabled_workflows),
                )
                for c in changes
            ],
        )
        self.conn.commit()

    def list_recent_schedule_changes(self, limit: int = 30) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM schedule_changes ORDER BY applied_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- Email Alert History (Daily-Once Deduplication) ----

    def was_alert_sent_on_date(self, date_yyyy_mm_dd: str) -> bool:
        row = self.conn.execute(
            "SELECT COUNT(*) AS cnt FROM alert_history WHERE sent_date = ? AND sent = 1 AND send_ok = 1",
            (date_yyyy_mm_dd,),
        ).fetchone()
        return bool(row and int(row["cnt"]) > 0)

    def record_alert_history(
        self,
        sent_at: datetime,
        run_id: str,
        subject: str,
        recipients: list[str],
        genuine_failures: int,
        suppressed_fp: int,
        sent: bool,
        send_ok: bool | None,
        message: str,
    ) -> None:
        dt = sent_at if sent_at.tzinfo else sent_at.replace(tzinfo=timezone.utc)
        self.conn.execute(
            """
            INSERT INTO alert_history
                (sent_at, sent_date, run_id, subject, recipients_json,
                 genuine_failures, suppressed_fp, sent, send_ok, message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                dt.isoformat(),
                dt.strftime("%Y-%m-%d"),
                run_id,
                subject,
                json.dumps(recipients),
                genuine_failures,
                suppressed_fp,
                1 if sent else 0,
                None if send_ok is None else (1 if send_ok else 0),
                message,
            ),
        )
        self.conn.commit()

    def list_recent_alerts(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM alert_history ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- Immutability (MTree Retention Lock) & Compression Consistency Audit ----

    def record_immutability_audit(
        self,
        run_id: str,
        detected_at: datetime,
        compression_anomalies: list[CompressionAnomaly],
        immutability_findings: list[ImmutabilityFinding],
    ) -> None:
        if compression_anomalies:
            self.conn.executemany(
                """
                INSERT INTO compression_anomalies
                    (run_id, detected_at, anomaly_id, scope, dd_name, mtree_path,
                     client, saveset_name, issue_code, severity, actual_comp_ratio,
                     peer_median_comp_ratio, wasted_post_comp_gib, immutability_enabled, summary)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        run_id,
                        _iso(detected_at),
                        a.anomaly_id,
                        a.scope,
                        a.dd_name,
                        a.mtree_path,
                        a.client,
                        a.saveset_name,
                        a.issue_code,
                        a.severity,
                        a.actual_comp_ratio,
                        a.peer_median_comp_ratio,
                        a.wasted_post_comp_gib,
                        1 if a.immutability_enabled else 0,
                        a.summary,
                    )
                    for a in compression_anomalies
                ],
            )
        if immutability_findings:
            self.conn.executemany(
                """
                INSERT INTO immutability_findings
                    (run_id, detected_at, finding_id, dd_name, mtree_path, policy_name,
                     workflow_name, category, issue_code, severity, retention_lock_mode,
                     nw_retention_days, mtree_min_days, mtree_max_days, policies_match,
                     reclaimable_or_blocked_gib, resolution_action, summary)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        run_id,
                        _iso(detected_at),
                        f.finding_id,
                        f.dd_name,
                        f.mtree_path,
                        f.policy_name,
                        f.workflow_name,
                        f.category,
                        f.issue_code,
                        f.severity,
                        f.retention_lock_mode,
                        f.nw_retention_days,
                        f.mtree_min_days,
                        f.mtree_max_days,
                        1 if f.policies_match else 0,
                        f.reclaimable_or_blocked_gib,
                        f.resolution_action,
                        f.summary,
                    )
                    for f in immutability_findings
                ],
            )
        self.conn.commit()

    def record_immutability_resolutions(
        self,
        applied_at: datetime,
        resolutions: list[ImmutabilityResolutionResult],
    ) -> None:
        if not resolutions:
            return
        self.conn.executemany(
            """
            INSERT INTO immutability_resolutions
                (applied_at, resolution_id, finding_id, action, dd_name, mtree_path,
                 executed, ok, estimated_reclaim_gib, summary, actions_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    _iso(applied_at),
                    r.resolution_id,
                    r.finding_id,
                    r.action,
                    r.dd_name,
                    r.mtree_path,
                    1 if r.executed else 0,
                    1 if r.ok else 0,
                    r.estimated_reclaim_gib,
                    r.summary,
                    json.dumps(r.actions_taken),
                )
                for r in resolutions
            ],
        )
        self.conn.commit()

    def list_recent_immutability_resolutions(self, limit: int = 30) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM immutability_resolutions ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]
