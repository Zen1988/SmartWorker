"""Self-observability, SQLite corruption auto-recovery, hang watchdog, and Prometheus metrics.

Ensures SmartWorker never becomes a silent single point of failure:
  1. Verifies SQLite integrity (`PRAGMA quick_check` / `integrity_check`).
  2. If corruption is detected, quarantines the corrupt DB + WAL/SHM sidecars,
     reinitializes a clean SQLite database, and triggers an immediate bootstrap
     resync from live NetWorker & Data Domain APIs.
  3. Tracks run heartbeats, active run duration (hang watchdog), disk space,
     and operational work counters exposed in JSON and Prometheus `/metrics` format.
"""

from __future__ import annotations

import logging
import shutil
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from smartworker.db import StateStore
from smartworker.db_backend import check_postgres_health, is_postgres_dsn, sanitize_pg_schema

log = logging.getLogger(__name__)


@dataclass(slots=True)
class SelfCheckResult:
    """Result of one SmartWorker self-healthcheck pass."""

    checked_at: datetime
    status: str  # healthy | recovered | degraded | unhealthy
    sqlite_ok: bool
    sqlite_message: str
    recovered_from_corruption: bool
    quarantined_path: str | None
    bootstrap_resync_ok: bool | None
    bootstrap_resync_message: str
    run_in_progress: bool
    run_hung: bool
    run_elapsed_sec: float
    db_size_bytes: int
    disk_free_gib: float
    consecutive_failures: int
    stale_since_last_success: bool
    issues: list[str] = field(default_factory=list)
    db_backend: str = "sqlite"

    def to_dict(self) -> dict[str, Any]:
        return {
            "checked_at": self.checked_at.isoformat(),
            "status": self.status,
            "db_backend": self.db_backend,
            "sqlite_ok": self.sqlite_ok,
            "sqlite_message": self.sqlite_message,
            "recovered_from_corruption": self.recovered_from_corruption,
            "quarantined_path": self.quarantined_path,
            "bootstrap_resync_ok": self.bootstrap_resync_ok,
            "bootstrap_resync_message": self.bootstrap_resync_message,
            "run_in_progress": self.run_in_progress,
            "run_hung": self.run_hung,
            "run_elapsed_sec": round(self.run_elapsed_sec, 2),
            "db_size_bytes": self.db_size_bytes,
            "disk_free_gib": round(self.disk_free_gib, 2),
            "consecutive_failures": self.consecutive_failures,
            "stale_since_last_success": self.stale_since_last_success,
            "issues": list(self.issues),
        }


def check_sqlite_integrity(db_path: str | Path) -> tuple[bool, str]:
    """Verify database health: `PRAGMA integrity_check` for SQLite or `SELECT 1` primary check for PostgreSQL.

    Returns `(is_ok, message)`.
    """
    path_str = str(db_path)
    if is_postgres_dsn(path_str):
        ok, msg, _in_rec = check_postgres_health(path_str)
        return ok, msg

    if path_str == ":memory:":
        return True, "in-memory SQLite ok"

    p = Path(path_str)
    if not p.exists():
        # Fresh DB that hasn't been created yet is valid — will be initialized on open
        return True, "database not yet created (clean state)"

    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(path_str, timeout=5.0)
        rows = conn.execute("PRAGMA integrity_check(10)").fetchall()
        messages = [str(r[0]) for r in rows]
        if len(messages) == 1 and messages[0].lower() == "ok":
            return True, "ok"
        return False, "; ".join(messages) or "unknown integrity_check failure"
    except sqlite3.DatabaseError as exc:
        return False, f"sqlite3.DatabaseError: {exc}"
    except OSError as exc:
        return False, f"OSError: {exc}"
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def quarantine_and_reinit_sqlite(
    db_path: str | Path, now: datetime | None = None, pg_schema: str | None = None
) -> tuple[str | None, str]:
    """Move a corrupted SQLite DB (+ WAL/SHM files) to a timestamped quarantine file and reinitialize schema."""
    path_str = str(db_path)
    if is_postgres_dsn(path_str):
        store = StateStore(path_str, pg_schema=sanitize_pg_schema(pg_schema) if pg_schema else None)
        store.close()
        return None, "Verified PostgreSQL schema (remote PG clusters are not file-quarantined)"
    if path_str == ":memory:":
        return None, "in-memory database cannot be quarantined"

    ts = (now or datetime.now(timezone.utc)).strftime("%Y%m%d-%H%M%S")
    src = Path(path_str)
    quarantined: str | None = None

    if src.exists():
        dst = src.with_name(f"{src.name}.corrupt.{ts}")
        shutil.move(str(src), str(dst))
        quarantined = str(dst)

    # Also quarantine WAL/SHM/journal sidecars so SQLite doesn't replay corrupt pages
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(f"{path_str}{suffix}")
        if sidecar.exists():
            sidecar_dst = Path(f"{src.parent / src.name}.corrupt.{ts}{suffix}")
            try:
                shutil.move(str(sidecar), str(sidecar_dst))
            except OSError:
                sidecar.unlink(missing_ok=True)

    # Reinitialize fresh database schema
    store = StateStore(path_str)
    store.close()
    return quarantined, f"Reinitialized fresh SQLite database at {path_str}"


class SelfMetricsRegistry:
    """Thread-safe in-memory + DB-backed operational & self-health metrics."""

    def __init__(
        self,
        max_run_duration_sec: float = 900.0,
        max_hours_without_success: float = 26.0,
        min_disk_free_gib: float = 0.5,
    ) -> None:
        self._lock = threading.Lock()
        self.started_monotonic = time.monotonic()
        self.started_at = datetime.now(timezone.utc)

        # Watchdog thresholds
        self.max_run_duration_sec = max_run_duration_sec
        self.max_hours_without_success = max_hours_without_success
        self.min_disk_free_gib = min_disk_free_gib

        # Self-health counters & gauges
        self.self_checks_total: dict[str, int] = {"ok": 0, "recovered": 0, "degraded": 0, "unhealthy": 0}
        self.db_recoveries_total: int = 0
        self.sqlite_integrity_ok: bool = True
        self.last_self_check: SelfCheckResult | None = None
        self.recovery_history: list[dict[str, Any]] = []

        # Run watchdog & execution counters
        self.run_in_progress: bool = False
        self.current_run_started_monotonic: float | None = None
        self.current_run_stage: str = "idle"
        self.last_run_at: datetime | None = None
        self.last_success_at: datetime | None = None
        self.last_run_duration_sec: float = 0.0
        self.consecutive_failures: int = 0
        self.runs_total: dict[tuple[str, str], int] = {}  # (mode, status) -> count

        # Operational "how much work did SmartWorker do?" counters
        self.retries_total: dict[str, int] = {}  # decision -> count
        self.stale_purged_total: int = 0
        self.stale_reclaim_gib_total: float = 0.0
        self.cloud_offloaded_total: int = 0
        self.cloud_offload_gib_total: float = 0.0
        self.workflows_steered_total: int = 0
        self.steering_skipped_total: dict[str, int] = {}
        self.drift_events_total: int = 0

        # Latest point-in-time gauges from most recent run
        self.active_backup_jobs: int = 0
        self.growth_anomalies_last_run: int = 0
        self.workflows_tracked: int = 0
        self.pending_reclaims_active: int = 0
        self.readonly_devices_count: int = 0
        self.stuck_jobs_count: int = 0
        self.incidents_critical_active: int = 0
        self.incidents_warning_active: int = 0
        self.networker_restart_suggested: bool = False
        self.schedule_conflicts_active: int = 0
        self.schedule_gaps_critical_active: int = 0
        self.schedule_gaps_warning_active: int = 0
        self.schedule_merge_suggestions_active: int = 0
        self.verifications_confirmed_issue_active: int = 0
        self.verifications_warning_active: int = 0
        self.compression_anomalies_active: int = 0
        self.immutability_mismatches_active: int = 0
        self.immutability_stalled_cleanups_active: int = 0
        self.dd_gauges: dict[str, dict[str, float]] = {}

    def mark_run_started(self, stage: str = "running") -> None:
        with self._lock:
            self.run_in_progress = True
            self.current_run_started_monotonic = time.monotonic()
            self.current_run_stage = stage

    def mark_run_finished(
        self,
        mode: str,
        status: str,
        duration_sec: float,
        report: dict[str, Any] | None = None,
    ) -> None:
        now = datetime.now(timezone.utc)
        with self._lock:
            self.run_in_progress = False
            self.current_run_started_monotonic = None
            self.current_run_stage = "idle"
            self.last_run_at = now
            self.last_run_duration_sec = duration_sec
            key = (mode, status)
            self.runs_total[key] = self.runs_total.get(key, 0) + 1

            if status == "success":
                self.last_success_at = now
                self.consecutive_failures = 0
            elif status == "error":
                self.consecutive_failures += 1

            if report is not None:
                self.active_backup_jobs = int(report.get("active_jobs_detected", 0) or 0)
                self.growth_anomalies_last_run = len(report.get("growth_anomalies", []) or [])
                self.drift_events_total += len(report.get("drift_events", []) or [])
                self.readonly_devices_count = len(report.get("readonly_devices", []) or [])
                self.stuck_jobs_count = len(report.get("stuck_jobs", []) or [])
                incs = report.get("incidents", []) or []
                self.incidents_critical_active = sum(1 for i in incs if i.get("severity") == "CRITICAL")
                self.incidents_warning_active = sum(1 for i in incs if i.get("severity") == "WARNING")
                self.networker_restart_suggested = any(bool(i.get("suggest_networker_restart")) for i in incs)
                s_confs = report.get("schedule_conflicts", []) or []
                s_gaps = report.get("schedule_gaps", []) or []
                s_merges = report.get("schedule_merge_suggestions", []) or []
                self.schedule_conflicts_active = len(s_confs)
                self.schedule_gaps_critical_active = sum(1 for g in s_gaps if g.get("severity") == "CRITICAL")
                self.schedule_gaps_warning_active = sum(1 for g in s_gaps if g.get("severity") == "WARNING")
                self.schedule_merge_suggestions_active = len(s_merges)
                verifs = report.get("backup_verifications", []) or []
                self.verifications_confirmed_issue_active = sum(
                    1 for v in verifs if v.get("verdict") == "CONFIRMED_ISSUE"
                )
                self.verifications_warning_active = sum(
                    1 for v in verifs if v.get("severity") == "WARNING"
                )
                self.compression_anomalies_active = len(report.get("compression_anomalies", []) or [])
                imm_f = report.get("immutability_findings", []) or []
                self.immutability_mismatches_active = sum(
                    1 for f in imm_f if f.get("category") == "POLICY_MISMATCH"
                )
                self.immutability_stalled_cleanups_active = sum(
                    1 for f in imm_f if f.get("category") == "MATCH_CLEANUP_STALLED"
                )

                # Only count actual executed work in cumulative "work done" counters for apply mode,
                # while still tracking decision distribution for observability.
                for d in report.get("retry_decisions", []) or []:
                    dec = str(d.get("decision", "UNKNOWN"))
                    self.retries_total[dec] = self.retries_total.get(dec, 0) + 1

                if mode == "apply":
                    for c in report.get("cleanup_decisions", []) or []:
                        if c.get("decision") == "PURGE" and c.get("executed"):
                            self.stale_purged_total += 1
                            self.stale_reclaim_gib_total += float(c.get("estimated_reclaim_gib", 0.0) or 0.0)
                    for ct in report.get("cloud_tier_decisions", []) or []:
                        if ct.get("decision") == "MOVE_TO_CLOUD" and ct.get("executed"):
                            self.cloud_offloaded_total += 1
                            self.cloud_offload_gib_total += float(ct.get("estimated_active_relief_gib", 0.0) or 0.0)
                    for st in report.get("steering_evaluations", []) or []:
                        dec = str(st.get("decision", ""))
                        if dec == "SELECTED" and st.get("executed"):
                            self.workflows_steered_total += 1
                        elif dec != "SELECTED":
                            self.steering_skipped_total[dec] = self.steering_skipped_total.get(dec, 0) + 1

                for proj in report.get("dd_projections", []) or []:
                    dd_name = str(proj.get("name", ""))
                    if not dd_name:
                        continue
                    self.dd_gauges[dd_name] = {
                        "used_pct": float(proj.get("current_used_pct", 0.0) or 0.0),
                        "effective_pct": float(proj.get("effective_used_pct", 0.0) or 0.0),
                        "projected_final_pct": float(proj.get("projected_after_reclaim_pct", 0.0) or 0.0),
                        "cleanable_gib": float(proj.get("cleanable_gib", 0.0) or 0.0),
                        "pending_reclaim_gib": float(proj.get("existing_pending_reclaim_gib", 0.0) or 0.0),
                        "cloud_used_pct": float(proj.get("cloud_used_pct_before") or 0.0),
                    }

    def update_store_gauges(self, store: StateStore) -> None:
        wfs = store.list_workflow_states()
        reclaims = store.list_pending_reclaims(status="pending")
        with self._lock:
            self.workflows_tracked = len(wfs)
            self.pending_reclaims_active = len(reclaims)

    def run_self_check(
        self,
        db_path: str | Path,
        bootstrap_resync_fn: Callable[[], tuple[bool, str]] | None = None,
        now: datetime | None = None,
    ) -> SelfCheckResult:
        """Perform full self-healthcheck; auto-recover SQLite + re-pull data if corrupted."""
        now_dt = now or datetime.now(timezone.utc)
        issues: list[str] = []
        recovered = False
        quarantined_path: str | None = None
        resync_ok: bool | None = None
        resync_msg = ""

        # 1. Database integrity/connectivity check & SQLite automatic self-healing
        is_pg = is_postgres_dsn(db_path)
        db_backend = "postgresql" if is_pg else "sqlite"
        sqlite_ok, sqlite_msg = check_sqlite_integrity(db_path)
        if not sqlite_ok:
            if is_pg:
                log.error("PostgreSQL healthcheck failed: %s", sqlite_msg)
                issues.append(f"PostgreSQL connectivity/primary check failed: {sqlite_msg}")
            else:
                log.error("SQLite corruption detected on %s: %s — initiating auto-recovery", db_path, sqlite_msg)
                issues.append(f"SQLite corruption detected: {sqlite_msg}")
                try:
                    quarantined_path, reinit_msg = quarantine_and_reinit_sqlite(db_path, now=now_dt)
                    recovered = True
                    sqlite_ok, verify_msg = check_sqlite_integrity(db_path)
                    sqlite_msg = f"Auto-recovered ({reinit_msg}; post-check={verify_msg})"
                    with self._lock:
                        self.db_recoveries_total += 1
                        self.recovery_history.append(
                            {
                                "recovered_at": now_dt.isoformat(),
                                "quarantined_path": quarantined_path,
                                "reason": issues[0],
                            }
                        )

                    # Immediately restart initial setup & pull live data from NetWorker + DD
                    if bootstrap_resync_fn is not None:
                        try:
                            resync_ok, resync_msg = bootstrap_resync_fn()
                            if not resync_ok:
                                issues.append(f"Post-recovery bootstrap resync failed: {resync_msg}")
                        except Exception as exc:
                            resync_ok = False
                            resync_msg = f"Bootstrap resync error: {exc}"
                            issues.append(resync_msg)
                except Exception as exc:
                    sqlite_ok = False
                    sqlite_msg = f"Auto-recovery failed: {exc}"
                    issues.append(sqlite_msg)

        # 2. DB file size & disk free space check (SQLite local file only)
        db_size = 0
        disk_free_gib = 0.0
        path_str = str(db_path)
        if (not is_pg) and path_str != ":memory:":
            p = Path(path_str)
            if p.exists():
                db_size = p.stat().st_size
            target_dir = p.parent if p.parent.exists() else Path(".")
            usage = shutil.disk_usage(target_dir)
            disk_free_gib = usage.free / (1024.0 ** 3)
            if disk_free_gib < self.min_disk_free_gib:
                issues.append(
                    f"Low disk space on DB volume ({disk_free_gib:.2f} GiB free < {self.min_disk_free_gib:.2f} GiB)"
                )

        # 3. Hang watchdog & stale-success dead-man's switch
        with self._lock:
            in_prog = self.run_in_progress
            elapsed = (
                (time.monotonic() - self.current_run_started_monotonic)
                if (in_prog and self.current_run_started_monotonic is not None)
                else 0.0
            )
            hung = in_prog and elapsed > self.max_run_duration_sec
            if hung:
                issues.append(
                    f"Watchdog: run appears HUNG (elapsed {elapsed:.0f}s > limit {self.max_run_duration_sec:.0f}s "
                    f"at stage '{self.current_run_stage}')"
                )

            consec_fail = self.consecutive_failures
            if consec_fail >= 3:
                issues.append(f"Consecutive run failures reached {consec_fail}")

            stale_success = False
            if self.last_success_at is not None:
                hours_since = (now_dt - self.last_success_at).total_seconds() / 3600.0
                if hours_since > self.max_hours_without_success:
                    stale_success = True
                    issues.append(
                        f"Dead-man switch: {hours_since:.1f}h since last successful run "
                        f"(limit {self.max_hours_without_success:.1f}h)"
                    )

            # Determine overall status
            if not sqlite_ok or hung:
                overall = "unhealthy"
            elif recovered and (resync_ok is not False):
                overall = "recovered"
            elif issues:
                overall = "degraded"
            else:
                overall = "healthy"

            self.sqlite_integrity_ok = sqlite_ok
            bucket = "ok" if overall == "healthy" else overall
            self.self_checks_total[bucket] = self.self_checks_total.get(bucket, 0) + 1

            result = SelfCheckResult(
                checked_at=now_dt,
                status=overall,
                sqlite_ok=sqlite_ok,
                sqlite_message=sqlite_msg,
                recovered_from_corruption=recovered,
                quarantined_path=quarantined_path,
                bootstrap_resync_ok=resync_ok,
                bootstrap_resync_message=resync_msg,
                run_in_progress=in_prog,
                run_hung=hung,
                run_elapsed_sec=elapsed,
                db_size_bytes=db_size,
                disk_free_gib=disk_free_gib,
                consecutive_failures=consec_fail,
                stale_since_last_success=stale_success,
                issues=issues,
                db_backend=db_backend,
            )
            self.last_self_check = result
            return result

    def snapshot_json(self) -> dict[str, Any]:
        with self._lock:
            uptime = time.monotonic() - self.started_monotonic
            elapsed = (
                (time.monotonic() - self.current_run_started_monotonic)
                if (self.run_in_progress and self.current_run_started_monotonic is not None)
                else 0.0
            )
            hung = self.run_in_progress and elapsed > self.max_run_duration_sec
            return {
                "uptime_seconds": round(uptime, 1),
                "started_at": self.started_at.isoformat(),
                "sqlite_integrity_ok": self.sqlite_integrity_ok,
                "db_recoveries_total": self.db_recoveries_total,
                "recovery_history": list(self.recovery_history[-10:]),
                "self_checks_total": dict(self.self_checks_total),
                "last_self_check": self.last_self_check.to_dict() if self.last_self_check else None,
                "watchdog": {
                    "run_in_progress": self.run_in_progress,
                    "current_stage": self.current_run_stage,
                    "run_elapsed_sec": round(elapsed, 2),
                    "run_hung": hung,
                    "max_run_duration_sec": self.max_run_duration_sec,
                    "max_hours_without_success": self.max_hours_without_success,
                    "last_run_at": self.last_run_at.isoformat() if self.last_run_at else None,
                    "last_success_at": self.last_success_at.isoformat() if self.last_success_at else None,
                    "last_run_duration_sec": round(self.last_run_duration_sec, 3),
                    "consecutive_failures": self.consecutive_failures,
                },
                "work_counters": {
                    "runs_total": {f"{m}:{s}": c for (m, s), c in self.runs_total.items()},
                    "retries_total": dict(self.retries_total),
                    "stale_purged_total": self.stale_purged_total,
                    "stale_reclaim_gib_total": round(self.stale_reclaim_gib_total, 1),
                    "cloud_offloaded_total": self.cloud_offloaded_total,
                    "cloud_offload_gib_total": round(self.cloud_offload_gib_total, 1),
                    "workflows_steered_total": self.workflows_steered_total,
                    "steering_skipped_total": dict(self.steering_skipped_total),
                    "drift_events_total": self.drift_events_total,
                },
                "gauges": {
                    "active_backup_jobs": self.active_backup_jobs,
                    "growth_anomalies_last_run": self.growth_anomalies_last_run,
                    "workflows_tracked": self.workflows_tracked,
                    "pending_reclaims_active": self.pending_reclaims_active,
                    "readonly_devices_count": self.readonly_devices_count,
                    "stuck_jobs_count": self.stuck_jobs_count,
                    "incidents_critical_active": self.incidents_critical_active,
                    "incidents_warning_active": self.incidents_warning_active,
                    "networker_restart_suggested": self.networker_restart_suggested,
                    "schedule_conflicts_active": self.schedule_conflicts_active,
                    "schedule_gaps_critical_active": self.schedule_gaps_critical_active,
                    "schedule_gaps_warning_active": self.schedule_gaps_warning_active,
                    "schedule_merge_suggestions_active": self.schedule_merge_suggestions_active,
                    "verifications_confirmed_issue_active": self.verifications_confirmed_issue_active,
                    "verifications_warning_active": self.verifications_warning_active,
                    "compression_anomalies_active": self.compression_anomalies_active,
                    "immutability_mismatches_active": self.immutability_mismatches_active,
                    "immutability_stalled_cleanups_active": self.immutability_stalled_cleanups_active,
                    "data_domains": {k: dict(v) for k, v in self.dd_gauges.items()},
                },
            }

    def render_prometheus(self) -> str:
        """Render standard Prometheus text exposition format (0.0.4)."""
        snap = self.snapshot_json()
        wd = snap["watchdog"]
        wc = snap["work_counters"]
        g = snap["gauges"]
        last_sc = snap["last_self_check"] or {}
        is_up = 1 if (snap["sqlite_integrity_ok"] and not wd["run_hung"] and wd["consecutive_failures"] < 3) else 0

        lines: list[str] = [
            "# HELP smartworker_up 1 if SmartWorker self-health is healthy/recovered, 0 if unhealthy or hung.",
            "# TYPE smartworker_up gauge",
            f"smartworker_up {is_up}",
            "# HELP smartworker_uptime_seconds Process uptime in seconds.",
            "# TYPE smartworker_uptime_seconds gauge",
            f"smartworker_uptime_seconds {snap['uptime_seconds']}",
            "# HELP smartworker_sqlite_integrity_ok 1 if SQLite PRAGMA integrity_check passed, 0 otherwise.",
            "# TYPE smartworker_sqlite_integrity_ok gauge",
            f"smartworker_sqlite_integrity_ok {1 if snap['sqlite_integrity_ok'] else 0}",
            "# HELP smartworker_db_recoveries_total Total automatic SQLite corruption recoveries performed.",
            "# TYPE smartworker_db_recoveries_total counter",
            f"smartworker_db_recoveries_total {snap['db_recoveries_total']}",
            "# HELP smartworker_db_size_bytes SQLite database file size in bytes.",
            "# TYPE smartworker_db_size_bytes gauge",
            f"smartworker_db_size_bytes {int(last_sc.get('db_size_bytes', 0))}",
            "# HELP smartworker_run_in_progress 1 if an orchestrator run is currently executing.",
            "# TYPE smartworker_run_in_progress gauge",
            f"smartworker_run_in_progress {1 if wd['run_in_progress'] else 0}",
            "# HELP smartworker_run_hung 1 if an executing run exceeded max_run_duration_sec watchdog.",
            "# TYPE smartworker_run_hung gauge",
            f"smartworker_run_hung {1 if wd['run_hung'] else 0}",
            "# HELP smartworker_consecutive_failures Consecutive failed SmartWorker runs.",
            "# TYPE smartworker_consecutive_failures gauge",
            f"smartworker_consecutive_failures {wd['consecutive_failures']}",
            "# HELP smartworker_last_run_duration_seconds Duration of the last completed run.",
            "# TYPE smartworker_last_run_duration_seconds gauge",
            f"smartworker_last_run_duration_seconds {wd['last_run_duration_sec']}",
            "# HELP smartworker_self_checks_total Self-healthcheck runs by result.",
            "# TYPE smartworker_self_checks_total counter",
        ]
        for res, cnt in sorted(snap["self_checks_total"].items()):
            lines.append(f'smartworker_self_checks_total{{result="{res}"}} {cnt}')

        lines.extend([
            "# HELP smartworker_runs_total Total SmartWorker pipeline runs by mode and status.",
            "# TYPE smartworker_runs_total counter",
        ])
        for key, cnt in sorted(wc["runs_total"].items()):
            mode, status = key.split(":", 1)
            lines.append(f'smartworker_runs_total{{mode="{mode}",status="{status}"}} {cnt}')

        lines.extend([
            "# HELP smartworker_retries_total Failed job classifications and retries by decision.",
            "# TYPE smartworker_retries_total counter",
        ])
        for dec, cnt in sorted(wc["retries_total"].items()):
            lines.append(f'smartworker_retries_total{{decision="{dec}"}} {cnt}')

        lines.extend([
            "# HELP smartworker_stale_purged_total Total stale/expired savesets purged in apply mode.",
            "# TYPE smartworker_stale_purged_total counter",
            f"smartworker_stale_purged_total {wc['stale_purged_total']}",
            "# HELP smartworker_stale_reclaim_gib_total Estimated Active Tier GiB reclaimed via stale purges.",
            "# TYPE smartworker_stale_reclaim_gib_total counter",
            f"smartworker_stale_reclaim_gib_total {wc['stale_reclaim_gib_total']}",
            "# HELP smartworker_cloud_offloaded_total Total oldest objects offloaded to Cloud Tier in apply mode.",
            "# TYPE smartworker_cloud_offloaded_total counter",
            f"smartworker_cloud_offloaded_total {wc['cloud_offloaded_total']}",
            "# HELP smartworker_cloud_offload_gib_total Estimated Active Tier GiB offloaded to Cloud Tier.",
            "# TYPE smartworker_cloud_offload_gib_total counter",
            f"smartworker_cloud_offload_gib_total {wc['cloud_offload_gib_total']}",
            "# HELP smartworker_workflows_steered_total Total workflow trees steered across Data Domains.",
            "# TYPE smartworker_workflows_steered_total counter",
            f"smartworker_workflows_steered_total {wc['workflows_steered_total']}",
            "# HELP smartworker_drift_events_total Out-of-band admin drift events detected.",
            "# TYPE smartworker_drift_events_total counter",
            f"smartworker_drift_events_total {wc['drift_events_total']}",
            "# HELP smartworker_workflows_tracked Workflows tracked in SQLite state.",
            "# TYPE smartworker_workflows_tracked gauge",
            f"smartworker_workflows_tracked {g['workflows_tracked']}",
            "# HELP smartworker_pending_reclaims_active Active pending DD reclamation entries.",
            "# TYPE smartworker_pending_reclaims_active gauge",
            f"smartworker_pending_reclaims_active {g['pending_reclaims_active']}",
            "# HELP smartworker_growth_anomalies_last_run Growth anomalies detected on the last run.",
            "# TYPE smartworker_growth_anomalies_last_run gauge",
            f"smartworker_growth_anomalies_last_run {g['growth_anomalies_last_run']}",
            "# HELP smartworker_active_backup_jobs Active NetWorker jobs observed on the last run.",
            "# TYPE smartworker_active_backup_jobs gauge",
            f"smartworker_active_backup_jobs {g['active_backup_jobs']}",
            "# HELP smartworker_readonly_devices_count NetWorker DD Boost devices currently marked read-only or service mode.",
            "# TYPE smartworker_readonly_devices_count gauge",
            f"smartworker_readonly_devices_count {g['readonly_devices_count']}",
            "# HELP smartworker_stuck_jobs_count Active NetWorker jobs stuck/zombie beyond stuck_job_hours.",
            "# TYPE smartworker_stuck_jobs_count gauge",
            f"smartworker_stuck_jobs_count {g['stuck_jobs_count']}",
            "# HELP smartworker_incidents_active Active operational incidents detected on last run by severity.",
            "# TYPE smartworker_incidents_active gauge",
            f'smartworker_incidents_active{{severity="critical"}} {g["incidents_critical_active"]}',
            f'smartworker_incidents_active{{severity="warning"}} {g["incidents_warning_active"]}',
            "# HELP smartworker_networker_restart_suggested 1 if SmartWorker recommends restarting NetWorker services (read-only/zombie cascade).",
            "# TYPE smartworker_networker_restart_suggested gauge",
            f"smartworker_networker_restart_suggested {1 if g['networker_restart_suggested'] else 0}",
            "# HELP smartworker_schedule_conflicts_active Overlapping NetWorker backup schedules causing false-positive failures.",
            "# TYPE smartworker_schedule_conflicts_active gauge",
            f"smartworker_schedule_conflicts_active {g['schedule_conflicts_active']}",
            "# HELP smartworker_schedule_gaps_active Backup retention/coverage gaps detected on last run by severity.",
            "# TYPE smartworker_schedule_gaps_active gauge",
            f'smartworker_schedule_gaps_active{{severity="critical"}} {g["schedule_gaps_critical_active"]}',
            f'smartworker_schedule_gaps_active{{severity="warning"}} {g["schedule_gaps_warning_active"]}',
            "# HELP smartworker_schedule_merge_suggestions_active Consolidated schedule merge blueprints suggested.",
            "# TYPE smartworker_schedule_merge_suggestions_active gauge",
            f"smartworker_schedule_merge_suggestions_active {g['schedule_merge_suggestions_active']}",
            "# HELP smartworker_backup_verifications_active 4-quadrant backup file-size/timestamp verification alerts.",
            "# TYPE smartworker_backup_verifications_active gauge",
            f'smartworker_backup_verifications_active{{verdict="confirmed_issue"}} {g["verifications_confirmed_issue_active"]}',
            f'smartworker_backup_verifications_active{{verdict="warning"}} {g["verifications_warning_active"]}',
            "# HELP smartworker_compression_anomalies_active Active DD MTree/saveset compression inconsistencies (e.g. 1x vs 30x peers).",
            "# TYPE smartworker_compression_anomalies_active gauge",
            f"smartworker_compression_anomalies_active {g['compression_anomalies_active']}",
            "# HELP smartworker_immutability_findings_active Active DD MTree Retention Lock policy mismatches and stalled MTree cleanups.",
            "# TYPE smartworker_immutability_findings_active gauge",
            f'smartworker_immutability_findings_active{{category="policy_mismatch"}} {g["immutability_mismatches_active"]}',
            f'smartworker_immutability_findings_active{{category="match_cleanup_stalled"}} {g["immutability_stalled_cleanups_active"]}',
        ])

        if g["data_domains"]:
            lines.extend([
                "# HELP smartworker_datadomain_used_pct Current Data Domain Active Tier used percent.",
                "# TYPE smartworker_datadomain_used_pct gauge",
            ])
            for dd, vals in sorted(g["data_domains"].items()):
                lines.append(f'smartworker_datadomain_used_pct{{dd="{dd}"}} {vals["used_pct"]:.2f}')
            lines.extend([
                "# HELP smartworker_datadomain_effective_pct Effective Data Domain Active Tier percent after cleanable/pending.",
                "# TYPE smartworker_datadomain_effective_pct gauge",
            ])
            for dd, vals in sorted(g["data_domains"].items()):
                lines.append(f'smartworker_datadomain_effective_pct{{dd="{dd}"}} {vals["effective_pct"]:.2f}')
            lines.extend([
                "# HELP smartworker_datadomain_cloud_used_pct Data Domain Cloud Tier used percent.",
                "# TYPE smartworker_datadomain_cloud_used_pct gauge",
            ])
            for dd, vals in sorted(g["data_domains"].items()):
                lines.append(f'smartworker_datadomain_cloud_used_pct{{dd="{dd}"}} {vals["cloud_used_pct"]:.2f}')

        return "\n".join(lines) + "\n"
