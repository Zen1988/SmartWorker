# SmartWorker

Stateful, deterministic daily healthcheck, smart auto-retry, full-backup growth anomaly detector, and capacity-aware Data Domain steering engine for **Dell EMC NetWorker** + **Data Domain**.

Zero external Python runtime dependencies (pure Python 3.11+ stdlib + SQLite) so it deploys cleanly on air-gapped or tightly firewalled enterprise backup servers.

---

## Core Capabilities

1. **Dual-Backend Adapters with Automatic Fallback (REST + CLI/SSH)**
   * **NetWorker:** REST API v3 (`nwrestapi:9090`) **and** CLI (`mminfo`, `nsradmin`, `nsrinfo`, `nsrworkflow`, `jobquery` — local or over SSH).
   * **Data Domain:** DD REST API (`port 3009`) **and** DD SSH CLI (`df`, `filesys status`, `filesys clean status`, `mtree list`).
   * `backend = "auto"` tries REST first and falls back to CLI/SSH automatically when web/REST endpoints are disabled or unreachable.
2. **State Reconciliation & Drift Detection (SQLite)**
   * Pulls live NetWorker + Data Domain state on every run and compares against SQLite state.
   * Detects out-of-band manual admin moves (`drift_events`).
   * Tracks **pending reclamation lag** (`pending_reclaims`) while moved-off savesets wait for retention expiry + Data Domain `filesys clean`, preventing Day-2 over-evacuation.
3. **Smart Failure Classifier & Auto-Retry**
   * Runs failed jobs through an extensible regex ruleset ([config/retry_rules.example.json](config/retry_rules.example.json)).
   * **Strict safety precedence:** Credential/authentication failures (`ORA-01017`, `Logon failure`, `authentication failed`, `nsrauth`, etc.) are **always blocked** (`BLOCK_CREDENTIAL`) to avoid service-account lockouts.
   * Capacity-full and missing-target/config errors are blocked from blind retries.
   * Transient errors (RPC/network timeout, VSS/vProxy snapshot contention) are retried with a daily cap and allowed-window guard (restarting failed actions only).
4. **Full Backup Growth Anomaly Detection & VM / File Drill-Down**
   * Tracks full backup history per `(client, saveset / VM)` against steady/linear baselines (OLS slope + median).
   * Flags `SIZE_JUMP`, `NEW_OBJECT`, and `DEDUP_DROP` (sudden post-comp degradation).
   * Performs targeted drill-down **only on flagged savesets**:
     * **VMware (vProxy):** pinpoints exact VM, grown VMDK, or CBT reset.
     * **Filesystem:** diffs NetWorker Client File Index (`nsrinfo -V` / REST CFI) between previous and latest full to report exact new/grown files.
5. **3-Tier Deterministic Capacity Relief Ladder (`--dry-run` by default)**
   * **Tier 1 — Stale / Expired / Aborted Cleanup & DD Cleaning:** Scans NetWorker for expired/recyclable, aborted, incomplete, and suspect savesets (`mminfo`), enforces a safety grace period (48h) and unexpired-retention guard, purges stale garbage (`nsrmm -y -d -S`), runs `nsrim -X`, and triggers Data Domain `filesys clean start` when cleanable space crosses threshold.
   * **Tier 2 — Oldest-First Cloud Tier Offload:** If Active Tier effective usage is still high (`>= 82%`), selects the **oldest eligible Active Tier objects** (`age >= 14 days` so recent restores remain fast on Active Tier) without exceeding the Cloud Tier ceiling (`85%`), triggering DD native `data-movement start` or NetWorker `nsrstage` to a Cloud Tier pool.
   * **Tier 3 — Cross-DD Workflow Steering:** Only if Active Tier effective usage is *still* `>= 85%` after Tier 1 + Tier 2 relief (and a healthy Target DD is `<= 70%`), simulates cold-start dedup impact per workflow tree, skips "elephant" jobs exceeding Target DD ceiling (`80%`), skips Clone/CCR conflicts and unresolved growth-spike bloat, and records every `SELECTED` / `SKIP_*` calculation in SQLite.
6. **Self-Observability, Hang Watchdog & SQLite Corruption Auto-Recovery**
   * **SQLite Integrity & Self-Healing:** Periodically checks `PRAGMA integrity_check` (and before runs). If corruption is detected, SmartWorker quarantines the corrupt DB + WAL/SHM sidecars (`*.corrupt.<timestamp>`), reinitializes a clean SQLite schema, and immediately executes a read-only **bootstrap resync** to re-pull live Data Domain snapshots, NetWorker workflows, and full-saveset baselines.
   * **Hang Watchdog & Dead-Man Switch:** Tracks in-flight run duration (`max_run_duration_sec`), consecutive failures, disk free space on the DB volume, and time since last successful run. `/healthz` automatically returns **HTTP 503** if a run hangs or SQLite is unrecoverable so Docker/Kubernetes restarts the container.
   * **Prometheus `/metrics` & JSON `/api/v1/metrics`:** Exposes `smartworker_up`, `smartworker_sqlite_integrity_ok`, `smartworker_db_recoveries_total`, `smartworker_run_hung`, `smartworker_runs_total`, `smartworker_stale_purged_total`, `smartworker_cloud_offloaded_total`, `smartworker_workflows_steered_total`, `smartworker_retries_total`, and per-DD usage gauges.
7. **Read-Only DD & Stuck/Zombie Job Incident Correlation**
   * Inspects NetWorker DD Boost device states (`read_only`, `service_mode`), Data Domain filesystem status (`read_only`), active job durations (`stuck_job_hours`), and read-only/capacity failure storms.
   * Stuck/zombie jobs never blind SmartWorker's quiet-window check; transient retries onto a read-only DD are automatically held (`BLOCK_DD_READONLY`).
   * Surfaces a `CRITICAL` **Incident Advisory** (`SUGGEST_RESTART_NETWORKER_SERVICE`) with a tailored step-by-step runbook (freeing DD space first if `>= 95%`, restarting NetWorker services to clear zombie `nsrmmd`/`nsrjobd` locks, and returning DD Boost devices to Read-Write), plus Prometheus gauge `smartworker_networker_restart_suggested`.
8. **Multi-Tenant NetWorker Support (Isolated Per-Instance DBs, Configs & Metrics)**
   * Manage multiple independent NetWorker servers (e.g., separated by Dell licensing, region, or BU) from one container/UI.
   * Each instance owns its own isolated SQLite database (`/data/instances/<instance_id>/smartworker.db`), its own TOML config (`/config/instances/<instance_id>.toml`), its own watchdog & corruption auto-recovery, and `instance="<id>"`-labeled Prometheus metrics.
   * Register new instances live via `POST /api/v1/instances` or the Web UI **+ Add Instance** modal, and execute fleet-wide runs via `POST /api/v1/runs/all`.

---

## Quick Start

### 1. Run the Deterministic Mock Dry-Run Simulation
Inspect all calculations (retry decisions, growth spikes + file/VM drill-down, elephant-job skip, and Before -> After DD projection) with zero setup:

```bash
python3 -m smartworker run --mock --dry-run
```

Export structured JSON:

```bash
python3 -m smartworker run --mock --dry-run --json
```

### 2. Run the Web UI & REST API Server (Local or Container)

Start the Web UI + FastAPI REST server locally:

```bash
pip install -e ".[server]"
python3 -m smartworker serve --mock --port 8080
# Web UI:      http://localhost:8080/
# OpenAPI/Doc: http://localhost:8080/docs
# Health:      http://localhost:8080/healthz
```

Or run in Docker (`Dockerfile` + `docker-compose.yml` included):

```bash
docker compose up --build -d
```

**REST API Examples:**

```bash
# Deterministic dry-run with custom threshold overrides
curl -s -X POST http://localhost:8080/api/v1/runs \
  -H "Content-Type: application/json" \
  -d '{"apply": false, "mock": true, "overrides": {"source_high_water_pct": 85, "target_max_after_move_pct": 80}}' | jq

# Trigger live apply run (e.g. from cron / Jenkins / Kubernetes CronJob)
curl -s -X POST http://localhost:8080/api/v1/runs \
  -H "Content-Type: application/json" \
  -d '{"apply": true, "force": false}' | jq

# Inspect SQLite state, tracked workflows, pending reclaims, and recent runs
curl -s http://localhost:8080/api/v1/state | jq
```

### 3. Configure for a Real NetWorker + Data Domain Environment

```bash
python3 -m smartworker init-config -o smartworker.toml
# Edit smartworker.toml with your NetWorker & Data Domain hosts/pools
export NW_PASSWORD='...'
export DD01_PASSWORD='...'
export DD02_PASSWORD='...'

# Always preview exact calculations first (default mode is --dry-run)
python3 -m smartworker run -c smartworker.toml --dry-run

# Apply approved retries and steering moves
python3 -m smartworker run -c smartworker.toml --apply

# Inspect SQLite state (recent runs, tracked workflows, pending reclaims)
python3 -m smartworker status --db smartworker.db
```

### 4. Run Unit & End-to-End Tests

```bash
python3 -m unittest discover -s tests -v
```
