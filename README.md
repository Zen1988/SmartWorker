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
9. **Schedule Conflict Scanner, 1-Click Orchestration & Smart Client Onboarding**
   * Scans NetWorker workflow/action schedules across Hourly, Daily, Weekly, and Monthly cadences to pinpoint overlapping windows (`DAILY_WEEKLY_COLLISION`, `HOURLY_WINDOW_COLLISION`, `WEEKLY_MONTHLY_COLLISION`) and suppresses correlated false-positive failures (`FALSE_POSITIVE_SCHEDULE_CONFLICT`).
   * **1-Click Schedule Orchestration:** Apply individual merge blueprints, fix individual retention/coverage gaps, or click **Orchestrate All Schedule Fixes** (`POST /api/v1/schedules/orchestrate`) to consolidate workflows, inject hourly blackout windows, and upgrade retention via NetWorker REST API or `nsradmin`.
   * **Smart Client Onboarding:** Just specify how many recovery days you want to keep (e.g., `7` days) via UI, `POST /api/v1/onboarding/plan|provision`, or `smartworker onboard --client <host> --days 7` — SmartWorker automatically computes recovery-safe retention/browse (`>= 15d` for 7d weekly full so `>= 2` full backups stay on disk for previous-week incremental jumps), selects the healthiest Data Domain/pool, picks a conflict-free start window, and pairs hourly blackout windows if requested.
10. **Least-Privilege NetWorker Admin Portal (Multi-User RBAC, Encrypted Vault & Local Break-Glass Recovery)**
    * Use SmartWorker as your team's primary NetWorker admin console so operators do not need direct NetWorker NMC/root access except for deep troubleshooting.
    * Four RBAC roles (`viewer`, `operator`, `senior_operator`, `admin`), scrypt password hashing, brute-force lockout protection, SHA-256 session tokens, immutable `security_audit_log`, and `AES-256-GCM` encrypted SQLite credential vault (`auth_vault.db`).
    * **Local Break-Glass Admin Recovery:** If all admins are locked out or forget logins, run `python3 -m smartworker reset-admin-password --auth-db /data/auth_vault.db --username admin` locally on the host/container to unlock the account, revoke stale sessions, and generate a high-entropy random password.
11. **CyberArk PAM Integration (PSM Launch + CPM Password Rotation)**
    * **PSM Launch:** Stable WebForm Dispatcher field IDs (`#login-username`, `#login-password`, `#btn-login-submit`) on `/login` PLUS single-use short-lived launch tokens (`POST /api/v1/cyberark/launch-token` -> `/?cyberark_token=...`).
    * **CPM Password Rotation:** Full CyberArk CPM lifecycle endpoints (`POST /api/v1/cyberark/verify`, `/rotate-password`, `/reconcile`) supporting both SmartWorker user accounts and live encrypted rotation of vaulted NetWorker/Data Domain service credentials.
12. **Role-Gated Direct NetWorker & Data Domain CLI Console**
    * Run allowlisted NetWorker (`mminfo`, `jobquery`, `nsrinfo`, read-only `nsradmin-print`, `nsrworkflow`, `jobkill`, `nsrim`, `nsrstage`, `nsrmm-delete`, `nsradmin-update`) and Data Domain (`df`, `filesys status`, `mtree list`, `filesys clean start`) commands directly from SmartWorker (`POST /api/v1/cli/execute` or Web UI **Direct CLI Console** tab) with strict shell-injection blocking, role gating, and audit logging.
13. **Daily Genuine Backup Failure Email Alerts**
    * Sends low-noise HTML + plain-text daily email digests (`smtplib`) to NetWorker admins and schedule watchers (`[alerts]` / `/api/v1/alerts/config` & `/api/v1/alerts/send`), automatically filtering out `FALSE_POSITIVE_SCHEDULE_CONFLICT` noise and deduplicating to once per day (`daily_once = true`).
14. **2-Week (14-Day) Policy & Tenant Backup Size Trending Dashboard**
    * Pure-SVG (zero external CDN) 14-day stacked trending dashboard grouped by Protection Policy (`GET /api/v1/trends/policies?days=14`) plus multi-tenant backup schedule size comparison (`GET /api/v1/trends/tenants?days=14`) showing latest day, 14-day average, peak day, estimated post-comp volume, and week-over-week delta.
15. **4-Quadrant Backup File-Size & Timestamp Truth Verification (Never Trust NetWorker Status Alone)**
    * Drills into each backup saveset's file index (`nsrinfo -V` / REST `/backups/{ssid}/files`) to confirm actual non-zero file size and file timestamps:
      * `NW=success` + non-zero file(s) with timestamp → `CONFIRMED_SUCCESS` (`OK`)
      * `NW=success` + missing file or `0 B` → `WARN_SUCCESS_NO_FILE` (`WARNING` — warns without assuming mandatory outage)
      * `NW=failed` + non-zero file(s) exist → `WARN_FAIL_BUT_FILE_EXISTS` (`WARNING` — warns, does not assume safe)
      * `NW=failed` + missing file or `0 B` → `CONFIRMED_ISSUE` (`CRITICAL` — confirmed backup failure included in email alerts, syslog & Prometheus)
16. **Toggleable RFC 5424 Syslog Forwarding & Startup-Login Periodic Monitoring Poller**
    * Latest IETF **RFC 5424** structured-data syslog emitter (`[smartworker@49152 ...]`) supporting UDP (RFC 5426), TCP octet-counting/newline (RFC 6587), and TLS (RFC 5425), toggleable on/off via `[syslog]`, `PUT /api/v1/syslog/config`, and the Admin UI.
    * Configurable startup login & periodic monitoring poller (`[monitoring]` / `login_on_startup = true` / `POST /api/v1/monitoring/poll-now`) so SmartWorker logs into NetWorker at least once automatically to poll health, policy trends, and file-size verifications.
17. **High-Availability PostgreSQL Cluster Backend & Stateless Multi-Replica Scaling**
    * Run 2+ stateless SmartWorker containers behind a load balancer backed by a PostgreSQL cluster (`SMARTWORKER_DB_URL=postgresql://user:pass@pg1:5432,pg2:5432/smartworker?target_session_attrs=read-write` + shared `SMARTWORKER_VAULT_KEY`) so rolling OS/image patching never loses RBAC users, active sessions, vaulted secrets, managed instances, or run history.
    * Shared RBAC, sessions, encrypted vault, and instance registry live in PostgreSQL schema `sw_auth`; each NetWorker tenant gets its own isolated PostgreSQL schema (`sw_<instance_id>`).
    * Built-in PostgreSQL advisory locks prevent duplicate monitoring polls across replicas, and `smartworker migrate-sqlite-to-pg` migrates existing SQLite installs to PostgreSQL in one command (see `docker-compose.ha-postgres.yml`).
18. **Immutability (MTree Retention Lock), Compression Consistency & Stalled MTree Cleanup Resolver**
    * **Cross-Peer Compression Inconsistency Audit:** Flags MTrees and savesets where compression is not happening (~`1x`) or severely lags peers (e.g., `1x` vs `30x` peer median), calculates wasted physical GiB, and elevates to `CRITICAL` (`IMMUTABLE_UNCOMPRESSED_BLOAT`) when Retention Lock is enabled so uncompressed data is not locked long-term.
    * **Phase 1 — NetWorker Expiry vs DD MTree Min/Max/Own Retention Mismatches:** Detects `MISMATCH_NW_BELOW_MTREE_MIN`, `MISMATCH_NW_ABOVE_MTREE_MAX`, `MISMATCH_DD_RETENTION_EXCEEDS_NW`, and `MISMATCH_LOCK_MODE_INCOMPATIBLE` with 1-click alignment (either align DD MTree bounds or align NetWorker policy retention).
    * **Phase 2 — Policy Matches, Yet MTree Cleanup Stalled:** Pinpoints exact blockers preventing reclamation (`MATCH_STALLED_STALE_SNAPSHOTS`, `MATCH_STALLED_NW_EXPIRED_UNPURGED`, `MATCH_STALLED_DEPENDENCY_CHAIN`, `MATCH_STALLED_GOVERNANCE_LOCK`, `MATCH_STALLED_COMPLIANCE_LOCK`, `MATCH_STALLED_REPLICATION_LAG`, `MATCH_STALLED_ORPHANED_FILES`, `MATCH_STALLED_DD_CLEAN_OVERDUE`) and provides deterministic safe dry-run/apply resolution (`GET /api/v1/immutability/audit`, `POST /api/v1/immutability/resolve`, `smartworker immutability-audit|immutability-resolve`, and Web UI **Immutability & Compression** tab) while strictly refusing unsafe Compliance-mode lock reverts.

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
