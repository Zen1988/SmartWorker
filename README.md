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

### 2. Configure for a Real NetWorker + Data Domain Environment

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

### 3. Run Unit & End-to-End Tests

```bash
python3 -m unittest discover -s tests -v
```
