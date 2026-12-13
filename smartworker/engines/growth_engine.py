"""Full backup growth baseline, anomaly detection, and targeted VM/CFI file drill-down."""

from __future__ import annotations

import statistics
from datetime import datetime

from smartworker.adapters.base import AdapterError, NetWorkerAdapter
from smartworker.config import GrowthConfig
from smartworker.db import StateStore
from smartworker.models import FileDelta, FileIndexEntry, GrowthAnomaly, SavesetRecord

BYTES_PER_GIB = 1024.0 ** 3


def fit_linear_baseline(points: list[tuple[float, float]]) -> tuple[float, float]:
    """Deterministic Ordinary Least Squares linear fit: y = slope * x + intercept.

    `points` is a list of (day_offset, size_gib).
    """
    n = len(points)
    if n < 2:
        return 0.0, points[0][1] if points else 0.0

    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    denom = sum((x - mean_x) ** 2 for x in xs)
    if denom <= 1e-9:
        return 0.0, mean_y
    slope = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / denom
    intercept = mean_y - slope * mean_x
    return slope, intercept


def diff_file_indexes(
    previous_entries: list[FileIndexEntry],
    current_entries: list[FileIndexEntry],
    limit: int = 10,
) -> list[FileDelta]:
    """Compute top new or grown files between two NetWorker Client File Index snapshots."""
    prev_map: dict[str, int] = {}
    for e in previous_entries:
        prev_map[e.path] = prev_map.get(e.path, 0) + e.size_bytes

    curr_map: dict[str, int] = {}
    for e in current_entries:
        curr_map[e.path] = curr_map.get(e.path, 0) + e.size_bytes

    deltas: list[FileDelta] = []
    for path, curr_bytes in curr_map.items():
        prev_bytes = prev_map.get(path, 0)
        diff_bytes = curr_bytes - prev_bytes
        if diff_bytes <= 0:
            continue
        deltas.append(
            FileDelta(
                path=path,
                previous_gib=prev_bytes / BYTES_PER_GIB,
                current_gib=curr_bytes / BYTES_PER_GIB,
                delta_gib=diff_bytes / BYTES_PER_GIB,
                status="new" if prev_bytes == 0 else "grown",
            )
        )
    deltas.sort(key=lambda d: d.delta_gib, reverse=True)
    return deltas[:limit]


def diff_vm_savesets(previous: SavesetRecord, latest: SavesetRecord, limit: int = 10) -> list[FileDelta]:
    """Pinpoint VMDK growth or CBT reset on a flagged VMware (vProxy) saveset."""
    contributors: list[FileDelta] = []
    if previous.cbt_enabled is True and latest.cbt_enabled is False:
        contributors.append(
            FileDelta(
                path=f"VM '{latest.vm_name or latest.saveset_name}' CBT status",
                previous_gib=previous.logical_gib,
                current_gib=latest.logical_gib,
                delta_gib=latest.logical_gib - previous.logical_gib,
                status="cbt_reset",
            )
        )

    for disk, curr_gib in latest.vmdk_sizes_gib.items():
        prev_gib = previous.vmdk_sizes_gib.get(disk, 0.0)
        delta = curr_gib - prev_gib
        if delta > 0.5:
            contributors.append(
                FileDelta(
                    path=f"{latest.vm_name or latest.saveset_name} :: {disk}",
                    previous_gib=prev_gib,
                    current_gib=curr_gib,
                    delta_gib=delta,
                    status="new" if prev_gib == 0 else "vmdk_grown",
                )
            )
    contributors.sort(key=lambda d: d.delta_gib, reverse=True)
    return contributors[:limit]


def detect_growth_anomalies(
    nw: NetWorkerAdapter,
    store: StateStore,
    live_savesets: list[SavesetRecord],
    cfg: GrowthConfig,
    apply: bool,
) -> list[GrowthAnomaly]:
    """Analyze full backups against steady/linear baselines and drill down on anomalies."""
    full_live = [s for s in live_savesets if s.level in ("full", "synth_full")]
    had_db_history = store.has_any_saveset_history()

    # Merge DB history + live savesets per object_key (without mutating DB during dry-run)
    grouped: dict[str, dict[str, SavesetRecord]] = {}
    for ss in full_live:
        bucket = grouped.setdefault(ss.object_key, {})
        for hist in store.get_full_history(ss.object_key, limit=cfg.lookback_fulls + 2):
            bucket[hist.ssid] = hist
        bucket[ss.ssid] = ss

    if apply and full_live:
        store.upsert_savesets(full_live)

    anomalies: list[GrowthAnomaly] = []

    for object_key, ssid_map in sorted(grouped.items()):
        series = sorted(ssid_map.values(), key=lambda s: s.completed_at)
        if not series:
            continue
        latest = series[-1]
        prior = series[:-1][-cfg.lookback_fulls :]

        # Case 1: Brand-new object (only flag if DB already had established history)
        if len(prior) == 0:
            if had_db_history and latest.logical_gib >= cfg.jump_abs_gib_threshold:
                anomalies.append(
                    GrowthAnomaly(
                        object_key=object_key,
                        client=latest.client,
                        saveset_name=latest.saveset_name,
                        saveset_type=latest.saveset_type,
                        workflow_name=latest.workflow_name,
                        target_dd=latest.target_dd,
                        anomaly_type="NEW_OBJECT",
                        latest_ssid=latest.ssid,
                        previous_ssid=None,
                        actual_gib=latest.logical_gib,
                        expected_gib=0.0,
                        median_gib=0.0,
                        linear_slope_gib_per_day=0.0,
                        delta_gib=latest.logical_gib,
                        delta_pct=100.0,
                        history_count=0,
                        reason=(
                            f"New {latest.saveset_type} full saveset detected ({latest.logical_gib:.1f} GiB) "
                            "with no prior baseline."
                        ),
                    )
                )
            continue

        if len(prior) < cfg.min_history_points:
            continue

        t0 = prior[0].completed_at
        points = [
            ((p.completed_at - t0).total_seconds() / 86400.0, p.logical_gib)
            for p in prior
        ]
        latest_day = (latest.completed_at - t0).total_seconds() / 86400.0
        slope, intercept = fit_linear_baseline(points)
        median_gib = statistics.median(p.logical_gib for p in prior)

        # If stable or shrinking, anchor at median; if linearly growing, project trend line.
        if slope > 0.0:
            expected_gib = max(median_gib, slope * latest_day + intercept)
        else:
            expected_gib = median_gib

        delta_gib = latest.logical_gib - expected_gib
        delta_pct = (delta_gib / expected_gib * 100.0) if expected_gib > 0 else 100.0
        previous = prior[-1]

        anomaly_type: str | None = None
        reason = ""

        if delta_pct >= cfg.jump_pct_threshold and delta_gib >= cfg.jump_abs_gib_threshold:
            anomaly_type = "SIZE_JUMP"
            reason = (
                f"Full backup jumped to {latest.logical_gib:.1f} GiB vs expected {expected_gib:.1f} GiB "
                f"(+{delta_gib:.1f} GiB / +{delta_pct:.1f}%, baseline median={median_gib:.1f} GiB, "
                f"slope={slope:+.2f} GiB/day over {len(prior)} fulls)."
            )
        else:
            # Check for sudden post-comp / dedup ratio collapse (e.g., encrypted/compressed files)
            prior_ratios = [p.dedup_ratio for p in prior if p.dedup_ratio is not None]
            if prior_ratios and latest.dedup_ratio is not None:
                baseline_ratio = statistics.median(prior_ratios)
                drop_pct = ((baseline_ratio - latest.dedup_ratio) / baseline_ratio) * 100.0
                if drop_pct >= cfg.dedup_drop_pct_threshold:
                    anomaly_type = "DEDUP_DROP"
                    reason = (
                        f"Logical size steady ({latest.logical_gib:.1f} GiB), but dedup ratio dropped "
                        f"from {baseline_ratio:.2f}x to {latest.dedup_ratio:.2f}x (-{drop_pct:.1f}%) — "
                        "investigate newly compressed archives or potential encryption/ransomware."
                    )

        if anomaly_type is None:
            continue

        # Targeted Drill-Down ONLY for flagged anomalous savesets
        contributors: list[FileDelta] = []
        if latest.saveset_type == "vmware":
            contributors = diff_vm_savesets(previous, latest, limit=cfg.top_contributors_limit)
        elif latest.saveset_type == "filesystem" and cfg.enable_cfi_drilldown:
            try:
                prev_files = nw.get_file_index_entries(
                    previous.client, previous.saveset_name, previous.ssid
                )
                curr_files = nw.get_file_index_entries(
                    latest.client, latest.saveset_name, latest.ssid
                )
                contributors = diff_file_indexes(
                    prev_files, curr_files, limit=cfg.top_contributors_limit
                )
            except AdapterError:
                contributors = []

        anomalies.append(
            GrowthAnomaly(
                object_key=object_key,
                client=latest.client,
                saveset_name=latest.saveset_name,
                saveset_type=latest.saveset_type,
                workflow_name=latest.workflow_name,
                target_dd=latest.target_dd,
                anomaly_type=anomaly_type,
                latest_ssid=latest.ssid,
                previous_ssid=previous.ssid,
                actual_gib=latest.logical_gib,
                expected_gib=expected_gib,
                median_gib=median_gib,
                linear_slope_gib_per_day=slope,
                delta_gib=delta_gib,
                delta_pct=delta_pct,
                history_count=len(prior),
                reason=reason,
                top_contributors=contributors,
            )
        )

    return anomalies
