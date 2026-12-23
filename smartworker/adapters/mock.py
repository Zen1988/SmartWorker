"""Deterministic realistic simulator for NetWorker + Data Domain.

Allows running `smartworker run --mock --dry-run` (and `--apply`) to inspect every
calculation, rule decision, growth anomaly, file drill-down, and steering outcome
without requiring live enterprise servers.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from smartworker.adapters.base import DataDomainAdapter, NetWorkerAdapter
from smartworker.models import (
    ActiveJob,
    BackupJobOutcome,
    CloudTierCandidate,
    DataDomainStatus,
    FailedJob,
    FileIndexEntry,
    MTreeTelemetry,
    NetWorkerDevice,
    SavesetRecord,
    StaleSaveset,
    WorkflowSchedule,
    WorkflowTree,
)

GIB = 1024 ** 3


class MockEnvironment:
    """Shared mutable simulated NetWorker + 2x Data Domain world.

    Supported scenarios:
      - 'default': 3-tier capacity pressure (DD01 88.5%, DD02 68.0%), growth spikes, transient + cred failures.
      - 'readonly_storm': Storage full (DD01 98.2% read-only) -> stuck/zombie NetWorker jobs ->
                          DD Boost devices marked read-only -> cascading backup failures ->
                          triggers SUGGEST_RESTART_NETWORKER_SERVICE advisory.
    """

    def __init__(self, now: datetime | None = None, scenario: str = "default") -> None:
        self.now = now or datetime.now(timezone.utc)
        self.scenario = scenario
        self.active_jobs = 0
        self.active_job_records: list[ActiveJob] = []
        self.devices: list[NetWorkerDevice] = [
            NetWorkerDevice(
                name="dd01_dev1",
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                access_info="dd01.corp.local:/nw/dd01_pool",
                enabled=True,
                read_only=False,
                volume_name="DD01_Backup_Pool.001",
            ),
            NetWorkerDevice(
                name="dd01_dev2",
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                access_info="dd01.corp.local:/nw/dd01_pool2",
                enabled=True,
                read_only=False,
                volume_name="DD01_Backup_Pool.002",
            ),
            NetWorkerDevice(
                name="dd02_dev1",
                pool_name="DD02_Backup_Pool",
                target_dd="dd02",
                access_info="dd02.corp.local:/nw/dd02_pool",
                enabled=True,
                read_only=False,
                volume_name="DD02_Backup_Pool.001",
            ),
        ]

        # DD01 is at 88.5% (1,500 GiB cleanable -> 87.0% effective) with Cloud Tier attached
        # DD02 is at 68.0% (<= 70% eligible target, ceiling 80%!)
        self.data_domains: dict[str, DataDomainStatus] = {
            "dd01": DataDomainStatus(
                name="dd01",
                total_gib=100_000.0,
                used_gib=88_500.0,
                cleanable_gib=1_500.0,
                status="healthy",
                last_clean_at=self.now - timedelta(days=4),
                clean_running=False,
                mtree_usage_gib={
                    "/data/col1/nw_dd01_erp": 26_000.0,
                    "/data/col1/nw_dd01_web": 9_000.0,
                    "/data/col1/nw_dd01_vm": 14_000.0,
                },
                mtrees=[
                    MTreeTelemetry(
                        dd_name="dd01",
                        mtree_path="/data/col1/nw_dd01_erp",
                        pre_comp_gib=26_000.0,
                        post_comp_gib=896.5,
                        global_comp_factor=14.5,
                        local_comp_factor=2.0,
                        total_comp_ratio=29.0,
                        compression_enabled=True,
                        retention_lock_enabled=True,
                        retention_lock_mode="governance",
                        min_retention_days=7.0,
                        max_retention_days=90.0,
                        dd_default_retention_days=14.0,
                        automatic_retention_lock=False,
                        locked_files_count=180,
                        locked_gib=896.5,
                        expired_locked_files_count=0,
                        expired_unreclaimed_gib=0.0,
                        dd_clean_enabled=True,
                        dd_last_clean_at=self.now - timedelta(days=4),
                    ),
                    MTreeTelemetry(
                        dd_name="dd01",
                        mtree_path="/data/col1/nw_dd01_web",
                        pre_comp_gib=9_000.0,
                        post_comp_gib=290.3,
                        global_comp_factor=15.5,
                        local_comp_factor=2.0,
                        total_comp_ratio=31.0,
                        compression_enabled=True,
                        retention_lock_enabled=True,
                        retention_lock_mode="governance",
                        min_retention_days=30.0,  # MISMATCH: NW policy is 14d, but DD MTree min is 30d!
                        max_retention_days=90.0,
                        dd_default_retention_days=30.0,
                        automatic_retention_lock=True,
                        locked_files_count=94,
                        locked_gib=290.3,
                        expired_locked_files_count=18,
                        expired_unreclaimed_gib=420.0,
                        earliest_unlock_at=self.now + timedelta(days=16),
                        dd_clean_enabled=True,
                        dd_last_clean_at=self.now - timedelta(days=4),
                    ),
                    MTreeTelemetry(
                        dd_name="dd01",
                        mtree_path="/data/col1/nw_dd01_vm",
                        pre_comp_gib=14_000.0,
                        post_comp_gib=13_333.3,  # 1.05x compression vs ~30x peers!
                        global_comp_factor=1.02,
                        local_comp_factor=1.03,
                        total_comp_ratio=1.05,
                        compression_enabled=True,
                        retention_lock_enabled=True,
                        retention_lock_mode="governance",
                        min_retention_days=14.0,  # MATCHES NW policy (21d within 14d..90d) — yet cleanup stalled!
                        max_retention_days=90.0,
                        dd_default_retention_days=21.0,
                        automatic_retention_lock=False,
                        locked_files_count=142,
                        locked_gib=13_333.3,
                        expired_locked_files_count=24,
                        expired_unreclaimed_gib=1_850.0,
                        earliest_unlock_at=self.now + timedelta(days=3),
                        stale_snapshots=["snap-nw-vm-expired-20261115", "snap-nw-vm-expired-20261122"],
                        orphaned_files_count=11,
                        orphaned_gib=640.0,
                        dd_clean_enabled=True,
                        dd_last_clean_at=self.now - timedelta(days=9),
                    ),
                ],
                source_backend="mock",
                cloud_tier_enabled=True,
                cloud_total_gib=200_000.0,
                cloud_used_gib=80_000.0,
                cloud_unit_name="dd01-cloud-s3",
                data_movement_running=False,
            ),
            "dd02": DataDomainStatus(
                name="dd02",
                total_gib=100_000.0,
                used_gib=68_000.0,
                cleanable_gib=500.0,
                status="healthy",
                last_clean_at=self.now - timedelta(days=2),
                clean_running=False,
                mtree_usage_gib={"/data/col1/nw_dd02_archive": 68_000.0},
                mtrees=[
                    MTreeTelemetry(
                        dd_name="dd02",
                        mtree_path="/data/col1/nw_dd02_archive",
                        pre_comp_gib=68_000.0,
                        post_comp_gib=2_312.9,
                        global_comp_factor=14.7,
                        local_comp_factor=2.0,
                        total_comp_ratio=29.4,
                        compression_enabled=True,
                        retention_lock_enabled=True,
                        retention_lock_mode="compliance",
                        min_retention_days=14.0,
                        max_retention_days=30.0,  # MISMATCH: NW policy is 60d > DD MTree max 30d!
                        dd_default_retention_days=30.0,
                        automatic_retention_lock=False,
                        locked_files_count=410,
                        locked_gib=2_312.9,
                        expired_locked_files_count=0,
                        expired_unreclaimed_gib=0.0,
                        dd_clean_enabled=True,
                        dd_last_clean_at=self.now - timedelta(days=2),
                    ),
                ],
                source_backend="mock",
                cloud_tier_enabled=True,
                cloud_total_gib=200_000.0,
                cloud_used_gib=50_000.0,
                cloud_unit_name="dd02-cloud-s3",
                data_movement_running=False,
            ),
        }

        # Five workflow trees on DD01 demonstrating every steering edge case:
        # 1) wf_erp_oracle: ELEPHANT job -> moving to DD02 would push DD02 > 80% -> SKIP_TARGET_CEILING!
        # 2) wf_app_files:  Had abnormal +260 GiB dump spike -> SKIP_ANOMALY_BLOAT!
        # 3) wf_core_ccr:   Already clones to dd02 -> SKIP_CLONE_CONFLICT!
        # 4) wf_web_tier:   Short retention (14d), clean, fits comfortably on dd02 -> SELECTED!
        # 5) wf_vm_branch:  Medium retention (21d), clean, finishes bringing dd01 below 78% -> SELECTED!
        self.workflows: list[WorkflowTree] = [
            WorkflowTree(
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle",
                action_name="backup",
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                clients=["erp-db-01.corp.local"],
                retention_days=14,
                latest_full_logical_gib=24_000.0,
                daily_incr_logical_gib=600.0,
                current_post_comp_gib=12_500.0,
                mtree_name="/data/col1/nw_dd01_erp",
                immutability_enabled=True,
            ),
            WorkflowTree(
                policy_name="Prod_FS",
                workflow_name="wf_app_files",
                action_name="backup",
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                clients=["app01.corp.local"],
                retention_days=14,
                latest_full_logical_gib=680.0,
                daily_incr_logical_gib=25.0,
                current_post_comp_gib=2_200.0,
            ),
            WorkflowTree(
                policy_name="Prod_CCR",
                workflow_name="wf_core_ccr",
                action_name="backup",
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                clients=["core-pay-01.corp.local"],
                retention_days=14,
                latest_full_logical_gib=4_000.0,
                daily_incr_logical_gib=150.0,
                current_post_comp_gib=3_500.0,
                clone_dd="dd02",
            ),
            WorkflowTree(
                policy_name="Prod_Web",
                workflow_name="wf_web_tier",
                action_name="backup",
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                clients=["web-01.corp.local", "web-02.corp.local"],
                retention_days=14,
                latest_full_logical_gib=6_500.0,
                daily_incr_logical_gib=120.0,
                current_post_comp_gib=5_200.0,
                mtree_name="/data/col1/nw_dd01_web",
                immutability_enabled=True,
            ),
            WorkflowTree(
                policy_name="Prod_VM",
                workflow_name="wf_vm_branch",
                action_name="backup",
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                clients=["vcenter01.corp.local"],
                retention_days=21,
                latest_full_logical_gib=5_500.0,
                daily_incr_logical_gib=100.0,
                current_post_comp_gib=4_500.0,
                mtree_name="/data/col1/nw_dd01_vm",
                immutability_enabled=True,
            ),
            WorkflowTree(
                policy_name="Prod_Archive",
                workflow_name="wf_dd02_steady",
                action_name="backup",
                pool_name="DD02_Backup_Pool",
                target_dd="dd02",
                clients=["arch-01.corp.local"],
                retention_days=60,
                latest_full_logical_gib=9_000.0,
                daily_incr_logical_gib=80.0,
                current_post_comp_gib=11_000.0,
                mtree_name="/data/col1/nw_dd02_archive",
                immutability_enabled=True,
            ),
        ]

        # Failed jobs demonstrating transient retry vs. credential block vs. capacity block
        self.failed_jobs: list[FailedJob] = [
            FailedJob(
                job_id="job-9001",
                policy_name="Prod_Web",
                workflow_name="wf_web_tier",
                action_name="backup",
                client="web-02.corp.local",
                failed_at=self.now - timedelta(hours=3),
                exit_code=1,
                error_message="RPC error: Unable to contact nsrexecd on web-02.corp.local (timed out)",
                log_excerpt="save: RPC error: connection reset by peer after 300s timeout",
                target_dd="dd01",
            ),
            FailedJob(
                job_id="job-9002",
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle",
                action_name="backup",
                client="erp-db-01.corp.local",
                failed_at=self.now - timedelta(hours=4),
                exit_code=1,
                error_message="ORA-01017: invalid username/password; logon denied",
                log_excerpt="RMAN-00554: initialization of internal recovery manager package failed\nORA-01017: invalid username/password",
                target_dd="dd01",
            ),
            FailedJob(
                job_id="job-9003",
                policy_name="Prod_VM",
                workflow_name="wf_vm_branch",
                action_name="backup",
                client="vm-win-app09",
                failed_at=self.now - timedelta(hours=2),
                exit_code=1,
                error_message="vProxy error: Cannot create snapshot - VSS writer busy, retry later",
                log_excerpt="VDDK snapshot quiesce timeout on vm-win-app09",
                target_dd="dd01",
            ),
            FailedJob(
                job_id="job-9004",
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle_hourly_logs",
                action_name="backup",
                client="erp-db-01.corp.local",
                failed_at=self.now - timedelta(hours=1),
                exit_code=1,
                error_message="Cannot start backup: workflow 'wf_erp_oracle' is already running for client erp-db-01.corp.local",
                log_excerpt="savegrp: exclusive backup lock held by overlapping weekly full workflow wf_erp_oracle",
                target_dd="dd01",
            ),
        ]

        # Full backup history (last 5 weekly fulls) + latest full showing:
        # - app01:/data steady ~400 GiB -> jumped to 680 GiB (+280 GiB, +70%) with CFI dump files!
        # - vm:prod-analytics-02 steady linear growth ~500->530 -> jumped to 780 GiB (+240 GiB) on Hard Disk 2!
        # - web-01:/var/www steady linear growth (normal, NOT flagged)
        self.savesets: list[SavesetRecord] = []
        base_days = [28, 21, 14, 7, 0]

        app01_sizes = [400.0, 405.0, 402.0, 408.0, 680.0]
        for idx, (d, sz) in enumerate(zip(base_days, app01_sizes)):
            self.savesets.append(
                SavesetRecord(
                    ssid=f"ss-app01-{idx}",
                    client="app01.corp.local",
                    saveset_name="/data",
                    level="full",
                    completed_at=self.now - timedelta(days=d),
                    logical_gib=sz,
                    post_comp_gib=sz / 4.0 if idx < 4 else sz / 2.4,
                    policy_name="Prod_FS",
                    workflow_name="wf_app_files",
                    target_dd="dd01",
                    saveset_type="filesystem",
                )
            )

        vm_sizes = [500.0, 510.0, 520.0, 530.0, 780.0]
        for idx, (d, sz) in enumerate(zip(base_days, vm_sizes)):
            hd2 = 300.0 + idx * 10.0 if idx < 4 else 570.0
            self.savesets.append(
                SavesetRecord(
                    ssid=f"ss-vm02-{idx}",
                    client="vcenter01.corp.local",
                    saveset_name="vm:502a-prod-analytics-02:vcenter01.corp.local",
                    level="full",
                    completed_at=self.now - timedelta(days=d),
                    logical_gib=sz,
                    post_comp_gib=sz / 5.0,
                    policy_name="Prod_VM",
                    workflow_name="wf_vm_analytics",
                    target_dd="dd02",
                    saveset_type="vmware",
                    vm_name="prod-analytics-02",
                    vcenter="vcenter01.corp.local",
                    cbt_enabled=True if idx < 4 else False,
                    vmdk_sizes_gib={"Hard disk 1 (OS)": 200.0, "Hard disk 2 (Data)": hd2},
                )
            )

        web_sizes = [300.0, 305.0, 310.0, 315.0, 320.0]
        for idx, (d, sz) in enumerate(zip(base_days, web_sizes)):
            self.savesets.append(
                SavesetRecord(
                    ssid=f"ss-web01-{idx}",
                    client="web-01.corp.local",
                    saveset_name="/var/www",
                    level="full",
                    completed_at=self.now - timedelta(days=d),
                    logical_gib=sz,
                    post_comp_gib=sz / 5.0,
                    policy_name="Prod_Web",
                    workflow_name="wf_web_tier",
                    target_dd="dd01",
                    saveset_type="filesystem",
                )
            )

        # File index entries with timestamps (for growth drill-down AND 4-quadrant backup file verification!)
        self.file_indexes: dict[str, list[FileIndexEntry]] = {
            "ss-app01-3": [
                FileIndexEntry("/data/app/bin/server", int(12 * GIB), mtime=self.now - timedelta(days=7)),
                FileIndexEntry("/data/db/ledger.dat", int(350 * GIB), mtime=self.now - timedelta(days=7)),
                FileIndexEntry("/data/logs/app.log", int(46 * GIB), mtime=self.now - timedelta(days=7)),
            ],
            "ss-app01-4": [
                FileIndexEntry("/data/app/bin/server", int(12 * GIB), mtime=self.now - timedelta(hours=3)),
                FileIndexEntry("/data/db/ledger.dat", int(352 * GIB), mtime=self.now - timedelta(hours=3)),
                FileIndexEntry("/data/logs/app.log", int(88 * GIB), mtime=self.now - timedelta(hours=3)),
                FileIndexEntry("/data/dumps/prod_debug_20261212.tar", int(228 * GIB), mtime=self.now - timedelta(hours=3)),
            ],
            "ss-ver-ok-web": [
                FileIndexEntry("/var/www/html/app.bundle.js", int(18 * GIB), mtime=self.now - timedelta(hours=4)),
                FileIndexEntry("/var/www/uploads/assets.tar", int(292 * GIB), mtime=self.now - timedelta(hours=4)),
            ],
            # NW reported SUCCESS, yet 0 bytes / empty file -> WARN_SUCCESS_NO_FILE!
            "ss-ver-empty-ok": [
                FileIndexEntry("/exports/staging/.keep", 0, mtime=self.now - timedelta(hours=5)),
            ],
            # NW reported FAILED (post-script/lock), yet 42.5 GiB valid RMAN piece exists -> WARN_FAIL_BUT_FILE_EXISTS!
            "ss-ver-fail-hasfile": [
                FileIndexEntry("RMAN:/oradata/arch_20261216_01.bkp", int(42.5 * GIB), mtime=self.now - timedelta(hours=2)),
            ],
            # NW reported FAILED and NO files exist -> CONFIRMED_ISSUE!
            "ss-ver-fail-nofile": [],
        }

        # Recent backup job outcomes demonstrating all 4 verification quadrants:
        self.backup_outcomes: list[BackupJobOutcome] = [
            BackupJobOutcome(
                job_id="bk-ver-ok-1",
                policy_name="Prod_Web",
                workflow_name="wf_web_tier",
                action_name="backup",
                client="web-01.corp.local",
                saveset_name="/var/www",
                nw_status="success",
                completed_at=self.now - timedelta(hours=4),
                ssid="ss-ver-ok-web",
                level="incr",
                reported_size_gib=310.0,
            ),
            BackupJobOutcome(
                job_id="bk-ver-warn-nofiles",
                policy_name="Prod_FS",
                workflow_name="wf_app_files",
                action_name="backup",
                client="app-empty-01.corp.local",
                saveset_name="/exports/staging",
                nw_status="success",
                completed_at=self.now - timedelta(hours=5),
                ssid="ss-ver-empty-ok",
                level="incr",
                reported_size_gib=0.0,
            ),
            BackupJobOutcome(
                job_id="bk-ver-warn-fail-hasfile",
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle",
                action_name="backup",
                client="erp-db-01.corp.local",
                saveset_name="RMAN:/oradata",
                nw_status="failed",
                completed_at=self.now - timedelta(hours=2),
                ssid="ss-ver-fail-hasfile",
                level="incr",
                reported_size_gib=42.5,
                error_message="Post-backup notification hook exited 1 (data stream completed)",
            ),
            BackupJobOutcome(
                job_id="job-9002",
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle",
                action_name="backup",
                client="fin-db-02.corp.local",
                saveset_name="RMAN:/oradata",
                nw_status="failed",
                completed_at=self.now - timedelta(hours=3),
                ssid="ss-ver-fail-nofile",
                level="full",
                reported_size_gib=0.0,
                error_message="ORA-01017: invalid username/password; logon denied (zero data written)",
            ),
        ]

        # 14-day (2-week) daily backup volume history across Protection Policies for Policy Trending Dashboard
        self.trend_savesets: list[SavesetRecord] = []
        policy_profiles = [
            ("Prod_DB", "wf_erp_oracle", "erp-db-01.corp.local", "RMAN:/oradata", 2400.0, 580.0, 4.2),
            ("Prod_VM", "wf_vm_branch", "vcenter01.corp.local", "vm:branch", 1800.0, 220.0, 5.0),
            ("Prod_Web", "wf_web_tier", "web-01.corp.local", "/var/www", 650.0, 115.0, 4.8),
            ("Prod_FS", "wf_app_files", "app01.corp.local", "/data", 420.0, 55.0, 3.6),
            ("Prod_Archive", "wf_dd02_steady", "arch-01.corp.local", "/archive", 900.0, 75.0, 5.5),
        ]
        for day_offset in range(13, -1, -1):
            ts = self.now - timedelta(days=day_offset)
            is_sunday = ts.weekday() == 6
            growth_factor = 1.0 + (13 - day_offset) * 0.012  # slight realistic upward trend
            for pol, wf, cli, ss_name, full_g, incr_g, comp in policy_profiles:
                sz = (full_g if is_sunday else incr_g) * growth_factor
                # Reflect app01 dump spike on most recent day
                if pol == "Prod_FS" and day_offset == 0:
                    sz += 260.0
                self.trend_savesets.append(
                    SavesetRecord(
                        ssid=f"tr-{pol.lower()}-d{day_offset}",
                        client=cli,
                        saveset_name=ss_name,
                        level="full" if is_sunday else "incr",
                        completed_at=ts,
                        logical_gib=round(sz, 1),
                        post_comp_gib=round(sz / comp, 1),
                        policy_name=pol,
                        workflow_name=wf,
                    )
                )

        # Tier 1 Cleanup candidates: expired, old aborted (>48h), and recent aborted (<48h grace period)
        self.stale_savesets: list[StaleSaveset] = [
            StaleSaveset(
                ssid="ss-stale-exp-1",
                cloneid="1001",
                client="legacy-app.corp.local",
                saveset_name="/opt/archive",
                target_dd="dd01",
                volume="DD01_Backup_Pool.001",
                pool_name="DD01_Backup_Pool",
                created_at=self.now - timedelta(days=45),
                retention_expires_at=self.now - timedelta(days=5),
                state="expired",
                logical_gib=1_350.0,
                estimated_post_comp_gib=450.0,
            ),
            StaleSaveset(
                ssid="ss-stale-abt-old",
                cloneid="1002",
                client="erp-db-01.corp.local",
                saveset_name="RMAN:/oradata",
                target_dd="dd01",
                volume="DD01_Backup_Pool.001",
                pool_name="DD01_Backup_Pool",
                created_at=self.now - timedelta(hours=72),
                retention_expires_at=None,
                state="aborted",
                logical_gib=900.0,
                estimated_post_comp_gib=300.0,
            ),
            StaleSaveset(
                ssid="ss-stale-abt-recent",
                cloneid="1003",
                client="web-02.corp.local",
                saveset_name="/var/www",
                target_dd="dd01",
                volume="DD01_Backup_Pool.001",
                pool_name="DD01_Backup_Pool",
                created_at=self.now - timedelta(hours=6),
                retention_expires_at=None,
                state="incomplete",
                logical_gib=600.0,
                estimated_post_comp_gib=200.0,
            ),
        ]

        # Tier 2 Cloud Tier offload candidates (oldest first; recent <14d must be skipped!)
        self.cloud_candidates: list[CloudTierCandidate] = [
            CloudTierCandidate(
                ssid="ss-ct-old-45d",
                cloneid="2001",
                client="fin-ledger.corp.local",
                saveset_name="/ledger/monthly",
                target_dd="dd01",
                pool_name="DD01_Backup_Pool",
                mtree_name="/data/col1/nw_dd01_erp",
                created_at=self.now - timedelta(days=45),
                retention_expires_at=self.now + timedelta(days=320),
                logical_gib=2_400.0,
                estimated_post_comp_gib=800.0,
            ),
            CloudTierCandidate(
                ssid="ss-ct-old-22d",
                cloneid="2002",
                client="vm-archive-01",
                saveset_name="vm:archive-01:vcenter01",
                target_dd="dd01",
                pool_name="DD01_Backup_Pool",
                mtree_name="/data/col1/nw_dd01_vm",
                created_at=self.now - timedelta(days=22),
                retention_expires_at=self.now + timedelta(days=150),
                logical_gib=1_350.0,
                estimated_post_comp_gib=450.0,
            ),
            CloudTierCandidate(
                ssid="ss-ct-recent-5d",
                cloneid="2003",
                client="web-01.corp.local",
                saveset_name="/var/www",
                target_dd="dd01",
                pool_name="DD01_Backup_Pool",
                mtree_name="/data/col1/nw_dd01_web",
                created_at=self.now - timedelta(days=5),
                retention_expires_at=self.now + timedelta(days=25),
                logical_gib=1_800.0,
                estimated_post_comp_gib=600.0,
            ),
        ]

        # Workflow Schedules demonstrating every schedule conflict, merge pattern & retention/coverage gap:
        # 1) erp-db-01: Hourly logs (every 1h, no blackout) + Daily Incr (22:00) + Weekly Full (Sun 22:00)
        #    -> Collides every night & Sunday, triggering false-positive job-9004!
        # 2) web-01 / web-02: Separate Daily (Mon-Sun 22:00) + Weekly Full (Sun 22:30)
        #    -> Sunday collision! Suggests merging into single unified Daily+Weekly workflow.
        # 3) app01: Weekly Full (Sun) + Mon-Fri Incr, Sat SKIP, ONLY 7-DAY RETENTION!
        #    -> CRITICAL gap: 7d retention cannot hold >= 2 Full backups (breaks jumping back to previous week) + Sat uncovered!
        # 4) fin-report-01: Incremental-only schedule with ZERO Full backups scheduled -> CRITICAL gap!
        # 5) arch-01: Compliant unified schedule (Sun Full + Mon-Sat Incr, 60d retention) -> zero issues!
        self.schedules: list[WorkflowSchedule] = [
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle",
                action_name="backup",
                clients=["erp-db-01.corp.local"],
                saveset_scope="RMAN:/oradata",
                workload_type="database",
                cadence="weekly",
                start_time="22:00",
                estimated_duration_min=180,
                day_levels={"sun": "full", "mon": "skip", "tue": "skip", "wed": "skip", "thu": "skip", "fri": "skip", "sat": "skip"},
                retention_days=14,
                browse_days=14,
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                schedule_name="Weekly_Sun_Full",
            ),
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle_daily",
                action_name="backup",
                clients=["erp-db-01.corp.local"],
                saveset_scope="RMAN:/oradata",
                workload_type="database",
                cadence="daily",
                start_time="22:00",
                estimated_duration_min=60,
                day_levels={"sun": "incr", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "incr"},
                retention_days=14,
                browse_days=14,
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                schedule_name="Daily_All_Incr",
            ),
            WorkflowSchedule(
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle_hourly_logs",
                action_name="backup",
                clients=["erp-db-01.corp.local"],
                saveset_scope="RMAN:ARCHIVELOG",
                workload_type="db_logs",
                cadence="hourly",
                start_time="00:00",
                interval_hours=1.0,
                estimated_duration_min=15,
                day_levels={"sun": "logs", "mon": "logs", "tue": "logs", "wed": "logs", "thu": "logs", "fri": "logs", "sat": "logs"},
                blackout_windows=[],
                retention_days=14,
                browse_days=14,
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                schedule_name="Hourly_ArchiveLogs",
            ),
            WorkflowSchedule(
                policy_name="Prod_Web",
                workflow_name="wf_web_tier",
                action_name="backup",
                clients=["web-01.corp.local", "web-02.corp.local"],
                saveset_scope="/var/www",
                workload_type="filesystem",
                cadence="daily",
                start_time="22:00",
                estimated_duration_min=45,
                day_levels={"sun": "incr", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "incr"},
                retention_days=15,
                browse_days=15,
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                schedule_name="Daily_Web_Incr",
            ),
            WorkflowSchedule(
                policy_name="Prod_Web",
                workflow_name="wf_web_weekly_full",
                action_name="backup",
                clients=["web-01.corp.local", "web-02.corp.local"],
                saveset_scope="/var/www",
                workload_type="filesystem",
                cadence="weekly",
                start_time="22:30",
                estimated_duration_min=120,
                day_levels={"sun": "full", "mon": "skip", "tue": "skip", "wed": "skip", "thu": "skip", "fri": "skip", "sat": "skip"},
                retention_days=15,
                browse_days=15,
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                schedule_name="Weekly_Web_Sun_Full",
            ),
            WorkflowSchedule(
                policy_name="Prod_FS",
                workflow_name="wf_app_files",
                action_name="backup",
                clients=["app01.corp.local"],
                saveset_scope="/data",
                workload_type="filesystem",
                cadence="daily",
                start_time="23:00",
                estimated_duration_min=90,
                day_levels={"sun": "full", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "skip"},
                retention_days=7,
                browse_days=7,
                pool_name="DD01_Backup_Pool",
                target_dd="dd01",
                schedule_name="WeeklyFull_7DayRetention",
            ),
            WorkflowSchedule(
                policy_name="Prod_Fin",
                workflow_name="wf_fin_incr_only",
                action_name="backup",
                clients=["fin-report-01.corp.local"],
                saveset_scope="/fin/reports",
                workload_type="filesystem",
                cadence="daily",
                start_time="03:00",
                estimated_duration_min=30,
                day_levels={"sun": "incr", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "incr"},
                retention_days=14,
                browse_days=14,
                pool_name="DD02_Backup_Pool",
                target_dd="dd02",
                schedule_name="Daily_Incr_Only_Broken",
            ),
            WorkflowSchedule(
                policy_name="Prod_Archive",
                workflow_name="wf_dd02_steady",
                action_name="backup",
                clients=["arch-01.corp.local"],
                saveset_scope="/archive",
                workload_type="filesystem",
                cadence="daily",
                start_time="01:00",
                estimated_duration_min=90,
                day_levels={"sun": "full", "mon": "incr", "tue": "incr", "wed": "incr", "thu": "incr", "fri": "incr", "sat": "incr"},
                retention_days=60,
                browse_days=60,
                pool_name="DD02_Backup_Pool",
                target_dd="dd02",
                schedule_name="Unified_Compliant_60d",
            ),
        ]

        if scenario == "readonly_storm":
            self._apply_readonly_storm_scenario()

    def _apply_readonly_storm_scenario(self) -> None:
        """Simulate: DD01 hits 98.2% -> zombie jobs stuck -> DD/devices marked read-only -> failure storm."""
        self.data_domains["dd01"].used_gib = 98_200.0
        self.data_domains["dd01"].cleanable_gib = 3_200.0
        self.data_domains["dd01"].status = "read_only"

        for dev in self.devices:
            if dev.target_dd == "dd01":
                dev.read_only = True
                dev.active_sessions = 1

        self.active_job_records = [
            ActiveJob(
                job_id="job-zombie-701",
                policy_name="Prod_DB",
                workflow_name="wf_erp_oracle",
                action_name="backup",
                client="erp-db-01.corp.local",
                started_at=self.now - timedelta(hours=19),
                state="ZOMBIE",
                device_name="dd01_dev1",
                target_dd="dd01",
                pid=48219,
            ),
            ActiveJob(
                job_id="job-zombie-702",
                policy_name="Prod_VM",
                workflow_name="wf_vm_branch",
                action_name="backup",
                client="vcenter01.corp.local",
                started_at=self.now - timedelta(hours=16),
                state="ACTIVE",
                device_name="dd01_dev2",
                target_dd="dd01",
                pid=48304,
            ),
        ]
        self.active_jobs = len(self.active_job_records)

        # Cascade of backup failures caused by DD01 marked read-only / no writable volume
        self.failed_jobs.extend(
            [
                FailedJob(
                    job_id="job-ro-9101",
                    policy_name="Prod_Web",
                    workflow_name="wf_web_tier",
                    action_name="backup",
                    client="web-01.corp.local",
                    failed_at=self.now - timedelta(hours=5),
                    exit_code=1,
                    error_message="Cannot write to read-only device dd01_dev1 (volume DD01_Backup_Pool.001 marked read-only)",
                    target_dd="dd01",
                ),
                FailedJob(
                    job_id="job-ro-9102",
                    policy_name="Prod_FS",
                    workflow_name="wf_app_files",
                    action_name="backup",
                    client="app01.corp.local",
                    failed_at=self.now - timedelta(hours=4),
                    exit_code=1,
                    error_message="Waiting for 1 writable volume to backup pool 'DD01_Backup_Pool' (device is in read-only mode)",
                    target_dd="dd01",
                ),
                FailedJob(
                    job_id="job-ro-9103",
                    policy_name="Prod_CCR",
                    workflow_name="wf_core_ccr",
                    action_name="backup",
                    client="core-pay-01.corp.local",
                    failed_at=self.now - timedelta(hours=3),
                    exit_code=1,
                    error_message="No space left on device; DD filesystem is in read-only mode",
                    target_dd="dd01",
                ),
                FailedJob(
                    job_id="job-ro-9104",
                    policy_name="Prod_VM",
                    workflow_name="wf_vm_branch",
                    action_name="backup",
                    client="vm-fin-04",
                    failed_at=self.now - timedelta(hours=2),
                    exit_code=1,
                    error_message="No writable volume available on DD01_Backup_Pool; device dd01_dev2 marked read-only",
                    target_dd="dd01",
                ),
            ]
        )


class MockNetWorkerAdapter(NetWorkerAdapter):
    """NetWorker adapter backed by `MockEnvironment`."""

    backend_name = "mock"

    def __init__(self, env: MockEnvironment) -> None:
        self.env = env
        self.restarted_jobs: list[str] = []
        self.steered_actions: list[tuple[str, str, str]] = []
        self.purged_ssids: list[str] = []
        self.nsrim_runs: int = 0
        self.staged_to_cloud: list[tuple[str, str]] = []

    def count_active_jobs(self) -> int:
        if self.env.active_job_records:
            return len(self.env.active_job_records)
        return self.env.active_jobs

    def list_active_jobs(self) -> list[ActiveJob]:
        return list(self.env.active_job_records)

    def list_devices(self) -> list[NetWorkerDevice]:
        return list(self.env.devices)

    def list_failed_jobs(self, since: datetime) -> list[FailedJob]:
        return [j for j in self.env.failed_jobs if j.failed_at >= since]

    def list_workflow_trees(self) -> list[WorkflowTree]:
        return list(self.env.workflows)

    def list_recent_full_savesets(self, since: datetime) -> list[SavesetRecord]:
        return [s for s in self.env.savesets if s.completed_at >= since]

    def get_file_index_entries(
        self, client: str, saveset_name: str, ssid: str
    ) -> list[FileIndexEntry]:
        return list(self.env.file_indexes.get(ssid, []))

    def restart_failed_job(self, job: FailedJob) -> tuple[bool, str]:
        self.restarted_jobs.append(job.job_id)
        return True, f"[MOCK] Restarted failed action for {job.tree_id if hasattr(job, 'tree_id') else job.workflow_name} (client={job.client})"

    def steer_workflow(
        self, tree: WorkflowTree, target_pool: str, target_dd: str
    ) -> tuple[bool, str]:
        for wf in self.env.workflows:
            if wf.tree_id == tree.tree_id:
                wf.pool_name = target_pool
                wf.target_dd = target_dd
                self.steered_actions.append((tree.tree_id, target_pool, target_dd))
                return True, f"[MOCK] Steered {tree.tree_id} -> pool={target_pool}, dd={target_dd}"
        return False, f"[MOCK] Workflow {tree.tree_id} not found"

    def list_stale_savesets(self) -> list[StaleSaveset]:
        return list(self.env.stale_savesets)

    def purge_saveset(self, saveset: StaleSaveset) -> tuple[bool, str]:
        self.purged_ssids.append(saveset.ssid)
        self.env.stale_savesets = [s for s in self.env.stale_savesets if s.ssid != saveset.ssid]
        return True, f"[MOCK] Purged {saveset.ssid}/{saveset.cloneid} ({saveset.state})"

    def run_nsrim_expire(self) -> tuple[bool, str]:
        self.nsrim_runs += 1
        return True, "[MOCK] Ran nsrim -X"

    def list_cloud_tier_candidates(self) -> list[CloudTierCandidate]:
        return sorted(self.env.cloud_candidates, key=lambda c: c.created_at)

    def stage_saveset_to_cloud(
        self, candidate: CloudTierCandidate, target_cloud_pool: str
    ) -> tuple[bool, str]:
        self.staged_to_cloud.append((candidate.ssid, target_cloud_pool))
        candidate.already_on_cloud_tier = True
        return True, f"[MOCK] Staged {candidate.ssid} -> {target_cloud_pool}"

    def list_workflow_schedules(self) -> list[WorkflowSchedule]:
        return list(self.env.schedules)

    def apply_workflow_schedule(self, schedule: WorkflowSchedule) -> tuple[bool, str]:
        replaced = False
        for idx, existing in enumerate(self.env.schedules):
            if existing.tree_id == schedule.tree_id:
                self.env.schedules[idx] = schedule
                replaced = True
                break
        if not replaced:
            self.env.schedules.append(schedule)
            # Also register a corresponding WorkflowTree for newly onboarded non-hourly schedules
            if schedule.cadence != "hourly" and not any(w.tree_id == schedule.tree_id for w in self.env.workflows):
                self.env.workflows.append(
                    WorkflowTree(
                        policy_name=schedule.policy_name,
                        workflow_name=schedule.workflow_name,
                        action_name=schedule.action_name,
                        pool_name=schedule.pool_name,
                        target_dd=schedule.target_dd,
                        clients=list(schedule.clients),
                        retention_days=schedule.retention_days,
                        latest_full_logical_gib=500.0,
                        daily_incr_logical_gib=25.0,
                        current_post_comp_gib=250.0,
                    )
                )
        else:
            # Keep matching WorkflowTree retention in sync
            for wf in self.env.workflows:
                if wf.tree_id == schedule.tree_id:
                    wf.retention_days = schedule.retention_days
                    if schedule.pool_name:
                        wf.pool_name = schedule.pool_name
                    if schedule.target_dd:
                        wf.target_dd = schedule.target_dd
        verb = "Updated" if replaced else "Created"
        bo = f", blackout={schedule.blackout_windows}" if schedule.blackout_windows else ""
        return True, f"[MOCK] {verb} schedule '{schedule.tree_id}' (ret={schedule.retention_days}d, start={schedule.start_time}{bo})"

    def disable_workflow_schedule(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        target_id = f"{policy_name}/{workflow_name}/{action_name}"
        for sched in self.env.schedules:
            if sched.tree_id == target_id:
                sched.enabled = False
                return True, f"[MOCK] Disabled redundant workflow schedule '{target_id}'"
        return False, f"[MOCK] Schedule '{target_id}' not found"

    def trigger_full_backup(
        self, policy_name: str, workflow_name: str, action_name: str = "backup"
    ) -> tuple[bool, str]:
        target_id = f"{policy_name}/{workflow_name}/{action_name}"
        return True, f"[MOCK] Triggered immediate on-demand Full backup for '{target_id}'"

    def verify_login(self) -> tuple[bool, str]:
        return True, "[MOCK] Authenticated & verified NetWorker monitoring session"

    def list_recent_backup_outcomes(self, since: datetime) -> list[BackupJobOutcome]:
        return [o for o in self.env.backup_outcomes if o.completed_at >= since]

    def list_recent_savesets_all_levels(self, since: datetime) -> list[SavesetRecord]:
        return [s for s in self.env.trend_savesets if s.completed_at >= since]


class MockDataDomainAdapter(DataDomainAdapter):
    """Data Domain adapter backed by `MockEnvironment`."""

    backend_name = "mock"

    def __init__(self, env: MockEnvironment, name: str) -> None:
        self.env = env
        self.name = name
        self.clean_started: int = 0
        self.data_movement_started: int = 0

    def get_status(self) -> DataDomainStatus:
        return self.env.data_domains[self.name]

    def start_filesys_clean(self) -> tuple[bool, str]:
        self.clean_started += 1
        dd = self.env.data_domains[self.name]
        dd.clean_running = True
        dd.last_clean_at = self.env.now
        for mt in dd.mtrees:
            mt.dd_last_clean_at = self.env.now
            if not mt.stale_snapshots and mt.expired_locked_files_count == 0:
                mt.expired_unreclaimed_gib = 0.0
                mt.orphaned_files_count = 0
                mt.orphaned_gib = 0.0
        return True, f"[MOCK] Started filesys clean on {self.name}"

    def start_data_movement(self, mtrees: list[str] | None = None) -> tuple[bool, str]:
        self.data_movement_started += 1
        self.env.data_domains[self.name].data_movement_running = True
        return True, f"[MOCK] Started data-movement on {self.name} (mtrees={mtrees or 'all'})"

    def list_mtree_telemetry(self) -> list[MTreeTelemetry]:
        return list(self.env.data_domains[self.name].mtrees)

    def set_mtree_retention_lock_bounds(
        self,
        mtree_path: str,
        min_days: int | None = None,
        max_days: int | None = None,
    ) -> tuple[bool, str]:
        dd = self.env.data_domains[self.name]
        for mt in dd.mtrees:
            if mt.mtree_path == mtree_path:
                changes: list[str] = []
                if min_days is not None:
                    mt.min_retention_days = float(min_days)
                    if mt.dd_default_retention_days is not None and mt.dd_default_retention_days > float(min_days):
                        mt.dd_default_retention_days = float(min_days)
                    changes.append(f"min={min_days}d")
                if max_days is not None:
                    mt.max_retention_days = float(max_days)
                    changes.append(f"max={max_days}d")
                return True, f"[MOCK] Updated MTree retention-lock bounds on {self.name}:{mtree_path} ({', '.join(changes)})"
        return False, f"[MOCK] MTree {mtree_path} not found on {self.name}"

    def revert_governance_retention_lock(
        self,
        mtree_path: str,
        paths: list[str] | None = None,
    ) -> tuple[bool, str]:
        dd = self.env.data_domains[self.name]
        for mt in dd.mtrees:
            if mt.mtree_path == mtree_path:
                if mt.retention_lock_mode == "compliance":
                    return False, (
                        f"[MOCK] BLOCKED: Cannot revert retention lock on {self.name}:{mtree_path} — "
                        "Compliance mode is immutable by DDOS design."
                    )
                reverted = mt.expired_locked_files_count
                mt.expired_locked_files_count = 0
                mt.earliest_unlock_at = None
                return True, (
                    f"[MOCK] Reverted Governance retention-lock on {reverted} expired file(s) in "
                    f"{self.name}:{mtree_path}"
                )
        return False, f"[MOCK] MTree {mtree_path} not found on {self.name}"

    def expire_mtree_snapshots(
        self,
        mtree_path: str,
        snapshot_names: list[str],
    ) -> tuple[bool, str]:
        dd = self.env.data_domains[self.name]
        for mt in dd.mtrees:
            if mt.mtree_path == mtree_path:
                to_drop = set(snapshot_names)
                before = len(mt.stale_snapshots)
                mt.stale_snapshots = [s for s in mt.stale_snapshots if s not in to_drop]
                removed = before - len(mt.stale_snapshots)
                return True, f"[MOCK] Expired {removed} stale snapshot(s) on {self.name}:{mtree_path}"
        return False, f"[MOCK] MTree {mtree_path} not found on {self.name}"
