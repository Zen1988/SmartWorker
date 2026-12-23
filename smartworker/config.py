"""Configuration loader and typed dataclasses for SmartWorker."""

from __future__ import annotations

import json
import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass(slots=True)
class RetryRule:
    """A regex classification rule for NetWorker job failures."""

    rule_id: str
    category: str  # credential_auth | capacity_full | config_missing | transient
    pattern: str
    description: str = ""


DEFAULT_RETRY_RULES: list[RetryRule] = [
    # 1. Credential / Authentication / Permission -> NEVER RETRY (specific rules first)
    RetryRule(
        "CRED_ORACLE_AUTH",
        "credential_auth",
        r"(ORA-01017|ORA-28000|ORA-28001)",
        "Oracle invalid username/password, locked, or expired account",
    ),
    RetryRule(
        "CRED_NSRAUTH",
        "credential_auth",
        r"(nsrauth|gss\s+legato\s+authentication|certificate\s+verification\s+failed|peer\s+information\s+mismatch)",
        "NetWorker nsrauth/peer certificate mismatch",
    ),
    RetryRule(
        "CRED_AUTH_FAILED",
        "credential_auth",
        r"(authentication\s+failed|invalid\s+user(name)?(\s+or\s+password)?|bad\s+credentials)",
        "Authentication or invalid credentials failure",
    ),
    RetryRule(
        "CRED_LOGON_FAILURE",
        "credential_auth",
        r"(logon\s+failure|login\s+failed\s+for\s+user|access\s+is\s+denied|permission\s+denied)",
        "OS/DB/vCenter logon or permission denied",
    ),
    # 1b. Schedule Conflict / False-Positive Overlap -> DO NOT BLIND RETRY
    RetryRule(
        "SCHED_ALREADY_RUNNING",
        "schedule_conflict",
        r"(workflow|action|backup|group|client)[^\n]*(already\s+(running|in\s+progress|active|being\s+backed\s+up)|is\s+still\s+running)",
        "False-positive failure: another scheduled backup/workflow is already running for this client",
    ),
    RetryRule(
        "SCHED_LOCK_CONTENTION",
        "schedule_conflict",
        r"(another\s+(backup|snapshot|task)\s+is\s+already\s+in\s+progress|unable\s+to\s+lock\s+vm.*another|vss\s+shadow\s+copy\s+already\s+in\s+progress|exclusive\s+backup\s+lock\s+held|schedule\s+conflict)",
        "False-positive failure: VM/DB/VSS lock held by overlapping backup schedule",
    ),
    # 2. Capacity / Media Full / Read-Only -> DO NOT BLIND RETRY
    RetryRule(
        "CAP_DD_READONLY",
        "capacity_full",
        r"(read[- ]only\s*(mode|device|volume|file\s*system|filesystem)?|marked\s+read[- ]only|device\s+is\s+not\s+writable|cannot\s+write\s+to\s+read[- ]only)",
        "Target Data Domain or DD Boost device marked read-only",
    ),
    RetryRule(
        "CAP_DD_FULL",
        "capacity_full",
        r"(no\s+space\s+left\s+on\s+device|filesystem\s+is\s+full|dd\s+boost.*quota\s+exceeded|waiting\s+for\s+1\s+writable\s+volume|no\s+writable\s+volume)",
        "Target Data Domain full or no writable media",
    ),
    # 3. Configuration / Missing Target -> DO NOT RETRY
    RetryRule(
        "CFG_MISSING_TARGET",
        "config_missing",
        r"(no\s+such\s+file\s+or\s+directory|vm\s+not\s+found|client\s+is\s+not\s+configured|unknown\s+saveset)",
        "Missing saveset path, VM, or unconfigured client",
    ),
    # 4. Transient / Recoverable -> SAFE TO AUTO-RETRY (specific rules first)
    RetryRule(
        "TRANS_VSS_SNAPSHOT",
        "transient",
        r"(vss.*(writer|snapshot).*(busy|retry|transient|timeout)|cannot\s+create\s+snapshot|quiesce.*timeout)",
        "Transient VSS or VMware snapshot contention",
    ),
    RetryRule(
        "TRANS_VPROXY_BUSY",
        "transient",
        r"(vproxy.*(busy|no\s+available|hotadd\s+slot)|max\s+sessions\s+reached|dd\s+boost\s+stream\s+dropped)",
        "Transient vProxy/storage node session contention",
    ),
    RetryRule(
        "TRANS_NETWORK_RPC",
        "transient",
        r"(rpc\s+error|connection\s+reset\s+by\s+peer|timed?\s*out|unable\s+to\s+contact\s+nsrexecd|broken\s+pipe)",
        "Transient network or RPC timeout",
    ),
]


@dataclass(slots=True)
class NetWorkerConfig:
    backend: str = "auto"  # rest | cli | auto | mock
    host: str = "localhost"
    rest_port: int = 9090
    username: str = "administrator"
    password_env: str = "NW_PASSWORD"
    verify_ssl: bool = False
    timeout_sec: int = 30
    cli_via_ssh: bool = False
    ssh_user: str = "root"
    ssh_key_path: str | None = None
    cli_bin_dir: str = ""  # optional path prefix for mminfo/nsradmin/nsrinfo


@dataclass(slots=True)
class DataDomainNodeConfig:
    name: str
    host: str
    backend: str = "auto"  # rest | ssh | auto | mock
    rest_port: int = 3009
    username: str = "sysadmin"
    password_env: str = "DD_PASSWORD"
    verify_ssl: bool = False
    timeout_sec: int = 30
    ssh_user: str = "sysadmin"
    ssh_key_path: str | None = None
    default_pool: str = ""  # NetWorker destination pool mapped to this DD


@dataclass(slots=True)
class SteeringConfig:
    source_high_water_pct: float = 85.0
    source_target_after_move_pct: float = 78.0
    target_eligible_max_pct: float = 70.0
    target_max_after_move_pct: float = 80.0
    cold_start_local_comp_ratio: float = 2.2
    steady_state_dedup_ratio: float = 6.0
    projection_safety_margin: float = 1.10
    cooldown_days: int = 14
    skip_anomalous_workflows: bool = True
    allow_clone_conflict_move: bool = False
    pool_map_by_dd: dict[str, str] = field(default_factory=dict)


@dataclass(slots=True)
class GrowthConfig:
    min_history_points: int = 3
    lookback_fulls: int = 10
    jump_pct_threshold: float = 20.0
    jump_abs_gib_threshold: float = 50.0
    dedup_drop_pct_threshold: float = 35.0
    top_contributors_limit: int = 10
    enable_cfi_drilldown: bool = True


@dataclass(slots=True)
class RetryConfig:
    enabled: bool = True
    max_retries_per_job_per_day: int = 1
    retry_lookback_hours: int = 24
    allowed_hours_start: int = 0  # 0..23
    allowed_hours_end: int = 23  # 0..23
    rules_file: str | None = None


@dataclass(slots=True)
class CleanupConfig:
    enabled: bool = True
    aborted_grace_hours: int = 48
    purge_aborted_incomplete: bool = True
    purge_expired_recyclable: bool = True
    purge_suspect: bool = True
    run_nsrim_after_purge: bool = True
    dd_clean_min_cleanable_gib: float = 1000.0
    dd_clean_min_cleanable_pct: float = 5.0
    dd_clean_min_interval_days: int = 3


@dataclass(slots=True)
class CloudTierConfig:
    enabled: bool = True
    trigger_active_pct: float = 82.0
    target_active_after_offload_pct: float = 78.0
    min_object_age_days: int = 14
    cloud_max_after_move_pct: float = 85.0
    mode: str = "auto"  # auto | dd_data_movement | nw_stage
    cloud_pool_map_by_dd: dict[str, str] = field(default_factory=dict)


@dataclass(slots=True)
class IncidentConfig:
    enabled: bool = True
    stuck_job_hours: float = 12.0
    failure_storm_threshold: int = 3
    dd_critical_full_pct: float = 95.0


@dataclass(slots=True)
class ScheduleAuditConfig:
    enabled: bool = True
    min_full_backups_retained: int = 2  # Must keep >=2 fulls to jump incrementally to any day of previous week
    retention_safety_buffer_days: int = 1  # Extra grace days so Full #1 doesn't expire if Full #2 runs late
    max_incremental_chain_days: int = 14
    max_allowed_hourly_gap_hours: float = 4.0
    default_full_duration_min: int = 180
    default_incr_duration_min: int = 45
    default_hourly_duration_min: int = 15
    check_actual_full_copies_on_disk: bool = True


@dataclass(slots=True)
class SecurityConfig:
    auth_enabled: bool = False  # Set True in production/CyberArk deployments to require RBAC login
    auth_db_path: str = ""  # Defaults to <data_dir>/auth_vault.db
    max_failed_logins: int = 5
    lockout_minutes: int = 15
    session_ttl_hours: int = 12
    cyberark_cpm_token_env: str = "SMARTWORKER_CYBERARK_TOKEN"
    cyberark_ccp_url: str = ""
    cyberark_app_id: str = ""


@dataclass(slots=True)
class AlertConfig:
    enabled: bool = False
    smtp_host: str = "localhost"
    smtp_port: int = 25
    use_starttls: bool = False
    use_ssl: bool = False
    smtp_username: str = ""
    smtp_password_env: str = "SMARTWORKER_SMTP_PASSWORD"
    from_addr: str = "smartworker@corp.local"
    to_addrs: list[str] = field(default_factory=list)  # Admins / schedule watchers
    subject_prefix: str = "[SmartWorker]"
    daily_once: bool = True  # Deduplicate daily digest to once per UTC day
    daily_digest_hour_utc: int = 8
    only_send_on_genuine_failures: bool = True
    suppress_false_positives: bool = True  # Exclude FALSE_POSITIVE_SCHEDULE_CONFLICT from backup failure alerts
    include_critical_incidents: bool = True
    include_critical_schedule_gaps: bool = True


@dataclass(slots=True)
class SyslogConfig:
    """RFC 5424 Syslog forwarding configuration (toggleable on/off)."""

    enabled: bool = False
    host: str = "syslog.corp.local"
    port: int = 514
    protocol: str = "udp"  # udp (RFC 5426) | tcp (RFC 6587) | tls (RFC 5425)
    tcp_framing: str = "octet"  # octet (RFC 6587 octet-counting) | newline
    facility: int = 16  # 16 = local0 .. 23 = local7
    app_name: str = "smartworker"
    enterprise_id: int = 49152  # Private Enterprise Number for RFC 5424 Structured Data
    verify_ssl: bool = True
    min_severity: str = "info"  # debug | info | notice | warning | error | critical


@dataclass(slots=True)
class MonitoringConfig:
    """Periodic monitoring poller (authenticates/logs in at least once & polls on schedule)."""

    enabled: bool = True
    login_on_startup: bool = True  # Verify NetWorker/DD login & run initial monitoring poll on startup
    poll_interval_minutes: int = 60  # Poll monitoring at least once per interval (e.g. 60m or 1440m daily)
    trend_window_days: int = 14  # 2-week policy backup size trending window
    verify_backup_files: bool = True  # Inspect actual backed-up file sizes & timestamps (not NW status alone)
    verification_lookback_hours: int = 24
    emit_syslog_on_poll: bool = True
    send_daily_email_on_poll: bool = False


@dataclass(slots=True)
class ImmutabilityAuditConfig:
    """Configuration for DD MTree Immutability (Retention Lock), Compression Consistency, and Stalled Cleanup Audit."""

    enabled: bool = True
    min_acceptable_comp_ratio: float = 2.0  # Flag <= 2.0x as compression not happening (e.g., 1.0x)
    peer_ratio_min_baseline: float = 5.0  # Peer median threshold above which severe laggards are flagged
    peer_outlier_fraction: float = 0.25  # Flag when actual ratio <= 25% of peer median (e.g. 1x vs 30x)
    min_pre_comp_gib_for_comp_check: float = 100.0  # Ignore tiny/empty MTrees or savesets
    unreclaimed_gib_threshold: float = 50.0  # Flag stalled cleanup when unreclaimed expired data >= threshold
    clean_overdue_days: int = 7  # Flag DD clean overdue if last clean > N days ago while cleanable data sits
    replication_lag_warn_hours: float = 24.0  # Flag MTree replication lag pinning base snapshots
    allow_governance_revert: bool = True  # Allow Governance-mode lock revert (Compliance revert is ALWAYS forbidden)


@dataclass(slots=True)
class SmartWorkerConfig:
    db_path: str = "smartworker.db"
    require_quiet_window: bool = True
    networker: NetWorkerConfig = field(default_factory=NetWorkerConfig)
    data_domains: list[DataDomainNodeConfig] = field(default_factory=list)
    steering: SteeringConfig = field(default_factory=SteeringConfig)
    growth: GrowthConfig = field(default_factory=GrowthConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)
    cleanup: CleanupConfig = field(default_factory=CleanupConfig)
    cloud_tier: CloudTierConfig = field(default_factory=CloudTierConfig)
    incidents: IncidentConfig = field(default_factory=IncidentConfig)
    schedule_audit: ScheduleAuditConfig = field(default_factory=ScheduleAuditConfig)
    immutability_audit: ImmutabilityAuditConfig = field(default_factory=ImmutabilityAuditConfig)
    security: SecurityConfig = field(default_factory=SecurityConfig)
    alerts: AlertConfig = field(default_factory=AlertConfig)
    syslog: SyslogConfig = field(default_factory=SyslogConfig)
    monitoring: MonitoringConfig = field(default_factory=MonitoringConfig)
    retry_rules: list[RetryRule] = field(default_factory=lambda: list(DEFAULT_RETRY_RULES))

    def resolve_password(self, env_var: str) -> str:
        return os.environ.get(env_var, "")


def load_retry_rules(path: str | Path) -> list[RetryRule]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    rules: list[RetryRule] = []
    for item in raw.get("rules", raw if isinstance(raw, list) else []):
        rules.append(
            RetryRule(
                rule_id=str(item["rule_id"]),
                category=str(item["category"]),
                pattern=str(item["pattern"]),
                description=str(item.get("description", "")),
            )
        )
    return rules


def load_config(path: str | Path | None = None) -> SmartWorkerConfig:
    """Load SmartWorker configuration from a TOML file (or return defaults)."""
    if path is None:
        return SmartWorkerConfig()

    cfg_path = Path(path)
    data: dict[str, Any] = tomllib.loads(cfg_path.read_text(encoding="utf-8"))

    general = data.get("general", {})
    nw_raw = data.get("networker", {})
    steering_raw = data.get("steering", {})
    growth_raw = data.get("growth", {})
    retry_raw = data.get("retry", {})
    cleanup_raw = data.get("cleanup", {})
    cloud_raw = data.get("cloud_tier", {})

    nw_cfg = NetWorkerConfig(
        backend=nw_raw.get("backend", "auto"),
        host=nw_raw.get("host", "localhost"),
        rest_port=int(nw_raw.get("rest_port", 9090)),
        username=nw_raw.get("username", "administrator"),
        password_env=nw_raw.get("password_env", "NW_PASSWORD"),
        verify_ssl=bool(nw_raw.get("verify_ssl", False)),
        timeout_sec=int(nw_raw.get("timeout_sec", 30)),
        cli_via_ssh=bool(nw_raw.get("cli_via_ssh", False)),
        ssh_user=nw_raw.get("ssh_user", "root"),
        ssh_key_path=nw_raw.get("ssh_key_path"),
        cli_bin_dir=nw_raw.get("cli_bin_dir", ""),
    )

    dd_nodes: list[DataDomainNodeConfig] = []
    pool_map: dict[str, str] = dict(steering_raw.get("pool_map_by_dd", {}))
    for item in data.get("data_domains", []):
        node = DataDomainNodeConfig(
            name=item["name"],
            host=item["host"],
            backend=item.get("backend", "auto"),
            rest_port=int(item.get("rest_port", 3009)),
            username=item.get("username", "sysadmin"),
            password_env=item.get("password_env", "DD_PASSWORD"),
            verify_ssl=bool(item.get("verify_ssl", False)),
            timeout_sec=int(item.get("timeout_sec", 30)),
            ssh_user=item.get("ssh_user", "sysadmin"),
            ssh_key_path=item.get("ssh_key_path"),
            default_pool=item.get("default_pool", ""),
        )
        dd_nodes.append(node)
        if node.default_pool and node.name not in pool_map:
            pool_map[node.name] = node.default_pool

    steering_cfg = SteeringConfig(
        source_high_water_pct=float(steering_raw.get("source_high_water_pct", 85.0)),
        source_target_after_move_pct=float(steering_raw.get("source_target_after_move_pct", 78.0)),
        target_eligible_max_pct=float(steering_raw.get("target_eligible_max_pct", 70.0)),
        target_max_after_move_pct=float(steering_raw.get("target_max_after_move_pct", 80.0)),
        cold_start_local_comp_ratio=float(steering_raw.get("cold_start_local_comp_ratio", 2.2)),
        steady_state_dedup_ratio=float(steering_raw.get("steady_state_dedup_ratio", 6.0)),
        projection_safety_margin=float(steering_raw.get("projection_safety_margin", 1.10)),
        cooldown_days=int(steering_raw.get("cooldown_days", 14)),
        skip_anomalous_workflows=bool(steering_raw.get("skip_anomalous_workflows", True)),
        allow_clone_conflict_move=bool(steering_raw.get("allow_clone_conflict_move", False)),
        pool_map_by_dd=pool_map,
    )

    growth_cfg = GrowthConfig(
        min_history_points=int(growth_raw.get("min_history_points", 3)),
        lookback_fulls=int(growth_raw.get("lookback_fulls", 10)),
        jump_pct_threshold=float(growth_raw.get("jump_pct_threshold", 20.0)),
        jump_abs_gib_threshold=float(growth_raw.get("jump_abs_gib_threshold", 50.0)),
        dedup_drop_pct_threshold=float(growth_raw.get("dedup_drop_pct_threshold", 35.0)),
        top_contributors_limit=int(growth_raw.get("top_contributors_limit", 10)),
        enable_cfi_drilldown=bool(growth_raw.get("enable_cfi_drilldown", True)),
    )

    retry_cfg = RetryConfig(
        enabled=bool(retry_raw.get("enabled", True)),
        max_retries_per_job_per_day=int(retry_raw.get("max_retries_per_job_per_day", 1)),
        retry_lookback_hours=int(retry_raw.get("retry_lookback_hours", 24)),
        allowed_hours_start=int(retry_raw.get("allowed_hours_start", 0)),
        allowed_hours_end=int(retry_raw.get("allowed_hours_end", 23)),
        rules_file=retry_raw.get("rules_file"),
    )

    cleanup_cfg = CleanupConfig(
        enabled=bool(cleanup_raw.get("enabled", True)),
        aborted_grace_hours=int(cleanup_raw.get("aborted_grace_hours", 48)),
        purge_aborted_incomplete=bool(cleanup_raw.get("purge_aborted_incomplete", True)),
        purge_expired_recyclable=bool(cleanup_raw.get("purge_expired_recyclable", True)),
        purge_suspect=bool(cleanup_raw.get("purge_suspect", True)),
        run_nsrim_after_purge=bool(cleanup_raw.get("run_nsrim_after_purge", True)),
        dd_clean_min_cleanable_gib=float(cleanup_raw.get("dd_clean_min_cleanable_gib", 1000.0)),
        dd_clean_min_cleanable_pct=float(cleanup_raw.get("dd_clean_min_cleanable_pct", 5.0)),
        dd_clean_min_interval_days=int(cleanup_raw.get("dd_clean_min_interval_days", 3)),
    )

    cloud_cfg = CloudTierConfig(
        enabled=bool(cloud_raw.get("enabled", True)),
        trigger_active_pct=float(cloud_raw.get("trigger_active_pct", 82.0)),
        target_active_after_offload_pct=float(cloud_raw.get("target_active_after_offload_pct", 78.0)),
        min_object_age_days=int(cloud_raw.get("min_object_age_days", 14)),
        cloud_max_after_move_pct=float(cloud_raw.get("cloud_max_after_move_pct", 85.0)),
        mode=str(cloud_raw.get("mode", "auto")),
        cloud_pool_map_by_dd=dict(cloud_raw.get("cloud_pool_map_by_dd", {})),
    )

    inc_raw = data.get("incidents", {})
    inc_cfg = IncidentConfig(
        enabled=bool(inc_raw.get("enabled", True)),
        stuck_job_hours=float(inc_raw.get("stuck_job_hours", 12.0)),
        failure_storm_threshold=int(inc_raw.get("failure_storm_threshold", 3)),
        dd_critical_full_pct=float(inc_raw.get("dd_critical_full_pct", 95.0)),
    )

    sched_raw = data.get("schedule_audit", {})
    sched_cfg = ScheduleAuditConfig(
        enabled=bool(sched_raw.get("enabled", True)),
        min_full_backups_retained=int(sched_raw.get("min_full_backups_retained", 2)),
        retention_safety_buffer_days=int(sched_raw.get("retention_safety_buffer_days", 1)),
        max_incremental_chain_days=int(sched_raw.get("max_incremental_chain_days", 14)),
        max_allowed_hourly_gap_hours=float(sched_raw.get("max_allowed_hourly_gap_hours", 4.0)),
        default_full_duration_min=int(sched_raw.get("default_full_duration_min", 180)),
        default_incr_duration_min=int(sched_raw.get("default_incr_duration_min", 45)),
        default_hourly_duration_min=int(sched_raw.get("default_hourly_duration_min", 15)),
        check_actual_full_copies_on_disk=bool(sched_raw.get("check_actual_full_copies_on_disk", True)),
    )

    sec_raw = data.get("security", {})
    sec_cfg = SecurityConfig(
        auth_enabled=bool(sec_raw.get("auth_enabled", False)),
        auth_db_path=str(sec_raw.get("auth_db_path", "")),
        max_failed_logins=int(sec_raw.get("max_failed_logins", 5)),
        lockout_minutes=int(sec_raw.get("lockout_minutes", 15)),
        session_ttl_hours=int(sec_raw.get("session_ttl_hours", 12)),
        cyberark_cpm_token_env=str(sec_raw.get("cyberark_cpm_token_env", "SMARTWORKER_CYBERARK_TOKEN")),
        cyberark_ccp_url=str(sec_raw.get("cyberark_ccp_url", "")),
        cyberark_app_id=str(sec_raw.get("cyberark_app_id", "")),
    )

    alert_raw = data.get("alerts", {})
    alert_cfg = AlertConfig(
        enabled=bool(alert_raw.get("enabled", False)),
        smtp_host=str(alert_raw.get("smtp_host", "localhost")),
        smtp_port=int(alert_raw.get("smtp_port", 25)),
        use_starttls=bool(alert_raw.get("use_starttls", False)),
        use_ssl=bool(alert_raw.get("use_ssl", False)),
        smtp_username=str(alert_raw.get("smtp_username", "")),
        smtp_password_env=str(alert_raw.get("smtp_password_env", "SMARTWORKER_SMTP_PASSWORD")),
        from_addr=str(alert_raw.get("from_addr", "smartworker@corp.local")),
        to_addrs=[str(x) for x in alert_raw.get("to_addrs", []) or []],
        subject_prefix=str(alert_raw.get("subject_prefix", "[SmartWorker]")),
        daily_once=bool(alert_raw.get("daily_once", True)),
        daily_digest_hour_utc=int(alert_raw.get("daily_digest_hour_utc", 8)),
        only_send_on_genuine_failures=bool(alert_raw.get("only_send_on_genuine_failures", True)),
        suppress_false_positives=bool(alert_raw.get("suppress_false_positives", True)),
        include_critical_incidents=bool(alert_raw.get("include_critical_incidents", True)),
        include_critical_schedule_gaps=bool(alert_raw.get("include_critical_schedule_gaps", True)),
    )

    sys_raw = data.get("syslog", {})
    sys_cfg = SyslogConfig(
        enabled=bool(sys_raw.get("enabled", False)),
        host=str(sys_raw.get("host", "syslog.corp.local")),
        port=int(sys_raw.get("port", 514)),
        protocol=str(sys_raw.get("protocol", "udp")),
        tcp_framing=str(sys_raw.get("tcp_framing", "octet")),
        facility=int(sys_raw.get("facility", 16)),
        app_name=str(sys_raw.get("app_name", "smartworker")),
        enterprise_id=int(sys_raw.get("enterprise_id", 49152)),
        verify_ssl=bool(sys_raw.get("verify_ssl", True)),
        min_severity=str(sys_raw.get("min_severity", "info")),
    )

    mon_raw = data.get("monitoring", {})
    mon_cfg = MonitoringConfig(
        enabled=bool(mon_raw.get("enabled", True)),
        login_on_startup=bool(mon_raw.get("login_on_startup", True)),
        poll_interval_minutes=int(mon_raw.get("poll_interval_minutes", 60)),
        trend_window_days=int(mon_raw.get("trend_window_days", 14)),
        verify_backup_files=bool(mon_raw.get("verify_backup_files", True)),
        verification_lookback_hours=int(mon_raw.get("verification_lookback_hours", 24)),
        emit_syslog_on_poll=bool(mon_raw.get("emit_syslog_on_poll", True)),
        send_daily_email_on_poll=bool(mon_raw.get("send_daily_email_on_poll", False)),
    )

    imm_raw = data.get("immutability_audit", {})
    imm_cfg = ImmutabilityAuditConfig(
        enabled=bool(imm_raw.get("enabled", True)),
        min_acceptable_comp_ratio=float(imm_raw.get("min_acceptable_comp_ratio", 2.0)),
        peer_ratio_min_baseline=float(imm_raw.get("peer_ratio_min_baseline", 5.0)),
        peer_outlier_fraction=float(imm_raw.get("peer_outlier_fraction", 0.25)),
        min_pre_comp_gib_for_comp_check=float(imm_raw.get("min_pre_comp_gib_for_comp_check", 100.0)),
        unreclaimed_gib_threshold=float(imm_raw.get("unreclaimed_gib_threshold", 50.0)),
        clean_overdue_days=int(imm_raw.get("clean_overdue_days", 7)),
        replication_lag_warn_hours=float(imm_raw.get("replication_lag_warn_hours", 24.0)),
        allow_governance_revert=bool(imm_raw.get("allow_governance_revert", True)),
    )

    rules = list(DEFAULT_RETRY_RULES)
    if retry_cfg.rules_file:
        rules_path = Path(retry_cfg.rules_file)
        if not rules_path.is_absolute():
            rules_path = cfg_path.parent / rules_path
        rules = load_retry_rules(rules_path)

    return SmartWorkerConfig(
        db_path=str(general.get("db_path", "smartworker.db")),
        require_quiet_window=bool(general.get("require_quiet_window", True)),
        networker=nw_cfg,
        data_domains=dd_nodes,
        steering=steering_cfg,
        growth=growth_cfg,
        retry=retry_cfg,
        cleanup=cleanup_cfg,
        cloud_tier=cloud_cfg,
        incidents=inc_cfg,
        schedule_audit=sched_cfg,
        immutability_audit=imm_cfg,
        security=sec_cfg,
        alerts=alert_cfg,
        syslog=sys_cfg,
        monitoring=mon_cfg,
        retry_rules=rules,
    )
