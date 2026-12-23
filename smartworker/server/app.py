"""Multi-tenant FastAPI REST API & Web UI server for containerized SmartWorker deployments.

Supports 1..N isolated NetWorker instances (each with its own SQLite DB, config,
Data Domains, watchdog, self-recovery, and labeled Prometheus metrics):
  - `GET  /api/v1/instances`                     (list all managed NetWorker instances)
  - `POST /api/v1/instances`                     (create/register a new isolated instance)
  - `DELETE /api/v1/instances/{instance_id}`     (unregister an instance)
  - `POST /api/v1/runs/all`                      (execute Dry-Run or Apply across all instances)
  - `GET/POST /api/v1/instances/{id}/...`        (instance-scoped runs, state, config, metrics, self-check, reinit-db)
  - `GET  /healthz`                              (fleet liveness probe — HTTP 503 if ANY instance is unhealthy/hung)
  - `GET  /metrics`                              (Prometheus metrics labeled by `instance="..."`)
  - Backwards-compatible default-instance routes (`/api/v1/runs`, `/api/v1/state`, etc.)
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from smartworker import __version__
from smartworker.cli_wrapper import list_cli_commands_for_role
from smartworker.config import SmartWorkerConfig, load_config
from smartworker.db_backend import is_postgres_dsn, redact_dsn
from smartworker.instances import InstanceContext, InstanceManager
from smartworker.security import (
    ROLE_PERMISSIONS,
    VALID_ROLES,
    AuthenticatedPrincipal,
    AuthVaultStore,
    generate_strong_password,
    has_permission,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"


class RunOverrides(BaseModel):
    """Optional deterministic parameter overrides for a run (great for dry-run what-if testing)."""

    source_high_water_pct: float | None = Field(default=None, ge=10.0, le=99.0)
    source_target_after_move_pct: float | None = Field(default=None, ge=10.0, le=98.0)
    target_eligible_max_pct: float | None = Field(default=None, ge=10.0, le=95.0)
    target_max_after_move_pct: float | None = Field(default=None, ge=10.0, le=98.0)
    cloud_trigger_active_pct: float | None = Field(default=None, ge=10.0, le=99.0)
    cloud_min_object_age_days: int | None = Field(default=None, ge=1, le=3650)
    cloud_max_after_move_pct: float | None = Field(default=None, ge=10.0, le=99.0)
    aborted_grace_hours: int | None = Field(default=None, ge=0, le=720)
    min_full_backups_retained: int | None = Field(default=None, ge=1, le=12)


class TriggerRunRequest(BaseModel):
    """Request payload for POST /api/v1/runs and POST /api/v1/instances/{id}/runs."""

    apply: bool = Field(
        default=False,
        description="False (default) runs a deterministic dry-run simulation; True executes actions.",
    )
    force: bool = Field(
        default=False,
        description="Run even if NetWorker reports active backup jobs.",
    )
    mock: bool | None = Field(
        default=None,
        description="Use built-in mock simulator. Defaults to instance mock setting.",
    )
    mock_scenario: str | None = Field(
        default=None,
        description="Optional mock scenario ('default' or 'readonly_storm').",
    )
    overrides: RunOverrides | None = Field(
        default=None,
        description="Optional threshold overrides for deterministic what-if exploration.",
    )
    include_text_report: bool = Field(
        default=False,
        description="Include the plain-text CLI report alongside structured JSON.",
    )


class DataDomainSpec(BaseModel):
    name: str
    host: str
    backend: str = "auto"
    default_pool: str = ""


class CreateInstanceRequest(BaseModel):
    """Request payload for POST /api/v1/instances to register a new isolated NetWorker tenant."""

    instance_id: str = Field(..., description="Unique slug e.g. 'nw-prod-sg' or 'nw-db-cluster'")
    display_name: str = Field(default="", description="Human-readable instance label")
    mock: bool = Field(default=False, description="False (default) connects to a real NetWorker server; True is test-only")
    mock_scenario: str = Field(default="default", description="Test-only scenario ('default' or 'readonly_storm')")
    networker_host: str = Field(default="nw-server.corp.local")
    networker_backend: str = Field(default="auto", description="auto | rest | cli | mock")
    data_domains: list[DataDomainSpec] = Field(default_factory=list)
    db_path: str | None = Field(
        default=None,
        description="Optional custom SQLite path (defaults to <data_dir>/instances/<instance_id>/smartworker.db)",
    )
    source_high_water_pct: float = Field(default=85.0, ge=10.0, le=99.0)
    target_eligible_max_pct: float = Field(default=70.0, ge=10.0, le=95.0)
    target_max_after_move_pct: float = Field(default=80.0, ge=10.0, le=98.0)


class OrchestrateSchedulesRequest(BaseModel):
    """Single-click schedule change orchestration payload (merge blueprint, gap fix, or all)."""

    action: str = Field(default="all", description="'all' | 'merge' | 'gap'")
    target_id: str | None = Field(
        default=None,
        description="Required when action is 'merge' (e.g. MERGE-001) or 'gap' (e.g. GAP-002).",
    )
    apply: bool = Field(
        default=True,
        description="True executes NetWorker schedule mutation; False previews exact changes.",
    )
    mock: bool | None = Field(default=None)


class ImmutabilityResolveRequest(BaseModel):
    """Dry-run preview or safe live execution for Immutability & Stalled MTree Cleanup remediation."""

    finding_id: str | None = Field(default=None, description="Specific finding ID (e.g. IMM-001)")
    resolve_all: bool = Field(default=False, description="True resolves all auto-resolvable findings safely")
    apply: bool = Field(default=False, description="False previews remediation (dry-run); True applies safely")
    strategy_override: str | None = Field(
        default=None,
        description="Optional override (e.g. 'ALIGN_MTREE_MIN_MAX' or 'ALIGN_NW_RETENTION_TO_MTREE')",
    )
    mock: bool | None = Field(default=None)


class OnboardingApiRequest(BaseModel):
    """New client onboarding request — just specify how many days of recovery you want to keep!"""

    client: str = Field(..., min_length=1, description="Hostname or VM name to protect (e.g. 'erp-new-02.corp.local')")
    desired_recovery_days: int = Field(
        default=7,
        ge=1,
        le=3650,
        description="How many days back you want to be able to recover incrementally on any day.",
    )
    saveset_scope: str = Field(default="All", description="Saveset path, VM, or DB scope (e.g. '/data', 'RMAN:/oradata')")
    workload_type: str = Field(default="filesystem", description="filesystem | vmware | database | db_logs")
    include_hourly: bool = Field(default=False, description="Also provision a conflict-free hourly workflow with auto blackout")
    hourly_interval_hours: float = Field(default=1.0, ge=0.5, le=12.0)
    estimated_full_gib: float = Field(default=500.0, ge=1.0, le=500_000.0)
    full_cadence: str = Field(default="auto", description="auto (weekly full) | weekly | daily")
    preferred_start_time: str | None = Field(default=None, description="Optional HH:MM; auto-shifted if conflicting")
    preferred_full_day: str | None = Field(default=None, description="Optional sun..sat; auto-balanced if omitted")
    policy_name: str | None = Field(default=None)
    mock: bool | None = Field(default=None)


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)


class ChangePasswordRequest(BaseModel):
    current_password: str = Field(..., min_length=1)
    new_password: str = Field(..., min_length=8)


class CreateUserRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=64)
    password: str | None = Field(default=None, description="Optional; auto-generates strong password if omitted")
    role: str = Field(default="operator", description="viewer | operator | senior_operator | admin")
    display_name: str = Field(default="")
    cyberark_managed: bool = Field(default=False)
    cyberark_safe: str = Field(default="")


class UpdateUserRequest(BaseModel):
    role: str | None = Field(default=None)
    display_name: str | None = Field(default=None)
    disabled: bool | None = Field(default=None)
    cyberark_managed: bool | None = Field(default=None)
    cyberark_safe: str | None = Field(default=None)


class AdminResetPasswordRequest(BaseModel):
    new_password: str | None = Field(default=None, description="Optional; auto-generates strong password if omitted")


class PutVaultSecretRequest(BaseModel):
    secret_key: str = Field(..., min_length=1, description="e.g. 'nw-prod-1:networker' or 'nw-prod-1:dd01'")
    secret_value: str = Field(..., min_length=1)
    category: str = Field(default="networker", description="networker | datadomain | cyberark | smtp | generic")
    instance_id: str = Field(default="")
    username: str = Field(default="")
    cyberark_safe: str = Field(default="")
    cyberark_object: str = Field(default="")


class CyberArkLaunchTokenRequest(BaseModel):
    username: str = Field(..., min_length=1)
    target_instance: str = Field(default="")
    ttl_seconds: int = Field(default=60, ge=15, le=300)


class CyberArkVerifyRequest(BaseModel):
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)


class CyberArkRotateRequest(BaseModel):
    target_type: str = Field(
        default="smartworker_user",
        description="'smartworker_user' | 'networker_credential' | 'datadomain_credential' | 'vault_secret'",
    )
    username: str = Field(default="", description="Username for smartworker_user or service account")
    secret_key: str = Field(default="", description="Vault secret key when rotating a vaulted NetWorker/DD credential")
    instance_id: str = Field(default="")
    current_password: str | None = Field(default=None, description="Optional current password verification before rotating")
    new_password: str = Field(..., min_length=8)
    cyberark_safe: str = Field(default="")
    cyberark_object: str = Field(default="")


class CyberArkReconcileRequest(BaseModel):
    username: str = Field(..., min_length=1)
    new_password: str = Field(..., min_length=8)


class CliExecuteRequest(BaseModel):
    command_id: str = Field(..., description="Allowlisted NetWorker/DD CLI command ID (e.g. 'mminfo', 'jobquery', 'nsradmin-print')")
    args: str = Field(default="", description="Command arguments (shell metacharacters strictly blocked)")
    mock: bool | None = Field(default=None)


class AlertConfigUpdateRequest(BaseModel):
    enabled: bool | None = None
    smtp_host: str | None = None
    smtp_port: int | None = Field(default=None, ge=1, le=65535)
    use_starttls: bool | None = None
    use_ssl: bool | None = None
    smtp_username: str | None = None
    from_addr: str | None = None
    to_addrs: list[str] | None = None
    subject_prefix: str | None = None
    daily_once: bool | None = None
    daily_digest_hour_utc: int | None = Field(default=None, ge=0, le=23)
    only_send_on_genuine_failures: bool | None = None
    suppress_false_positives: bool | None = None
    include_critical_incidents: bool | None = None
    include_critical_schedule_gaps: bool | None = None


class TriggerAlertRequest(BaseModel):
    dry_run: bool = Field(default=True, description="True previews exact email without SMTP send; False transmits over SMTP")
    force: bool = Field(default=False, description="Send even if daily_once already sent today or alerts.enabled=false")
    to_addrs_override: list[str] | None = Field(default=None)
    mock: bool | None = Field(default=None)


class SyslogConfigUpdateRequest(BaseModel):
    """Toggle and configure IETF RFC 5424 syslog forwarding (UDP/TCP/TLS)."""

    enabled: bool | None = None
    host: str | None = None
    port: int | None = Field(default=None, ge=1, le=65535)
    protocol: str | None = Field(default=None, description="udp | tcp | tls")
    tcp_framing: str | None = Field(default=None, description="octet (RFC 6587) | newline")
    facility: int | None = Field(default=None, ge=0, le=23)
    app_name: str | None = None
    enterprise_id: int | None = Field(default=None, ge=1)
    verify_ssl: bool | None = None
    min_severity: str | None = Field(default=None, description="emerg | alert | crit | err | warning | notice | info | debug")


class SyslogTestRequest(BaseModel):
    dry_run: bool = Field(default=False, description="True formats RFC 5424 wire string without opening socket")
    message: str | None = Field(default=None)
    severity: str = Field(default="info")


class MonitoringConfigUpdateRequest(BaseModel):
    """Configure startup NetWorker login, periodic monitoring polling, and 4-quadrant file verification."""

    enabled: bool | None = None
    login_on_startup: bool | None = None
    poll_interval_minutes: int | None = Field(default=None, ge=0, le=1440)
    trend_window_days: int | None = Field(default=None, ge=1, le=90)
    verify_backup_files: bool | None = None
    verification_lookback_hours: int | None = Field(default=None, ge=1, le=168)
    emit_syslog_on_poll: bool | None = None
    send_daily_email_on_poll: bool | None = None


class PollNowRequest(BaseModel):
    mock: bool | None = Field(default=None)


def _resolve_instance(manager: InstanceManager, instance_id: str | None) -> InstanceContext:
    try:
        return manager.get(instance_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


def create_app(
    config_path: str | None = None,
    db_path: str | None = None,
    default_mock: bool | None = None,
    instances_dir: str | None = None,
    data_dir: str | None = None,
    multi_mock: bool | None = None,
    self_check_interval_sec: float = 60.0,
    max_run_duration_sec: float = 900.0,
    auth_enabled: bool | None = None,
    auth_db_path: str | None = None,
    cyberark_cpm_token: str | None = None,
    db_url: str | None = None,
) -> FastAPI:
    """Factory creating the multi-tenant FastAPI application (SQLite or HA PostgreSQL cluster)."""
    env_cfg = config_path if config_path is not None else os.environ.get("SMARTWORKER_CONFIG") or None
    if env_cfg and not Path(env_cfg).exists():
        env_cfg = None
    env_instances_dir = (
        instances_dir
        if instances_dir is not None
        else os.environ.get("SMARTWORKER_INSTANCES_DIR") or None
    )
    resolved_db_url = (
        db_url
        if db_url is not None
        else (os.environ.get("SMARTWORKER_DB_URL") or None)
    )
    env_db = (
        db_path
        if db_path is not None
        else (resolved_db_url or os.environ.get("SMARTWORKER_DB") or None)
    )
    if env_db and is_postgres_dsn(env_db) and not resolved_db_url:
        resolved_db_url = env_db

    env_data_dir = (
        data_dir
        if data_dir is not None
        else os.environ.get("SMARTWORKER_DATA_DIR")
        or (
            str(Path(env_db).parent)
            if (env_db and env_db != ":memory:" and not is_postgres_dsn(env_db))
            else "/tmp/smartworker_data"
        )
    )

    if default_mock is None:
        raw_mock = os.environ.get("SMARTWORKER_MOCK", "false").lower()
        default_mock = raw_mock in ("1", "true", "yes", "on")

    if multi_mock is None:
        raw_multi = os.environ.get("SMARTWORKER_MULTI_MOCK", "false").lower()
        multi_mock = raw_multi in ("1", "true", "yes", "on")

    if auth_enabled is None:
        raw_auth = os.environ.get("SMARTWORKER_AUTH_ENABLED", "false").lower()
        auth_enabled = raw_auth in ("1", "true", "yes", "on")

    resolved_auth_db = (
        auth_db_path
        or os.environ.get("SMARTWORKER_AUTH_DB_URL")
        or os.environ.get("SMARTWORKER_AUTH_DB")
        or (resolved_db_url if (resolved_db_url and is_postgres_dsn(resolved_db_url)) else None)
        or (str(Path(env_data_dir) / "auth_vault.db") if env_data_dir != ":memory:" else ":memory:")
    )
    resolved_cyberark_token = (
        cyberark_cpm_token
        if cyberark_cpm_token is not None
        else os.environ.get("SMARTWORKER_CYBERARK_TOKEN", "")
    )

    auth_store = AuthVaultStore(
        resolved_auth_db,
        keyfile_dir=env_data_dir if env_data_dir != ":memory:" else None,
    )
    auth_store.ensure_bootstrap_admin(
        username="admin",
        initial_password=os.environ.get("SMARTWORKER_ADMIN_PASSWORD") or None,
    )

    manager = InstanceManager(
        data_dir=env_data_dir,
        self_check_interval_sec=self_check_interval_sec,
        max_run_duration_sec=max_run_duration_sec,
        db_url=resolved_db_url,
        auth_store=auth_store,
    )

    # 1. Load directory of per-instance TOML files if provided (`SMARTWORKER_INSTANCES_DIR`)
    loaded_from_dir = 0
    if env_instances_dir:
        loaded_from_dir = manager.load_instances_dir(env_instances_dir)

    # 1b. Restore any previously registered NetWorker instances from shared PostgreSQL/SQLite registry
    #     so patched or newly scaled-out SmartWorker replicas recover all tenants automatically!
    restored_from_db = manager.restore_persisted_instances()

    # 2. Load explicit single TOML config if provided (`SMARTWORKER_CONFIG`), OR opt-in test mock instances.
    #    In clean production mode with no config yet, boot cleanly with 0 instances (no fake/mock data!).
    if loaded_from_dir == 0 and restored_from_db == 0:
        if env_cfg:
            cfg = load_config(env_cfg)
            if env_db:
                cfg.db_path = env_db
            primary_id = Path(env_cfg).stem
            manager.register(
                InstanceContext(
                    instance_id=primary_id,
                    display_name=f"NetWorker ({cfg.networker.host})",
                    base_config=cfg,
                    default_mock=default_mock,
                    mock_scenario="default",
                    config_path=env_cfg,
                    max_run_duration_sec=max_run_duration_sec,
                ),
                make_default=True,
            )
        elif default_mock:
            if multi_mock:
                # Test-only: boot 2 isolated mock NetWorker instances
                base1 = SmartWorkerConfig(
                    db_path=resolved_db_url or str(Path(env_data_dir) / "instances" / "nw-prod-1" / "smartworker.db")
                )
                base1.networker.host = "nw-prod-dc1.corp.local"
                manager.register(
                    InstanceContext(
                        instance_id="nw-prod-1",
                        display_name="NetWorker Prod DC1 (Capacity & Cloud Tier)",
                        base_config=base1,
                        default_mock=True,
                        mock_scenario="default",
                        max_run_duration_sec=max_run_duration_sec,
                    ),
                    make_default=True,
                )

                base2 = SmartWorkerConfig(
                    db_path=resolved_db_url or str(Path(env_data_dir) / "instances" / "nw-prod-2" / "smartworker.db")
                )
                base2.networker.host = "nw-prod-dc2.corp.local"
                manager.register(
                    InstanceContext(
                        instance_id="nw-prod-2",
                        display_name="NetWorker Prod DC2 (Read-Only + Zombie Storm)",
                        base_config=base2,
                        default_mock=True,
                        mock_scenario="readonly_storm",
                        max_run_duration_sec=max_run_duration_sec,
                    )
                )
            else:
                cfg = SmartWorkerConfig()
                if env_db:
                    cfg.db_path = env_db
                manager.register(
                    InstanceContext(
                        instance_id="nw-prod-1",
                        display_name="NetWorker Prod DC1",
                        base_config=cfg,
                        default_mock=True,
                        mock_scenario="default",
                        max_run_duration_sec=max_run_duration_sec,
                    ),
                    make_default=True,
                )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        manager.start_background_monitor()
        try:
            yield
        finally:
            manager.stop_background_monitor()

    app = FastAPI(
        title="SmartWorker API",
        version=__version__,
        lifespan=lifespan,
        description=(
            "Multi-tenant, stateful, deterministic Dell EMC NetWorker & Data Domain operations engine: "
            "isolated per-instance DBs (SQLite or HA PostgreSQL), 3-tier capacity relief (stale cleanup, Cloud Tier offload, "
            "cross-DD steering), smart auto-retry, growth anomaly drill-down, read-only/zombie incident detection, "
            "self-health watchdog, and Prometheus /metrics."
        ),
    )
    app.state.manager = manager
    app.state.auth_store = auth_store
    app.state.auth_enabled = bool(auth_enabled)
    # Backwards-compatible alias pointing to the default InstanceContext (or None before first instance is added)
    app.state.ctx = manager.get() if manager.list_instances() else None

    def _extract_token(request: Request) -> str | None:
        auth_hdr = request.headers.get("authorization", "")
        if auth_hdr.lower().startswith("bearer "):
            return auth_hdr[7:].strip()
        return request.cookies.get("sw_session")

    def _resolve_principal(request: Request) -> AuthenticatedPrincipal | None:
        tok = _extract_token(request)
        if tok:
            return auth_store.resolve_session(tok)
        if not auth_enabled:
            return AuthenticatedPrincipal(
                username="admin",
                display_name="Local Admin (Auth Optional Mode)",
                role="admin",
                source="dev_default",
            )
        return None

    def _require_perm(request: Request, permission: str) -> AuthenticatedPrincipal:
        principal = _resolve_principal(request)
        if principal is None:
            raise HTTPException(status_code=401, detail="Authentication required. Sign in or launch via CyberArk.")
        if not has_permission(principal.role, permission):
            auth_store.audit(
                principal.username,
                principal.role,
                "RBAC_DENIED",
                permission,
                "denied",
                principal.source,
                f"path={request.url.path}",
            )
            raise HTTPException(
                status_code=403,
                detail=f"Permission denied: role '{principal.role}' lacks '{permission}'.",
            )
        return principal

    def _require_cyberark_or_admin(request: Request) -> AuthenticatedPrincipal:
        hdr_token = request.headers.get("x-cyberark-token", "").strip()
        if resolved_cyberark_token and hdr_token and hdr_token == resolved_cyberark_token:
            return AuthenticatedPrincipal(
                username="cyberark_cpm",
                display_name="CyberArk PAM Connector",
                role="admin",
                source="cyberark",
            )
        return _require_perm(request, "cyberark:manage")

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    def serve_ui() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/login", include_in_schema=False)
    def serve_login_page() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    # ---- Authentication & Session Endpoints ----

    @app.post("/api/v1/auth/login", tags=["Auth & RBAC"])
    def auth_login(req: LoginRequest, response: Response) -> dict[str, Any]:
        ok, msg, token, principal = auth_store.authenticate(req.username, req.password, source="web")
        if not ok or not token or not principal:
            raise HTTPException(status_code=401, detail=msg)
        response.set_cookie(
            key="sw_session",
            value=token,
            httponly=True,
            samesite="lax",
            max_age=auth_store.session_ttl_hours * 3600,
        )
        return {
            "authenticated": True,
            "token": token,
            "user": {
                "username": principal.username,
                "display_name": principal.display_name,
                "role": principal.role,
                "source": principal.source,
                "must_change_password": principal.must_change_password,
                "permissions": sorted(ROLE_PERMISSIONS.get(principal.role, set())),
            },
        }

    @app.post("/api/v1/auth/logout", tags=["Auth & RBAC"])
    def auth_logout(request: Request, response: Response) -> dict[str, Any]:
        tok = _extract_token(request)
        if tok:
            auth_store.revoke_session(tok)
        response.delete_cookie("sw_session")
        return {"status": "logged_out"}

    @app.get("/api/v1/auth/me", tags=["Auth & RBAC"])
    def auth_me(request: Request) -> dict[str, Any]:
        principal = _resolve_principal(request)
        if principal is None:
            return {
                "authenticated": False,
                "auth_enabled": bool(auth_enabled),
                "user": None,
                "valid_roles": list(VALID_ROLES),
            }
        return {
            "authenticated": True,
            "auth_enabled": bool(auth_enabled),
            "vault_algorithm": auth_store.crypto.algorithm,
            "valid_roles": list(VALID_ROLES),
            "user": {
                "username": principal.username,
                "display_name": principal.display_name,
                "role": principal.role,
                "source": principal.source,
                "must_change_password": principal.must_change_password,
                "permissions": sorted(ROLE_PERMISSIONS.get(principal.role, set())),
            },
        }

    @app.post("/api/v1/auth/change-password", tags=["Auth & RBAC"])
    def auth_change_password(req: ChangePasswordRequest, request: Request) -> dict[str, Any]:
        principal = _resolve_principal(request)
        if principal is None or principal.source == "dev_default":
            raise HTTPException(status_code=401, detail="Sign in first to change your password.")
        ok, msg = auth_store.cyberark_verify_user_password(principal.username, req.current_password)
        if not ok:
            raise HTTPException(status_code=400, detail="Current password is incorrect.")
        user = auth_store.set_user_password(
            username=principal.username,
            new_password=req.new_password,
            actor=principal.username,
            actor_role=principal.role,
            source="web",
            must_change_password=False,
            action_name="PASSWORD_CHANGE",
        )
        return {"status": "password_changed", "user": user}

    # ---- Admin User Management, Encrypted Vault & Audit Log ----

    @app.get("/api/v1/admin/users", tags=["Admin & Vault"])
    def admin_list_users(request: Request) -> dict[str, Any]:
        _require_perm(request, "users:manage")
        return {"users": auth_store.list_users(), "roles": list(VALID_ROLES)}

    @app.post("/api/v1/admin/users", tags=["Admin & Vault"], status_code=201)
    def admin_create_user(req: CreateUserRequest, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        pwd = req.password or generate_strong_password(18)
        try:
            user = auth_store.create_user(
                username=req.username,
                password=pwd,
                role=req.role,
                display_name=req.display_name,
                actor=actor.username,
                actor_role=actor.role,
                must_change_password=req.password is None,
                cyberark_managed=req.cyberark_managed,
                cyberark_safe=req.cyberark_safe,
            )
            return {
                "status": "created",
                "user": user,
                "generated_password": pwd if req.password is None else None,
            }
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.patch("/api/v1/admin/users/{username}", tags=["Admin & Vault"])
    def admin_update_user(username: str, req: UpdateUserRequest, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        try:
            user = auth_store.update_user(
                username=username,
                role=req.role,
                display_name=req.display_name,
                disabled=req.disabled,
                cyberark_managed=req.cyberark_managed,
                cyberark_safe=req.cyberark_safe,
                actor=actor.username,
                actor_role=actor.role,
            )
            return {"status": "updated", "user": user}
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.delete("/api/v1/admin/users/{username}", tags=["Admin & Vault"])
    def admin_delete_user(username: str, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        try:
            auth_store.delete_user(username, actor=actor.username, actor_role=actor.role)
            return {"status": "deleted", "username": username}
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/v1/admin/users/{username}/unlock", tags=["Admin & Vault"])
    def admin_unlock_user(username: str, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        try:
            user = auth_store.unlock_user(username, actor=actor.username, actor_role=actor.role)
            return {"status": "unlocked", "user": user}
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/api/v1/admin/users/{username}/reset-password", tags=["Admin & Vault"])
    def admin_reset_user_password(
        username: str, req: AdminResetPasswordRequest, request: Request
    ) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        pwd = req.new_password or generate_strong_password(18)
        try:
            user = auth_store.set_user_password(
                username=username,
                new_password=pwd,
                actor=actor.username,
                actor_role=actor.role,
                must_change_password=True,
                unlock=True,
            )
            return {
                "status": "reset",
                "user": user,
                "generated_password": pwd if req.new_password is None else None,
            }
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/v1/admin/vault/secrets", tags=["Admin & Vault"])
    def admin_list_vault_secrets(request: Request) -> dict[str, Any]:
        _require_perm(request, "vault:manage")
        breakglass_target = "$SMARTWORKER_DB_URL" if auth_store.is_postgres else auth_store.redacted_db_path
        return {
            "encryption_algorithm": auth_store.crypto.algorithm,
            "db_backend": auth_store.backend,
            "auth_db_path": auth_store.redacted_db_path,
            "secrets": auth_store.list_vault_secrets_metadata(),
            "breakglass_command": f"python3 -m smartworker reset-admin-password --auth-db {breakglass_target} --username admin",
        }

    @app.post("/api/v1/admin/vault/secrets", tags=["Admin & Vault"], status_code=201)
    def admin_put_vault_secret(req: PutVaultSecretRequest, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "vault:manage")
        meta = auth_store.put_vault_secret(
            secret_key=req.secret_key,
            secret_value=req.secret_value,
            category=req.category,
            instance_id=req.instance_id,
            username=req.username,
            rotated_by=actor.username,
            cyberark_safe=req.cyberark_safe,
            cyberark_object=req.cyberark_object,
            source="api",
        )
        return {"status": "encrypted_and_stored", "secret": meta}

    @app.get("/api/v1/admin/audit-log", tags=["Admin & Vault"])
    def admin_audit_log(request: Request, limit: int = Query(default=50, ge=1, le=500)) -> dict[str, Any]:
        _require_perm(request, "audit:read")
        return {"entries": auth_store.list_audit_log(limit=limit)}

    # ---- CyberArk PAM Integration (PSM Launch + CPM Verify / Rotate / Reconcile) ----

    @app.post("/api/v1/cyberark/launch-token", tags=["CyberArk PAM"])
    def cyberark_issue_launch(req: CyberArkLaunchTokenRequest, request: Request) -> dict[str, Any]:
        """Issue a single-use short-lived launch token for CyberArk PSM / PVWA auto-login."""
        actor = _require_cyberark_or_admin(request)
        try:
            return auth_store.issue_cyberark_launch_token(
                username=req.username,
                target_instance=req.target_instance,
                ttl_seconds=req.ttl_seconds,
                actor=actor.username,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/api/v1/cyberark/launch", tags=["CyberArk PAM"])
    def cyberark_redeem_launch(token: str = Query(...), response: Response = None) -> dict[str, Any]:
        """Redeem a single-use CyberArk PSM launch token to establish an authenticated session."""
        ok, msg, session_tok, principal, target_inst = auth_store.redeem_cyberark_launch_token(token)
        if not ok or not session_tok or not principal:
            raise HTTPException(status_code=401, detail=msg)
        if response is not None:
            response.set_cookie(
                key="sw_session",
                value=session_tok,
                httponly=True,
                samesite="lax",
                max_age=auth_store.session_ttl_hours * 3600,
            )
        return {
            "authenticated": True,
            "source": "cyberark_psm",
            "token": session_tok,
            "target_instance": target_inst,
            "user": {
                "username": principal.username,
                "display_name": principal.display_name,
                "role": principal.role,
                "permissions": sorted(ROLE_PERMISSIONS.get(principal.role, set())),
            },
        }

    @app.post("/api/v1/cyberark/verify", tags=["CyberArk PAM"])
    def cyberark_verify(req: CyberArkVerifyRequest, request: Request) -> dict[str, Any]:
        """CyberArk CPM Verify verb: verify that vaulted password matches SmartWorker account."""
        _require_cyberark_or_admin(request)
        ok, msg = auth_store.cyberark_verify_user_password(req.username, req.password)
        if not ok:
            raise HTTPException(status_code=401, detail=msg)
        return {"verified": True, "username": req.username, "message": msg}

    @app.post("/api/v1/cyberark/rotate-password", tags=["CyberArk PAM"])
    def cyberark_rotate_password(req: CyberArkRotateRequest, request: Request) -> dict[str, Any]:
        """CyberArk CPM Change/Rotate verb: rotate SmartWorker account OR vaulted NetWorker/DD credentials live."""
        actor = _require_cyberark_or_admin(request)
        if req.target_type == "smartworker_user":
            if not req.username:
                raise HTTPException(status_code=400, detail="username is required for target_type='smartworker_user'")
            if req.current_password:
                ok, msg = auth_store.cyberark_verify_user_password(req.username, req.current_password)
                if not ok:
                    raise HTTPException(status_code=401, detail=f"Current password mismatch: {msg}")
            try:
                user = auth_store.set_user_password(
                    username=req.username,
                    new_password=req.new_password,
                    actor=actor.username,
                    actor_role="admin",
                    source="cyberark",
                    must_change_password=False,
                    unlock=True,
                    action_name="CYBERARK_CPM_ROTATE_USER",
                )
                return {"status": "rotated", "target_type": "smartworker_user", "user": user}
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        # Rotate vaulted NetWorker / Data Domain / generic service credential in encrypted SQLite vault
        skey = req.secret_key or f"{req.instance_id or manager.default_instance_id}:{req.target_type}"
        meta = auth_store.put_vault_secret(
            secret_key=skey,
            secret_value=req.new_password,
            category=req.target_type.replace("_credential", ""),
            instance_id=req.instance_id or manager.default_instance_id,
            username=req.username,
            rotated_by=actor.username,
            cyberark_safe=req.cyberark_safe,
            cyberark_object=req.cyberark_object,
            source="cyberark",
        )
        return {"status": "rotated", "target_type": req.target_type, "secret": meta}

    @app.post("/api/v1/cyberark/reconcile", tags=["CyberArk PAM"])
    def cyberark_reconcile(req: CyberArkReconcileRequest, request: Request) -> dict[str, Any]:
        """CyberArk CPM Reconcile verb: unlock & synchronize an out-of-sync SmartWorker account."""
        actor = _require_cyberark_or_admin(request)
        try:
            user = auth_store.set_user_password(
                username=req.username,
                new_password=req.new_password,
                actor=actor.username,
                actor_role="admin",
                source="cyberark",
                must_change_password=False,
                unlock=True,
                action_name="CYBERARK_CPM_RECONCILE",
            )
            return {"status": "reconciled", "user": user}
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/v1/cyberark/psm-connector", tags=["CyberArk PAM"])
    def cyberark_psm_connector_guide(request: Request) -> dict[str, Any]:
        """Return CyberArk PSM WebForm Dispatcher field IDs and CPM REST plugin endpoints."""
        _require_perm(request, "cyberark:manage")
        return {
            "psm_webform_dispatcher": {
                "logon_url": "/login",
                "username_selector": "login-username",
                "password_selector": "login-password",
                "submit_selector": "btn-login-submit",
                "webform_fields": [
                    "login-username>{Username}(searchby=id)",
                    "login-password>{Password}(searchby=id)",
                    "btn-login-submit>(Button)(searchby=id)",
                ],
            },
            "psm_token_launch": {
                "issue_endpoint": "POST /api/v1/cyberark/launch-token (Header: X-CyberArk-Token)",
                "launch_url_template": "/?cyberark_token=<launch_token>&instance=<instance_id>",
            },
            "cpm_rest_plugin_endpoints": {
                "verify": "POST /api/v1/cyberark/verify",
                "change_rotate": "POST /api/v1/cyberark/rotate-password",
                "reconcile": "POST /api/v1/cyberark/reconcile",
                "auth_header": "X-CyberArk-Token: <SMARTWORKER_CYBERARK_TOKEN>",
            },
        }

    # ---- Role-Gated Direct NetWorker & Data Domain CLI Wrapper ----

    @app.get("/api/v1/cli/commands", tags=["Direct CLI Wrapper"])
    def list_wrapped_cli_commands(request: Request) -> dict[str, Any]:
        principal = _require_perm(request, "cli:viewer")
        return {
            "role": principal.role,
            "commands": list_cli_commands_for_role(principal.role),
        }

    @app.post("/api/v1/instances/{instance_id}/cli/execute", tags=["Direct CLI Wrapper"])
    def execute_instance_cli(
        instance_id: str,
        req: CliExecuteRequest,
        request: Request,
    ) -> dict[str, Any]:
        principal = _require_perm(request, "cli:viewer")
        ctx = _resolve_instance(manager, instance_id)
        try:
            res = ctx.execute_cli_command(
                command_id=req.command_id,
                args=req.args,
                caller_role=principal.role,
                mock=req.mock,
            )
            auth_store.audit(
                principal.username,
                principal.role,
                f"CLI_EXEC:{req.command_id}",
                f"{instance_id}:{req.args[:120]}",
                "success" if res["ok"] else "failure",
                principal.source,
                f"exit={res['exit_code']}, ms={res['duration_ms']}",
            )
            return res
        except PermissionError as exc:
            auth_store.audit(
                principal.username,
                principal.role,
                f"CLI_DENIED:{req.command_id}",
                f"{instance_id}:{req.args[:120]}",
                "denied",
                principal.source,
                str(exc),
            )
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.post("/api/v1/cli/execute", tags=["Direct CLI Wrapper"])
    def execute_default_cli(
        req: CliExecuteRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return execute_instance_cli(_resolve_instance(manager, instance).instance_id, req, request)

    # ---- Fleet-Wide System & Observability Endpoints ----

    @app.get("/healthz", tags=["Self-Health & Observability"])
    def healthz() -> JSONResponse:
        """Fleet liveness probe. Returns HTTP 503 if ANY NetWorker instance is hung or unrecoverable."""
        code, body = manager.fleet_health()
        return JSONResponse(status_code=code, content=body)

    @app.get("/metrics", tags=["Self-Health & Observability"], response_class=PlainTextResponse)
    def prometheus_metrics() -> PlainTextResponse:
        """Prometheus exposition format metrics across all managed NetWorker instances."""
        return PlainTextResponse(
            content=manager.render_fleet_prometheus(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    # ---- Multi-Tenant Instance Management Endpoints ----

    @app.get("/api/v1/instances", tags=["Instances"])
    def list_instances(request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        return {
            "default_instance": manager.default_instance_id,
            "instances": [c.summary_dict() for c in manager.list_instances()],
        }

    @app.post("/api/v1/instances", tags=["Instances"], status_code=201)
    def create_instance(req: CreateInstanceRequest, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "instances:manage")
        try:
            ctx = manager.create_instance(
                instance_id=req.instance_id,
                display_name=req.display_name,
                mock=req.mock,
                mock_scenario=req.mock_scenario,
                networker_host=req.networker_host,
                networker_backend=req.networker_backend,
                data_domains=[d.model_dump() for d in req.data_domains],
                db_path=req.db_path,
                source_high_water_pct=req.source_high_water_pct,
                target_eligible_max_pct=req.target_eligible_max_pct,
                target_max_after_move_pct=req.target_max_after_move_pct,
            )
            auth_store.audit(actor.username, actor.role, "INSTANCE_CREATE", req.instance_id, "success", actor.source)
            return {"status": "created", "instance": ctx.summary_dict()}
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.delete("/api/v1/instances/{instance_id}", tags=["Instances"])
    def delete_instance(instance_id: str, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "instances:manage")
        try:
            manager.remove(instance_id)
            auth_store.audit(actor.username, actor.role, "INSTANCE_DELETE", instance_id, "success", actor.source)
            return {"status": "deleted", "instance_id": instance_id}
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/v1/runs/all", tags=["Runs"])
    def trigger_run_all_instances(req: TriggerRunRequest, request: Request) -> dict[str, Any]:
        """Execute a Dry-Run or Apply run across EVERY registered NetWorker instance."""
        _require_perm(request, "runs:apply" if req.apply else "runs:dry_run")
        results: dict[str, Any] = {}
        for ctx in manager.list_instances():
            try:
                results[ctx.instance_id] = ctx.execute_run(
                    apply=req.apply,
                    force=req.force,
                    mock=req.mock,
                    mock_scenario=req.mock_scenario,
                    overrides=req.overrides,
                    include_text_report=req.include_text_report,
                )
            except Exception as exc:
                results[ctx.instance_id] = {"error": str(exc), "instance_id": ctx.instance_id}
        return {
            "mode": "apply" if req.apply else "dry_run",
            "instances_executed": len(results),
            "results": results,
        }

    # ---- Instance-Scoped Endpoints ----

    @app.get("/api/v1/instances/{instance_id}/config", tags=["Instances"])
    def get_instance_config(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        return _resolve_instance(manager, instance_id).get_sanitized_config()

    @app.get("/api/v1/instances/{instance_id}/state", tags=["Instances"])
    def get_instance_state(
        instance_id: str, request: Request, limit: int = Query(default=20, ge=1, le=200)
    ) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        return _resolve_instance(manager, instance_id).get_state_snapshot(limit=limit)

    @app.post("/api/v1/instances/{instance_id}/runs", tags=["Instances"])
    def trigger_instance_run(instance_id: str, req: TriggerRunRequest, request: Request) -> dict[str, Any]:
        actor = _require_perm(request, "runs:apply" if req.apply else "runs:dry_run")
        ctx = _resolve_instance(manager, instance_id)
        try:
            res = ctx.execute_run(
                apply=req.apply,
                force=req.force,
                mock=req.mock,
                mock_scenario=req.mock_scenario,
                overrides=req.overrides,
                include_text_report=req.include_text_report,
            )
            if req.apply:
                auth_store.audit(actor.username, actor.role, "PIPELINE_APPLY", instance_id, "success", actor.source, f"run_id={res.get('run_id')}")
            return res
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.get("/api/v1/instances/{instance_id}/runs", tags=["Instances"])
    def list_instance_runs(
        instance_id: str, request: Request, limit: int = Query(default=20, ge=1, le=200)
    ) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        snap = _resolve_instance(manager, instance_id).get_state_snapshot(limit=limit)
        return {"instance_id": instance_id, "runs": snap["recent_runs"]}

    @app.get("/api/v1/instances/{instance_id}/runs/{run_id}", tags=["Instances"])
    def get_instance_run(instance_id: str, run_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        report = _resolve_instance(manager, instance_id).get_run_by_id(run_id)
        if report is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found on instance '{instance_id}'")
        return report

    @app.get("/api/v1/instances/{instance_id}/metrics", tags=["Instances"])
    def get_instance_metrics(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        ctx = _resolve_instance(manager, instance_id)
        data = ctx.metrics.snapshot_json()
        data["instance_id"] = ctx.instance_id
        return data

    @app.post("/api/v1/instances/{instance_id}/self-check", tags=["Instances"])
    def run_instance_self_check(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        return _resolve_instance(manager, instance_id).perform_self_check()

    @app.post("/api/v1/instances/{instance_id}/self-heal/reinit-db", tags=["Instances"])
    def reinit_instance_db(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "runs:apply")
        return _resolve_instance(manager, instance_id).force_reinit_db_and_resync()

    @app.post("/api/v1/instances/{instance_id}/mock/reset", tags=["Simulator"])
    def reset_instance_mock(
        instance_id: str, request: Request, scenario: str = Query(default="default")
    ) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        return _resolve_instance(manager, instance_id).reset_mock(scenario=scenario)

    @app.post("/api/v1/instances/{instance_id}/mock/corrupt-db", tags=["Simulator"])
    def corrupt_instance_mock_db(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "runs:apply")
        ctx = _resolve_instance(manager, instance_id)
        try:
            return ctx.simulate_db_corruption_mock_only()
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/v1/instances/{instance_id}/schedules/audit", tags=["Schedules"])
    def audit_instance_schedules(
        instance_id: str,
        request: Request,
        mock: bool | None = Query(default=None),
        min_full_backups_retained: int | None = Query(default=None, ge=1, le=12),
    ) -> dict[str, Any]:
        """Scan NetWorker schedules for overlapping conflicts, merge blueprints, and retention/coverage gaps."""
        _require_perm(request, "schedules:audit")
        return _resolve_instance(manager, instance_id).run_schedule_audit(
            mock=mock,
            min_full_backups_retained=min_full_backups_retained,
        )

    @app.post("/api/v1/instances/{instance_id}/schedules/orchestrate", tags=["Schedules"])
    def orchestrate_instance_schedules(
        instance_id: str,
        req: OrchestrateSchedulesRequest,
        request: Request,
    ) -> dict[str, Any]:
        """Single-click orchestration to apply a merge blueprint, fix a gap, or remediate all schedule issues."""
        actor = _require_perm(request, "schedules:orchestrate" if req.apply else "schedules:audit")
        ctx = _resolve_instance(manager, instance_id)
        try:
            res = ctx.orchestrate_schedule_changes(
                action=req.action,
                target_id=req.target_id,
                apply=req.apply,
                mock=req.mock,
            )
            if req.apply:
                auth_store.audit(
                    actor.username,
                    actor.role,
                    f"SCHEDULE_ORCHESTRATE:{req.action}",
                    f"{instance_id}:{req.target_id or 'all'}",
                    "success" if res["all_ok"] else "failure",
                    actor.source,
                    f"changes={res['changes_count']}, post_conflicts={res['post_audit']['conflicts_count']}, post_gaps={res['post_audit']['gaps_count']}",
                )
            return res
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/v1/instances/{instance_id}/onboarding/plan", tags=["Onboarding"])
    def plan_instance_onboarding(
        instance_id: str,
        req: OnboardingApiRequest,
        request: Request,
    ) -> dict[str, Any]:
        """Preview a smart, conflict-free, recovery-guaranteed onboarding plan from desired recovery days."""
        _require_perm(request, "onboarding:plan")
        return _resolve_instance(manager, instance_id).plan_or_provision_onboarding(
            req=req, apply=False, mock=req.mock
        )

    @app.post("/api/v1/instances/{instance_id}/onboarding/provision", tags=["Onboarding"])
    def provision_instance_onboarding(
        instance_id: str,
        req: OnboardingApiRequest,
        request: Request,
    ) -> dict[str, Any]:
        """1-click provision a new client with auto-computed >=2 full retention, conflict-free window & DD placement."""
        actor = _require_perm(request, "onboarding:provision")
        res = _resolve_instance(manager, instance_id).plan_or_provision_onboarding(
            req=req, apply=True, mock=req.mock
        )
        auth_store.audit(
            actor.username,
            actor.role,
            "ONBOARD_CLIENT",
            f"{instance_id}:{req.client}",
            "success" if res["change"]["ok"] else "failure",
            actor.source,
            f"requested={req.desired_recovery_days}d -> ret={res['plan']['effective_retention_days']}d on {res['plan']['selected_dd']}",
        )
        return res

    # ---- Genuine Backup Failure Email Alerting Endpoints ----

    @app.get("/api/v1/instances/{instance_id}/alerts/config", tags=["Email Alerts"])
    def get_instance_alert_config(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        ctx = _resolve_instance(manager, instance_id)
        return {"instance_id": instance_id, "alerts": ctx.get_sanitized_config()["alerts"]}

    @app.put("/api/v1/instances/{instance_id}/alerts/config", tags=["Email Alerts"])
    def update_instance_alert_config(
        instance_id: str, req: AlertConfigUpdateRequest, request: Request
    ) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        ctx = _resolve_instance(manager, instance_id)
        updated = ctx.update_alert_config(req.model_dump(exclude_none=True))
        auth_store.audit(
            actor.username,
            actor.role,
            "ALERTS_CONFIG_UPDATE",
            instance_id,
            "success",
            actor.source,
            f"enabled={updated['enabled']}, recipients={len(updated['to_addrs'])}",
        )
        return {"instance_id": instance_id, "alerts": updated}

    @app.post("/api/v1/instances/{instance_id}/alerts/send", tags=["Email Alerts"])
    def trigger_instance_alert(
        instance_id: str, req: TriggerAlertRequest, request: Request
    ) -> dict[str, Any]:
        """Preview (`dry_run=true`) or send a daily genuine-backup-failure email alert to schedule watchers."""
        actor = _require_perm(request, "dashboard:read" if req.dry_run else "schedules:orchestrate")
        ctx = _resolve_instance(manager, instance_id)
        vault_smtp_pwd = auth_store.get_vault_secret_plaintext(f"{instance_id}:smtp")
        res = ctx.evaluate_and_send_alert(
            dry_run=req.dry_run,
            force=req.force,
            to_addrs_override=req.to_addrs_override,
            mock=req.mock,
            smtp_password_override=vault_smtp_pwd,
        )
        if not req.dry_run:
            auth_store.audit(
                actor.username,
                actor.role,
                "ALERTS_SEND",
                instance_id,
                "success" if res["evaluation"]["send_ok"] else "failure",
                actor.source,
                res["evaluation"]["send_message"],
            )
        return res

    # ---- 14-Day Policy/Tenant Trends, 4-Quadrant Backup Verification, RFC 5424 Syslog & Polling ----

    @app.get("/api/v1/trends/tenants", tags=["Trends & Verification"])
    def get_fleet_tenant_trends(
        request: Request,
        days: int = Query(default=14, ge=1, le=90),
    ) -> dict[str, Any]:
        """2-week (14-day) tenant / backup schedule size dashboard across all managed NetWorker instances."""
        _require_perm(request, "dashboard:read")
        return manager.get_fleet_tenant_trends(days=days)

    @app.get("/api/v1/instances/{instance_id}/trends/policies", tags=["Trends & Verification"])
    def get_instance_policy_trends(
        instance_id: str,
        request: Request,
        days: int = Query(default=14, ge=1, le=90),
        mock: bool | None = Query(default=None),
    ) -> dict[str, Any]:
        """14-day policy backup size trend + 4-quadrant file-size/timestamp backup verification for one instance."""
        _require_perm(request, "dashboard:read")
        return _resolve_instance(manager, instance_id).get_policy_trends(days=days, mock=mock)

    @app.get("/api/v1/instances/{instance_id}/syslog/config", tags=["Syslog (RFC 5424)"])
    def get_instance_syslog_config(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        ctx = _resolve_instance(manager, instance_id)
        return {"instance_id": instance_id, "syslog": ctx.get_sanitized_config()["syslog"]}

    @app.put("/api/v1/instances/{instance_id}/syslog/config", tags=["Syslog (RFC 5424)"])
    def update_instance_syslog_config(
        instance_id: str, req: SyslogConfigUpdateRequest, request: Request
    ) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        ctx = _resolve_instance(manager, instance_id)
        updated = ctx.update_syslog_config(req.model_dump(exclude_none=True))
        auth_store.audit(
            actor.username,
            actor.role,
            "SYSLOG_CONFIG_UPDATE",
            instance_id,
            "success",
            actor.source,
            f"enabled={updated['enabled']}, target={updated['protocol']}://{updated['host']}:{updated['port']}",
        )
        return {"instance_id": instance_id, "syslog": updated}

    @app.post("/api/v1/instances/{instance_id}/syslog/test", tags=["Syslog (RFC 5424)"])
    def test_instance_syslog(
        instance_id: str, req: SyslogTestRequest, request: Request
    ) -> dict[str, Any]:
        actor = _require_perm(request, "dashboard:read" if req.dry_run else "users:manage")
        ctx = _resolve_instance(manager, instance_id)
        res = ctx.test_syslog(dry_run=req.dry_run, message=req.message, severity=req.severity)
        if not req.dry_run:
            auth_store.audit(
                actor.username,
                actor.role,
                "SYSLOG_TEST",
                instance_id,
                "success" if res["ok"] else "failure",
                actor.source,
                res["reason"],
            )
        return res

    @app.get("/api/v1/instances/{instance_id}/monitoring/config", tags=["Monitoring & Polling"])
    def get_instance_monitoring_config(instance_id: str, request: Request) -> dict[str, Any]:
        _require_perm(request, "dashboard:read")
        return _resolve_instance(manager, instance_id).get_monitoring_status()

    @app.put("/api/v1/instances/{instance_id}/monitoring/config", tags=["Monitoring & Polling"])
    def update_instance_monitoring_config(
        instance_id: str, req: MonitoringConfigUpdateRequest, request: Request
    ) -> dict[str, Any]:
        actor = _require_perm(request, "users:manage")
        ctx = _resolve_instance(manager, instance_id)
        updated = ctx.update_monitoring_config(req.model_dump(exclude_none=True))
        auth_store.audit(
            actor.username,
            actor.role,
            "MONITORING_CONFIG_UPDATE",
            instance_id,
            "success",
            actor.source,
            f"enabled={updated['config']['enabled']}, login_on_startup={updated['config']['login_on_startup']}, poll={updated['config']['poll_interval_minutes']}m",
        )
        return updated

    @app.post("/api/v1/instances/{instance_id}/monitoring/poll-now", tags=["Monitoring & Polling"])
    def poll_instance_monitoring_now(
        instance_id: str,
        request: Request,
        req: PollNowRequest | None = None,
    ) -> dict[str, Any]:
        """Verify NetWorker login and execute one read-only monitoring & file-verification poll immediately."""
        actor = _require_perm(request, "runs:dry_run")
        ctx = _resolve_instance(manager, instance_id)
        vault_smtp_pwd = auth_store.get_vault_secret_plaintext(f"{instance_id}:smtp")
        res = ctx.poll_monitoring_once(
            mock=req.mock if req else None,
            smtp_password_override=vault_smtp_pwd,
        )
        auth_store.audit(
            actor.username,
            actor.role,
            "MONITORING_POLL_NOW",
            instance_id,
            "success" if res["login_ok"] else "failure",
            actor.source,
            res["login_message"],
        )
        return res

    # ---- Backwards-Compatible Default-Instance Endpoints (optional `?instance=<id>`) ----

    @app.get("/api/v1/config", tags=["Configuration"])
    def get_config(request: Request, instance: str | None = Query(default=None)) -> dict[str, Any]:
        return get_instance_config(_resolve_instance(manager, instance).instance_id, request)

    @app.get("/api/v1/state", tags=["State"])
    def get_state(
        request: Request,
        limit: int = Query(default=20, ge=1, le=200),
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return get_instance_state(_resolve_instance(manager, instance).instance_id, request, limit=limit)

    @app.post("/api/v1/runs", tags=["Runs"])
    def trigger_run(
        req: TriggerRunRequest, request: Request, instance: str | None = Query(default=None)
    ) -> dict[str, Any]:
        return trigger_instance_run(_resolve_instance(manager, instance).instance_id, req, request)

    @app.get("/api/v1/runs", tags=["Runs"])
    def list_runs(
        request: Request,
        limit: int = Query(default=20, ge=1, le=200),
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return list_instance_runs(_resolve_instance(manager, instance).instance_id, request, limit=limit)

    @app.get("/api/v1/runs/{run_id}", tags=["Runs"])
    def get_run(
        run_id: str, request: Request, instance: str | None = Query(default=None)
    ) -> dict[str, Any]:
        return get_instance_run(_resolve_instance(manager, instance).instance_id, run_id, request)

    @app.get("/api/v1/schedules/audit", tags=["Schedules"])
    def audit_schedules_default(
        request: Request,
        instance: str | None = Query(default=None),
        mock: bool | None = Query(default=None),
        min_full_backups_retained: int | None = Query(default=None, ge=1, le=12),
    ) -> dict[str, Any]:
        return audit_instance_schedules(
            _resolve_instance(manager, instance).instance_id,
            request,
            mock=mock,
            min_full_backups_retained=min_full_backups_retained,
        )

    @app.post("/api/v1/schedules/orchestrate", tags=["Schedules"])
    def orchestrate_schedules_default(
        req: OrchestrateSchedulesRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return orchestrate_instance_schedules(_resolve_instance(manager, instance).instance_id, req, request)

    @app.post("/api/v1/onboarding/plan", tags=["Onboarding"])
    def plan_onboarding_default(
        req: OnboardingApiRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return plan_instance_onboarding(_resolve_instance(manager, instance).instance_id, req, request)

    @app.post("/api/v1/onboarding/provision", tags=["Onboarding"])
    def provision_onboarding_default(
        req: OnboardingApiRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return provision_instance_onboarding(_resolve_instance(manager, instance).instance_id, req, request)

    @app.get("/api/v1/alerts/config", tags=["Email Alerts"])
    def get_alert_config_default(
        request: Request, instance: str | None = Query(default=None)
    ) -> dict[str, Any]:
        return get_instance_alert_config(_resolve_instance(manager, instance).instance_id, request)

    @app.put("/api/v1/alerts/config", tags=["Email Alerts"])
    def update_alert_config_default(
        req: AlertConfigUpdateRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return update_instance_alert_config(_resolve_instance(manager, instance).instance_id, req, request)

    @app.post("/api/v1/alerts/send", tags=["Email Alerts"])
    def trigger_alert_default(
        req: TriggerAlertRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return trigger_instance_alert(_resolve_instance(manager, instance).instance_id, req, request)

    @app.get("/api/v1/metrics", tags=["Self-Health & Observability"])
    def json_metrics(request: Request, instance: str | None = Query(default=None)) -> dict[str, Any]:
        return get_instance_metrics(_resolve_instance(manager, instance).instance_id, request)

    @app.post("/api/v1/self-check", tags=["Self-Health & Observability"])
    def run_self_check(request: Request, instance: str | None = Query(default=None)) -> dict[str, Any]:
        return run_instance_self_check(_resolve_instance(manager, instance).instance_id, request)

    @app.post("/api/v1/self-heal/reinit-db", tags=["Self-Health & Observability"])
    def reinit_db(request: Request, instance: str | None = Query(default=None)) -> dict[str, Any]:
        return reinit_instance_db(_resolve_instance(manager, instance).instance_id, request)

    @app.post("/api/v1/mock/reset", tags=["Simulator"])
    def reset_mock(
        request: Request,
        scenario: str = Query(default="default"),
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return reset_instance_mock(_resolve_instance(manager, instance).instance_id, request, scenario=scenario)

    @app.get("/api/v1/trends/policies", tags=["Trends & Verification"])
    def get_policy_trends_default(
        request: Request,
        days: int = Query(default=14, ge=1, le=90),
        instance: str | None = Query(default=None),
        mock: bool | None = Query(default=None),
    ) -> dict[str, Any]:
        return get_instance_policy_trends(
            _resolve_instance(manager, instance).instance_id, request, days=days, mock=mock
        )

    @app.get("/api/v1/syslog/config", tags=["Syslog (RFC 5424)"])
    def get_syslog_config_default(
        request: Request, instance: str | None = Query(default=None)
    ) -> dict[str, Any]:
        return get_instance_syslog_config(_resolve_instance(manager, instance).instance_id, request)

    @app.put("/api/v1/syslog/config", tags=["Syslog (RFC 5424)"])
    def update_syslog_config_default(
        req: SyslogConfigUpdateRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return update_instance_syslog_config(_resolve_instance(manager, instance).instance_id, req, request)

    @app.post("/api/v1/syslog/test", tags=["Syslog (RFC 5424)"])
    def test_syslog_default(
        req: SyslogTestRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return test_instance_syslog(_resolve_instance(manager, instance).instance_id, req, request)

    @app.get("/api/v1/monitoring/config", tags=["Monitoring & Polling"])
    def get_monitoring_config_default(
        request: Request, instance: str | None = Query(default=None)
    ) -> dict[str, Any]:
        return get_instance_monitoring_config(_resolve_instance(manager, instance).instance_id, request)

    @app.put("/api/v1/monitoring/config", tags=["Monitoring & Polling"])
    def update_monitoring_config_default(
        req: MonitoringConfigUpdateRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return update_instance_monitoring_config(_resolve_instance(manager, instance).instance_id, req, request)

    @app.post("/api/v1/monitoring/poll-now", tags=["Monitoring & Polling"])
    def poll_monitoring_now_default(
        request: Request,
        req: PollNowRequest | None = None,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return poll_instance_monitoring_now(_resolve_instance(manager, instance).instance_id, request, req=req)

    # ---- Immutability (MTree Retention Lock), Compression Consistency & Stalled Cleanup Endpoints ----

    @app.get("/api/v1/instances/{instance_id}/immutability/audit", tags=["Immutability & Compression"])
    def get_instance_immutability_audit(
        instance_id: str,
        request: Request,
        mock: bool | None = Query(default=None),
    ) -> dict[str, Any]:
        """Audit MTree/saveset compression consistency (e.g., 1x vs 30x peers), DD MTree Retention Lock min/max vs NetWorker expiry, and stalled MTree cleanups."""
        _require_perm(request, "dashboard:read")
        return _resolve_instance(manager, instance_id).get_immutability_audit(mock=mock)

    @app.post("/api/v1/instances/{instance_id}/immutability/resolve", tags=["Immutability & Compression"])
    def resolve_instance_immutability(
        instance_id: str,
        req: ImmutabilityResolveRequest,
        request: Request,
    ) -> dict[str, Any]:
        """Dry-run preview (`apply=false`) or safely execute (`apply=true`) remediation for immutability mismatches & stalled MTree cleanups."""
        actor = _require_perm(request, "schedules:orchestrate" if req.apply else "dashboard:read")
        if not req.resolve_all and not req.finding_id:
            raise HTTPException(status_code=400, detail="Specify `finding_id` or `resolve_all=true`.")
        try:
            res = _resolve_instance(manager, instance_id).resolve_immutability(
                finding_id=req.finding_id,
                resolve_all=req.resolve_all,
                apply=req.apply,
                strategy_override=req.strategy_override,
                mock=req.mock,
            )
            if req.apply:
                auth_store.audit(
                    actor.username,
                    actor.role,
                    "IMMUTABILITY_RESOLVE",
                    f"{instance_id}:{req.finding_id or 'all'}",
                    "success" if res["all_ok"] else "failure",
                    actor.source,
                    f"resolved={res['resolved_count']}, strategy={req.strategy_override or 'default'}",
                )
            return res
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/v1/immutability/audit", tags=["Immutability & Compression"])
    def get_default_immutability_audit(
        request: Request,
        instance: str | None = Query(default=None),
        mock: bool | None = Query(default=None),
    ) -> dict[str, Any]:
        return get_instance_immutability_audit(_resolve_instance(manager, instance).instance_id, request, mock=mock)

    @app.post("/api/v1/immutability/resolve", tags=["Immutability & Compression"])
    def resolve_default_immutability(
        req: ImmutabilityResolveRequest,
        request: Request,
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return resolve_instance_immutability(_resolve_instance(manager, instance).instance_id, req, request)

    @app.post("/api/v1/mock/corrupt-db", tags=["Simulator"])
    def simulate_corrupt_db(request: Request, instance: str | None = Query(default=None)) -> dict[str, Any]:
        return corrupt_instance_mock_db(_resolve_instance(manager, instance).instance_id, request)

    return app


# Default ASGI entrypoint for `uvicorn smartworker.server.app:app`
app = create_app()
