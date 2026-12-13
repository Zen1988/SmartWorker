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

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from smartworker import __version__
from smartworker.config import SmartWorkerConfig, load_config
from smartworker.instances import InstanceContext, InstanceManager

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
    mock: bool = Field(default=True, description="True to run this instance with its own mock simulator")
    mock_scenario: str = Field(default="default", description="'default' or 'readonly_storm'")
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
) -> FastAPI:
    """Factory creating the multi-tenant FastAPI application."""
    env_cfg = config_path if config_path is not None else os.environ.get("SMARTWORKER_CONFIG") or None
    if env_cfg and not Path(env_cfg).exists():
        env_cfg = None
    env_instances_dir = (
        instances_dir
        if instances_dir is not None
        else os.environ.get("SMARTWORKER_INSTANCES_DIR") or None
    )
    env_db = db_path if db_path is not None else os.environ.get("SMARTWORKER_DB") or None
    env_data_dir = (
        data_dir
        if data_dir is not None
        else os.environ.get("SMARTWORKER_DATA_DIR")
        or (str(Path(env_db).parent) if env_db and env_db != ":memory:" else "/tmp/smartworker_data")
    )

    if default_mock is None:
        raw_mock = os.environ.get(
            "SMARTWORKER_MOCK", "true" if (not env_cfg and not env_instances_dir) else "false"
        ).lower()
        default_mock = raw_mock in ("1", "true", "yes", "on")

    if multi_mock is None:
        raw_multi = os.environ.get("SMARTWORKER_MULTI_MOCK", "false").lower()
        multi_mock = raw_multi in ("1", "true", "yes", "on")

    manager = InstanceManager(
        data_dir=env_data_dir,
        self_check_interval_sec=self_check_interval_sec,
        max_run_duration_sec=max_run_duration_sec,
    )

    # 1. Load directory of per-instance TOML files if provided (`SMARTWORKER_INSTANCES_DIR`)
    loaded_from_dir = 0
    if env_instances_dir:
        loaded_from_dir = manager.load_instances_dir(env_instances_dir)

    # 2. Otherwise initialize either multi-mock demo fleet or single primary instance
    if loaded_from_dir == 0:
        if multi_mock and default_mock and not env_cfg:
            # Boot 2 isolated mock NetWorker instances (each with its own SQLite DB!)
            base1 = SmartWorkerConfig(
                db_path=str(Path(env_data_dir) / "instances" / "nw-prod-1" / "smartworker.db")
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
                db_path=str(Path(env_data_dir) / "instances" / "nw-prod-2" / "smartworker.db")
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
            cfg = load_config(env_cfg) if env_cfg else SmartWorkerConfig()
            if env_db:
                cfg.db_path = env_db
            primary_id = Path(env_cfg).stem if env_cfg else "nw-prod-1"
            manager.register(
                InstanceContext(
                    instance_id=primary_id,
                    display_name=f"NetWorker ({cfg.networker.host})" if env_cfg else "NetWorker Prod DC1",
                    base_config=cfg,
                    default_mock=default_mock,
                    mock_scenario="default",
                    config_path=env_cfg,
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
            "isolated per-instance SQLite DBs & configs, 3-tier capacity relief (stale cleanup, Cloud Tier offload, "
            "cross-DD steering), smart auto-retry, growth anomaly drill-down, read-only/zombie incident detection, "
            "self-health watchdog, SQLite corruption auto-recovery, and Prometheus /metrics."
        ),
    )
    app.state.manager = manager
    # Backwards-compatible alias pointing to the default InstanceContext
    app.state.ctx = manager.get()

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
    def list_instances() -> dict[str, Any]:
        return {
            "default_instance": manager.default_instance_id,
            "instances": [c.summary_dict() for c in manager.list_instances()],
        }

    @app.post("/api/v1/instances", tags=["Instances"], status_code=201)
    def create_instance(req: CreateInstanceRequest) -> dict[str, Any]:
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
            return {"status": "created", "instance": ctx.summary_dict()}
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.delete("/api/v1/instances/{instance_id}", tags=["Instances"])
    def delete_instance(instance_id: str) -> dict[str, Any]:
        try:
            manager.remove(instance_id)
            return {"status": "deleted", "instance_id": instance_id}
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/v1/runs/all", tags=["Runs"])
    def trigger_run_all_instances(req: TriggerRunRequest) -> dict[str, Any]:
        """Execute a Dry-Run or Apply run across EVERY registered NetWorker instance."""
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
    def get_instance_config(instance_id: str) -> dict[str, Any]:
        return _resolve_instance(manager, instance_id).get_sanitized_config()

    @app.get("/api/v1/instances/{instance_id}/state", tags=["Instances"])
    def get_instance_state(instance_id: str, limit: int = Query(default=20, ge=1, le=200)) -> dict[str, Any]:
        return _resolve_instance(manager, instance_id).get_state_snapshot(limit=limit)

    @app.post("/api/v1/instances/{instance_id}/runs", tags=["Instances"])
    def trigger_instance_run(instance_id: str, req: TriggerRunRequest) -> dict[str, Any]:
        ctx = _resolve_instance(manager, instance_id)
        try:
            return ctx.execute_run(
                apply=req.apply,
                force=req.force,
                mock=req.mock,
                mock_scenario=req.mock_scenario,
                overrides=req.overrides,
                include_text_report=req.include_text_report,
            )
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.get("/api/v1/instances/{instance_id}/runs", tags=["Instances"])
    def list_instance_runs(instance_id: str, limit: int = Query(default=20, ge=1, le=200)) -> dict[str, Any]:
        snap = _resolve_instance(manager, instance_id).get_state_snapshot(limit=limit)
        return {"instance_id": instance_id, "runs": snap["recent_runs"]}

    @app.get("/api/v1/instances/{instance_id}/runs/{run_id}", tags=["Instances"])
    def get_instance_run(instance_id: str, run_id: str) -> dict[str, Any]:
        report = _resolve_instance(manager, instance_id).get_run_by_id(run_id)
        if report is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found on instance '{instance_id}'")
        return report

    @app.get("/api/v1/instances/{instance_id}/metrics", tags=["Instances"])
    def get_instance_metrics(instance_id: str) -> dict[str, Any]:
        ctx = _resolve_instance(manager, instance_id)
        data = ctx.metrics.snapshot_json()
        data["instance_id"] = ctx.instance_id
        return data

    @app.post("/api/v1/instances/{instance_id}/self-check", tags=["Instances"])
    def run_instance_self_check(instance_id: str) -> dict[str, Any]:
        return _resolve_instance(manager, instance_id).perform_self_check()

    @app.post("/api/v1/instances/{instance_id}/self-heal/reinit-db", tags=["Instances"])
    def reinit_instance_db(instance_id: str) -> dict[str, Any]:
        return _resolve_instance(manager, instance_id).force_reinit_db_and_resync()

    @app.post("/api/v1/instances/{instance_id}/mock/reset", tags=["Simulator"])
    def reset_instance_mock(instance_id: str, scenario: str = Query(default="default")) -> dict[str, Any]:
        return _resolve_instance(manager, instance_id).reset_mock(scenario=scenario)

    @app.post("/api/v1/instances/{instance_id}/mock/corrupt-db", tags=["Simulator"])
    def corrupt_instance_mock_db(instance_id: str) -> dict[str, Any]:
        ctx = _resolve_instance(manager, instance_id)
        try:
            return ctx.simulate_db_corruption_mock_only()
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    # ---- Backwards-Compatible Default-Instance Endpoints (optional `?instance=<id>`) ----

    @app.get("/api/v1/config", tags=["Configuration"])
    def get_config(instance: str | None = Query(default=None)) -> dict[str, Any]:
        return _resolve_instance(manager, instance).get_sanitized_config()

    @app.get("/api/v1/state", tags=["State"])
    def get_state(
        limit: int = Query(default=20, ge=1, le=200),
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return _resolve_instance(manager, instance).get_state_snapshot(limit=limit)

    @app.post("/api/v1/runs", tags=["Runs"])
    def trigger_run(req: TriggerRunRequest, instance: str | None = Query(default=None)) -> dict[str, Any]:
        return trigger_instance_run(_resolve_instance(manager, instance).instance_id, req)

    @app.get("/api/v1/runs", tags=["Runs"])
    def list_runs(
        limit: int = Query(default=20, ge=1, le=200),
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        snap = _resolve_instance(manager, instance).get_state_snapshot(limit=limit)
        return {"instance_id": snap["instance_id"], "runs": snap["recent_runs"]}

    @app.get("/api/v1/runs/{run_id}", tags=["Runs"])
    def get_run(run_id: str, instance: str | None = Query(default=None)) -> dict[str, Any]:
        return get_instance_run(_resolve_instance(manager, instance).instance_id, run_id)

    @app.get("/api/v1/metrics", tags=["Self-Health & Observability"])
    def json_metrics(instance: str | None = Query(default=None)) -> dict[str, Any]:
        return get_instance_metrics(_resolve_instance(manager, instance).instance_id)

    @app.post("/api/v1/self-check", tags=["Self-Health & Observability"])
    def run_self_check(instance: str | None = Query(default=None)) -> dict[str, Any]:
        return _resolve_instance(manager, instance).perform_self_check()

    @app.post("/api/v1/self-heal/reinit-db", tags=["Self-Health & Observability"])
    def reinit_db(instance: str | None = Query(default=None)) -> dict[str, Any]:
        return _resolve_instance(manager, instance).force_reinit_db_and_resync()

    @app.post("/api/v1/mock/reset", tags=["Simulator"])
    def reset_mock(
        scenario: str = Query(default="default"),
        instance: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return _resolve_instance(manager, instance).reset_mock(scenario=scenario)

    @app.post("/api/v1/mock/corrupt-db", tags=["Simulator"])
    def simulate_corrupt_db(instance: str | None = Query(default=None)) -> dict[str, Any]:
        return corrupt_instance_mock_db(_resolve_instance(manager, instance).instance_id)

    return app


# Default ASGI entrypoint for `uvicorn smartworker.server.app:app`
app = create_app()
