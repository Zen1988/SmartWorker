"""Dell EMC Data Domain REST API adapter (DD Management Center / DDOS REST port 3009)."""

from __future__ import annotations

import json
import ssl
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any

from smartworker.adapters.base import AdapterError, DataDomainAdapter
from smartworker.config import DataDomainNodeConfig
from smartworker.models import DataDomainStatus, MTreeTelemetry

BYTES_PER_GIB = 1024.0 ** 3


class DataDomainRestAdapter(DataDomainAdapter):
    """Queries Data Domain Active Tier capacity, cleanable space, clean state, and MTrees via REST."""

    backend_name = "rest"

    def __init__(self, cfg: DataDomainNodeConfig, password: str) -> None:
        self.cfg = cfg
        self.password = password
        self.base_url = f"https://{cfg.host}:{cfg.rest_port}"
        self._ssl_ctx = ssl.create_default_context()
        if not cfg.verify_ssl:
            self._ssl_ctx.check_hostname = False
            self._ssl_ctx.verify_mode = ssl.CERT_NONE

    def _authenticate(self) -> str:
        url = f"{self.base_url}/rest/v1.0/auth"
        body = json.dumps({"username": self.cfg.username, "password": self.password}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.timeout_sec, context=self._ssl_ctx) as resp:
                token = resp.headers.get("X-DD-AUTH-TOKEN")
                if not token:
                    raise AdapterError("Data Domain REST auth response missing X-DD-AUTH-TOKEN")
                return token
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError) as exc:
            raise AdapterError(f"Data Domain REST auth failed for {self.cfg.name}: {exc}") from exc

    def _get(self, path: str, token: str) -> dict[str, Any]:
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            headers={"X-DD-AUTH-TOKEN": token, "Accept": "application/json"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.timeout_sec, context=self._ssl_ctx) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return json.loads(raw) if raw.strip() else {}
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            raise AdapterError(f"Data Domain REST GET {path} failed for {self.cfg.name}: {exc}") from exc

    def _put(self, path: str, token: str, payload: dict[str, Any]) -> dict[str, Any]:
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "X-DD-AUTH-TOKEN": token,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="PUT",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.timeout_sec, context=self._ssl_ctx) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return json.loads(raw) if raw.strip() else {}
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            raise AdapterError(f"Data Domain REST PUT {path} failed for {self.cfg.name}: {exc}") from exc

    @staticmethod
    def _encode_mtree_id(mtree_path: str) -> str:
        return urllib.parse.quote(mtree_path, safe="")

    def list_mtree_telemetry(self) -> list[MTreeTelemetry]:
        token = self._authenticate()
        mtrees_raw = self._get("/rest/v2.0/dd-systems/0/mtrees", token)
        telemetry: list[MTreeTelemetry] = []
        for item in mtrees_raw.get("mtree", []) or []:
            name = str(item.get("name", ""))
            if not name:
                continue
            pre_bytes = float((item.get("logical_capacity") or {}).get("used", 0.0) or 0.0)
            post_bytes = float((item.get("physical_capacity") or {}).get("used", 0.0) or 0.0)
            pre_gib = pre_bytes / BYTES_PER_GIB
            post_gib = post_bytes / BYTES_PER_GIB
            rl_mode_raw = str(item.get("rl_mode", item.get("retention_lock_mode", "disabled"))).lower()
            if "compliance" in rl_mode_raw:
                rl_mode = "compliance"
            elif "governance" in rl_mode_raw:
                rl_mode = "governance"
            else:
                rl_mode = "disabled"
            rl_enabled = bool(item.get("rl_enabled", rl_mode != "disabled"))
            min_sec = item.get("rl_min_retention_period") or item.get("min_retention_period_seconds")
            max_sec = item.get("rl_max_retention_period") or item.get("max_retention_period_seconds")
            def_sec = item.get("rl_auto_retention_period") or item.get("default_retention_period_seconds")
            telemetry.append(
                MTreeTelemetry(
                    dd_name=self.cfg.name,
                    mtree_path=name,
                    pre_comp_gib=pre_gib,
                    post_comp_gib=post_gib,
                    total_comp_ratio=(pre_gib / post_gib) if (pre_gib > 0 and post_gib > 0) else None,
                    retention_lock_enabled=rl_enabled,
                    retention_lock_mode=rl_mode,
                    min_retention_days=(float(min_sec) / 86400.0) if min_sec is not None else None,
                    max_retention_days=(float(max_sec) / 86400.0) if max_sec is not None else None,
                    dd_default_retention_days=(float(def_sec) / 86400.0) if def_sec is not None else None,
                    automatic_retention_lock=bool(item.get("rl_auto_lock_enabled", False)),
                )
            )
        return telemetry

    def get_status(self) -> DataDomainStatus:
        token = self._authenticate()
        fs = self._get("/rest/v1.0/dd-systems/0/file-systems", token)
        tier = fs.get("physical_capacity", {}) or fs
        total_bytes = float(tier.get("total", 0.0) or 0.0)
        used_bytes = float(tier.get("used", 0.0) or 0.0)
        cleanable_bytes = float(fs.get("cleanable_size", 0.0) or 0.0)
        fs_status = str(fs.get("fs_status", "healthy")).lower()
        status = "healthy" if fs_status in ("healthy", "enabled", "running", "ok") else fs_status

        last_clean_at: datetime | None = None
        clean_running = False
        try:
            clean = self._get("/rest/v1.0/dd-systems/0/file-systems/clean", token)
            clean_running = str(clean.get("status", "")).lower() in ("running", "in_progress")
            epoch = clean.get("last_clean_end_epoch") or clean.get("last_end_epoch")
            if epoch:
                last_clean_at = datetime.fromtimestamp(int(epoch), tz=timezone.utc)
        except AdapterError:
            pass

        mtree_usage: dict[str, float] = {}
        try:
            mtrees = self._get("/rest/v2.0/dd-systems/0/mtrees", token)
            for item in mtrees.get("mtree", []) or []:
                name = str(item.get("name", ""))
                pre_comp = float(item.get("logical_capacity", {}).get("used", 0.0) or 0.0)
                if name:
                    mtree_usage[name] = pre_comp / BYTES_PER_GIB
        except AdapterError:
            pass

        # Optional DD Cloud Tier & data-movement telemetry
        cloud_enabled = False
        cloud_total_gib = 0.0
        cloud_used_gib = 0.0
        cloud_unit_name: str | None = None
        dm_running = False
        cloud_tier = fs.get("cloud_capacity") or {}
        if cloud_tier and float(cloud_tier.get("total", 0.0) or 0.0) > 0:
            cloud_enabled = True
            cloud_total_gib = float(cloud_tier.get("total", 0.0)) / BYTES_PER_GIB
            cloud_used_gib = float(cloud_tier.get("used", 0.0) or 0.0) / BYTES_PER_GIB
            cloud_unit_name = str(cloud_tier.get("unit_name", f"{self.cfg.name}-cloud"))
        try:
            dm = self._get("/rest/v1.0/dd-systems/0/data-movement", token)
            dm_running = str(dm.get("state", dm.get("status", ""))).lower() in ("running", "in_progress")
        except AdapterError:
            pass

        return DataDomainStatus(
            name=self.cfg.name,
            total_gib=total_bytes / BYTES_PER_GIB,
            used_gib=used_bytes / BYTES_PER_GIB,
            cleanable_gib=cleanable_bytes / BYTES_PER_GIB,
            status=status,
            last_clean_at=last_clean_at,
            clean_running=clean_running,
            mtree_usage_gib=mtree_usage,
            source_backend="rest",
            cloud_tier_enabled=cloud_enabled,
            cloud_total_gib=cloud_total_gib,
            cloud_used_gib=cloud_used_gib,
            cloud_unit_name=cloud_unit_name,
            data_movement_running=dm_running,
        )

    def start_filesys_clean(self) -> tuple[bool, str]:
        token = self._authenticate()
        self._put("/rest/v1.0/dd-systems/0/file-systems/clean", token, {"operation": "start"})
        return True, f"DD REST filesys clean started on {self.cfg.name}"

    def start_data_movement(self, mtrees: list[str] | None = None) -> tuple[bool, str]:
        token = self._authenticate()
        body: dict[str, Any] = {"operation": "start"}
        if mtrees:
            body["mtrees"] = mtrees
        self._put("/rest/v1.0/dd-systems/0/data-movement", token, body)
        return True, f"DD REST data-movement started on {self.cfg.name}"

    def set_mtree_retention_lock_bounds(
        self,
        mtree_path: str,
        min_days: int | None = None,
        max_days: int | None = None,
    ) -> tuple[bool, str]:
        token = self._authenticate()
        payload: dict[str, Any] = {"retention_lock_modify": {}}
        if min_days is not None:
            payload["retention_lock_modify"]["min_retention_period"] = int(min_days) * 86400
        if max_days is not None:
            payload["retention_lock_modify"]["max_retention_period"] = int(max_days) * 86400
        mid = self._encode_mtree_id(mtree_path)
        self._put(f"/rest/v2.0/dd-systems/0/mtrees/{mid}", token, payload)
        return True, f"DD REST updated retention-lock bounds on {self.cfg.name}:{mtree_path}"

    def revert_governance_retention_lock(
        self,
        mtree_path: str,
        paths: list[str] | None = None,
    ) -> tuple[bool, str]:
        token = self._authenticate()
        mid = self._encode_mtree_id(mtree_path)
        payload: dict[str, Any] = {"operation": "revert", "paths": paths or [mtree_path]}
        self._put(f"/rest/v2.0/dd-systems/0/mtrees/{mid}/retention-lock", token, payload)
        return True, f"DD REST reverted Governance retention-lock on {self.cfg.name}:{mtree_path}"

    def expire_mtree_snapshots(
        self,
        mtree_path: str,
        snapshot_names: list[str],
    ) -> tuple[bool, str]:
        token = self._authenticate()
        for snap in snapshot_names:
            sid = self._encode_mtree_id(snap)
            self._put(
                f"/rest/v1.0/dd-systems/0/snapshots/{sid}",
                token,
                {"operation": "expire", "mtree_name": mtree_path},
            )
        return True, f"DD REST expired {len(snapshot_names)} snapshot(s) on {self.cfg.name}:{mtree_path}"
