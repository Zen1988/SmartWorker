"""Dell EMC Data Domain REST API adapter (DD Management Center / DDOS REST port 3009)."""

from __future__ import annotations

import json
import ssl
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any

from smartworker.adapters.base import AdapterError, DataDomainAdapter
from smartworker.config import DataDomainNodeConfig
from smartworker.models import DataDomainStatus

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
        )
