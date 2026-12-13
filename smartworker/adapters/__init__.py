"""Adapter factory supporting REST, CLI/SSH, auto-fallback, and mock backends."""

from __future__ import annotations

from smartworker.adapters.base import (
    DataDomainAdapter,
    FallbackDataDomainAdapter,
    FallbackNetWorkerAdapter,
    NetWorkerAdapter,
)
from smartworker.adapters.datadomain_rest import DataDomainRestAdapter
from smartworker.adapters.datadomain_ssh import DataDomainSshAdapter
from smartworker.adapters.mock import (
    MockDataDomainAdapter,
    MockEnvironment,
    MockNetWorkerAdapter,
)
from smartworker.adapters.networker_cli import NetWorkerCliAdapter
from smartworker.adapters.networker_rest import NetWorkerRestAdapter
from smartworker.config import SmartWorkerConfig


def build_adapters(
    cfg: SmartWorkerConfig,
    mock: bool = False,
    mock_env: MockEnvironment | None = None,
) -> tuple[NetWorkerAdapter, list[DataDomainAdapter]]:
    """Build configured NetWorker and Data Domain adapters."""
    if mock or cfg.networker.backend == "mock":
        env = mock_env or MockEnvironment()
        nw_adapter: NetWorkerAdapter = MockNetWorkerAdapter(env)
        dd_adapters: list[DataDomainAdapter] = [
            MockDataDomainAdapter(env, name) for name in env.data_domains
        ]
        # Ensure pool map exists in mock mode
        if "dd01" not in cfg.steering.pool_map_by_dd:
            cfg.steering.pool_map_by_dd["dd01"] = "DD01_Backup_Pool"
        if "dd02" not in cfg.steering.pool_map_by_dd:
            cfg.steering.pool_map_by_dd["dd02"] = "DD02_Backup_Pool"
        return nw_adapter, dd_adapters

    nw_password = cfg.resolve_password(cfg.networker.password_env)
    nw_backend = cfg.networker.backend.lower()
    if nw_backend == "rest":
        nw_adapter = NetWorkerRestAdapter(cfg.networker, nw_password)
    elif nw_backend == "cli":
        nw_adapter = NetWorkerCliAdapter(cfg.networker)
    else:
        nw_adapter = FallbackNetWorkerAdapter(
            primary=NetWorkerRestAdapter(cfg.networker, nw_password),
            secondary=NetWorkerCliAdapter(cfg.networker),
        )

    dd_adapters = []
    for node in cfg.data_domains:
        dd_pw = cfg.resolve_password(node.password_env)
        b = node.backend.lower()
        if b == "rest":
            dd_adapters.append(DataDomainRestAdapter(node, dd_pw))
        elif b == "ssh":
            dd_adapters.append(DataDomainSshAdapter(node))
        else:
            dd_adapters.append(
                FallbackDataDomainAdapter(
                    primary=DataDomainRestAdapter(node, dd_pw),
                    secondary=DataDomainSshAdapter(node),
                )
            )
    return nw_adapter, dd_adapters
