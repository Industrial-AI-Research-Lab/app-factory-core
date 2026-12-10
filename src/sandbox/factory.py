import logging
import os
from typing import Any, Callable, Mapping, Optional

import httpx
from pymongo import WriteConcern

from .container_manager import ContainerManager
from .opensandbox.api import OpenSandboxAPI
from .opensandbox.config import OpenSandboxSettings
from .opensandbox.daemon import SandboxDaemon
from .opensandbox.manager import OpenSandboxContainerManager
from .opensandbox.move_claim import MOVE_CLAIMS_COLLECTION, MoveClaims
from .opensandbox.workspace import WORKSPACE_COMMANDS_COLLECTION

logger = logging.getLogger(__name__)

_NOT_CONFIGURED = OpenSandboxSettings(
    url="http://sandbox-not-configured.invalid",
    docker_host="tcp://sandbox-not-configured.invalid:2375",
)


def _warn_legacy_switch(value: str, effective: str) -> None:
    logger.warning(
        "[SANDBOX] CONTAINER_USE_ENABLED=%r is ignored; SANDBOX_ENABLED=%r is "
        "effective (defaults to 'true' when unset)",
        value,
        effective,
    )


def sandbox_enabled(
    env: Mapping[str, str] = os.environ,
    on_legacy_switch: Callable[[str, str], None] = _warn_legacy_switch,
) -> bool:
    """Unset ``SANDBOX_ENABLED`` is on; otherwise only ``true`` (case-insensitive) is on.
    Any ``CONTAINER_USE_ENABLED`` is ignored and reported with the effective new
    value through ``on_legacy_switch``."""
    effective = env.get("SANDBOX_ENABLED", "true")
    if "CONTAINER_USE_ENABLED" in env:
        on_legacy_switch(env["CONTAINER_USE_ENABLED"], effective)
    return effective.lower() == "true"


def build_container_manager(
    *,
    enabled: bool,
    env: Mapping[str, str] = os.environ,
    storage: Optional[Any] = None,
) -> ContainerManager:
    """OpenSandbox is the only provider. Raises ValueError for any other
    ``SANDBOX_PROVIDER`` and, while the sandbox is on, for incomplete settings, so a
    misconfigured stand fails at startup rather than on its first command.
    Without ``storage`` the manager refuses to move stopped sandboxes or run workspace
    commands (checkpoint, restore, or change listing). Each needs a database claim."""
    provider = (env.get("SANDBOX_PROVIDER") or "").strip().lower() or "opensandbox"
    if provider == "container_use":
        raise ValueError(
            "SANDBOX_PROVIDER='container_use' is not supported: the container-use "
            "provider was removed, OpenSandbox is the only one"
        )
    if provider != "opensandbox":
        raise ValueError(f"SANDBOX_PROVIDER={provider!r} is not opensandbox")
    settings = _settings(env, enabled)
    headers = {"OPEN-SANDBOX-API-KEY": settings.api_key} if settings.api_key else {}
    client = httpx.AsyncClient(
        base_url=f"{settings.url}/v1", headers=headers, timeout=30.0
    )
    claims = (
        MoveClaims(storage.db[MOVE_CLAIMS_COLLECTION]) if storage is not None else None
    )
    return OpenSandboxContainerManager(
        settings,
        OpenSandboxAPI(client),
        SandboxDaemon.at(settings.docker_host),
        claims,
        enabled=enabled,
        workspace_commands=(
            storage.db[WORKSPACE_COMMANDS_COLLECTION].with_options(
                write_concern=WriteConcern(w="majority")
            )
            if storage is not None
            else None
        ),
        runs=storage.db.runs if storage is not None else None,
    )


def _settings(env: Mapping[str, str], enabled: bool) -> OpenSandboxSettings:
    try:
        return OpenSandboxSettings.from_env(env)
    except ValueError as exc:
        if enabled:
            raise
        logger.warning(
            "[SANDBOX] enabled=false — the sandbox stays off and OpenSandbox is not "
            "configured (%s)",
            exc,
        )
        return _NOT_CONFIGURED
