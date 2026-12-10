"""External MCP container orchestration and lifecycle manager."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import socket
import sys
import tempfile
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional
from urllib.parse import urlparse

import httpx

from sandbox.host_cli import run_host_cli
from tools.mcp_tool_ids import mcp_server_id_docker_form
from tools.mcp_zip_build_policy import is_ephemeral_mcp_server_id
from tools.external_mcp import (
    ExternalMCPClient,
    ExternalMCPConfig,
    docker_mcp_cgroup_parent,
)

logger = logging.getLogger(__name__)


class DurablePreserveError(RuntimeError):
    """Refused to replace an existing durable MCP container; finally must not docker rm."""


_MCP_CONTAINER_LABEL = "AppFactory.external_mcp=true"
_DOCKER_LIST_ATTEMPTS = 3
_DOCKER_LIST_RETRY_DELAY_S = 0.5
# A stopped container's port lives only in its creation-time bindings: `docker ps` and
# `docker port` show the ports of running containers only.
_PORT_BINDINGS_FORMAT = (
    "{{.Name}}{{range .HostConfig.PortBindings}}{{range .}} {{.HostPort}}{{end}}{{end}}"
)


@dataclass
class ExternalMCPServerRuntime:
    """Runtime state for one external MCP server instance."""

    project_id: str
    server_id: str
    tenant_id: str
    image: str
    container_name: str
    host_port: int
    container_port: int
    endpoint: str
    mode: str
    client: ExternalMCPClient
    last_used_ts: float
    # None: use manager default; -1.0: never evict from idle sweeper; >=0: seconds
    idle_timeout_seconds: Optional[float] = None
    runtime_scope: str = "project"
    on_project_complete: str = "remove"  # remove | stop_only
    # True: omit docker --rm so the container can be stopped and later docker start
    durable: bool = False
    # One-shot: tools from ensure_server handshake; discover_tools consumes then clears.
    handshake_tools: Optional[List[Any]] = None
    # Docker image Id at ensure time — detects same-tag rebuilds that reuse a stale container.
    image_id: Optional[str] = None


class ExternalMCPServerManager:
    """Manage external MCP server containers with idle-timeout teardown."""

    def __init__(
        self,
        *,
        docker_binary: str = "docker",
        mcp_path: str = "/mcp",
        idle_timeout_seconds: int = 600,
        sweep_interval_seconds: int = 30,
        host_port_start: int = 39000,
        storage: Optional[Any] = None,
    ):
        self.docker_binary = docker_binary
        self.mcp_path = mcp_path
        self.idle_timeout_seconds = idle_timeout_seconds
        self.sweep_interval_seconds = sweep_interval_seconds
        self.host_port_start = host_port_start
        self.storage = storage
        self._servers: Dict[str, ExternalMCPServerRuntime] = {}
        self._key_locks_meta = asyncio.Lock()
        self._key_locks: Dict[str, asyncio.Lock] = {}
        self._sweeper_task: Optional[asyncio.Task] = None
        # Claimed host ports until docker binds / cleanup — avoids TOCTOU with concurrent ensure.
        self._port_alloc_lock = asyncio.Lock()
        self._reserved_ports: set[int] = set()
        self._port_by_container: Dict[str, int] = {}
        # Refreshed from Docker each time a runtime needs a port: a stopped durable container
        # doesn't listen, and a restarted backend has no memory of the containers it started.
        self._ports_in_docker: set[int] = set()

    async def _server_key_lock(self, key: str) -> asyncio.Lock:
        """Serialize ensure/stop for one (project, tenant, server) without blocking other keys."""
        async with self._key_locks_meta:
            lk = self._key_locks.get(key)
            if lk is None:
                lk = asyncio.Lock()
                self._key_locks[key] = lk
            return lk

    @asynccontextmanager
    async def probe_session(
        self, *, project_id: str, tenant_id: str, server_id: str
    ) -> AsyncIterator[None]:
        """Serialize ensure/discover/call so a concurrent probe cannot swap the runtime under this key."""
        key = self._key(project_id, tenant_id, server_id)
        lk = await self._server_key_lock(key)
        async with lk:
            yield

    async def resolve_image_id(self, image: str) -> Optional[str]:
        # None only on Docker not-found; inspect flake/unknown refuses durable reuse.
        ref = str(image or "").strip()
        if not ref:
            return None
        res = await run_host_cli(
            [self.docker_binary, "inspect", "--format", "{{.Id}}", ref],
            timeout=15,
        )
        if int(res.get("exit_code", 1)) == 0:
            digest = (res.get("stdout") or "").strip()
            if digest:
                return digest
        elif self._docker_reports_container_missing(res):
            return None
        detail = (res.get("stderr") or res.get("stdout") or "").strip()[:300]
        exit_code = int(res.get("exit_code", 1))
        raise self._durable_preserve_error(
            ref,
            f"digest could not be verified ({detail or f'exit={exit_code}'})",
        )

    async def resolve_container_image_id(self, container_name: str) -> Optional[str]:
        # None only on Docker not-found; inspect flake/unknown refuses durable reuse.
        name = str(container_name or "").strip()
        if not name:
            return None
        res = await run_host_cli(
            [self.docker_binary, "inspect", "--format", "{{.Image}}", name],
            timeout=15,
        )
        if int(res.get("exit_code", 1)) == 0:
            digest = (res.get("stdout") or "").strip()
            if digest:
                return digest
        elif self._docker_reports_container_missing(res):
            return None
        detail = (res.get("stderr") or res.get("stdout") or "").strip()[:300]
        exit_code = int(res.get("exit_code", 1))
        raise self._durable_preserve_error(
            name,
            f"digest could not be verified ({detail or f'exit={exit_code}'})",
        )

    @staticmethod
    def _runtime_config_matches(
        existing: ExternalMCPServerRuntime,
        *,
        image: str,
        mode: str,
        container_port: int,
        endpoint_path: str,
    ) -> bool:
        if str(existing.image) != str(image):
            return False
        if str(existing.mode) != str(mode):
            return False
        if int(existing.container_port) != int(container_port):
            return False
        endpoint = str(getattr(existing, "endpoint", "") or "")
        return urlparse(endpoint).path == endpoint_path

    async def _runtime_digest_mismatch(
        self, existing: ExternalMCPServerRuntime, image: str
    ) -> bool:
        """True only when both digests are known and differ."""
        want = await self.resolve_image_id(image)
        have = existing.image_id
        if have is None:
            have = await self.resolve_container_image_id(existing.container_name)
            if have:
                existing.image_id = have
        return bool(want and have and want != have)

    async def _existing_runtime_matches(
        self,
        existing: ExternalMCPServerRuntime,
        *,
        image: str,
        mode: str,
        container_port: int,
        endpoint_path: str,
    ) -> bool:
        if not self._runtime_config_matches(
            existing,
            image=image,
            mode=mode,
            container_port=container_port,
            endpoint_path=endpoint_path,
        ):
            return False
        if await self._runtime_digest_mismatch(existing, image):
            return False
        return True

    @staticmethod
    def _durable_preserve_error(container_name: str, detail: str) -> DurablePreserveError:
        return DurablePreserveError(
            f"Durable external MCP container {container_name} {detail}; refusing "
            "recreate to avoid data loss. Stop with reason config (or remove the "
            "container) if the new runtime is intended."
        )

    @staticmethod
    def _durable_digest_mismatch_error(
        container_name: str, image: str, want: str, have: str
    ) -> RuntimeError:
        return ExternalMCPServerManager._durable_preserve_error(
            container_name,
            f"was built from image digest {have}, but {image!r} now resolves to {want}",
        )

    @staticmethod
    def _docker_run_recoverable_stderr(stderr: str) -> bool:
        s = (stderr or "").lower()
        return any(
            needle in s
            for needle in (
                "port is already allocated",
                "address already in use",
                "bind for 0.0.0.0",
                "name is already in use",
                "is already in use by container",
            )
        )

    @staticmethod
    def _skip_http_warmup() -> bool:
        """Skip polling in pytest (fake docker run, no real HTTP listener)."""
        return os.environ.get("AppFactory_MCP_SKIP_HTTP_WARMUP", "").strip().lower() in (
            "1",
            "true",
            "yes",
        )

    async def _wait_for_http_endpoint_ready(
        self,
        endpoint: str,
        *,
        timeout_seconds: float,
    ) -> None:
        """Poll until the container serves HTTP (e.g. Context7 GET /ping)."""
        if self._skip_http_warmup():
            return
        ep = (endpoint or "").rstrip("/")
        origin = ep.rsplit("/mcp", 1)[0] if ep.endswith("/mcp") else ep
        urls = [f"{origin}/ping", ep]
        timeout_s = max(0.1, float(timeout_seconds))
        deadline = time.time() + timeout_s
        last_err = ""
        http_timeout = min(4.0, max(0.25, timeout_s))
        async with httpx.AsyncClient(timeout=httpx.Timeout(http_timeout)) as http:
            while time.time() < deadline:
                for url in urls:
                    try:
                        resp = await http.get(url)
                        if resp.status_code < 500:
                            logger.info(
                                "[EXTERNAL_MCP] [WARMUP] ready url=%s status=%s",
                                url,
                                resp.status_code,
                            )
                            return
                    except Exception as exc:
                        last_err = str(exc)[:240]
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                await asyncio.sleep(min(2.0, remaining))
        raise RuntimeError(
            f"MCP HTTP endpoint not ready within {int(timeout_seconds)}s ({last_err})"
        )

    async def _wait_for_server_before_handshake(
        self, endpoint: str, mode: str, startup_timeout_seconds: float
    ) -> None:
        run_mode = (mode or "http").strip().lower()
        if run_mode not in ("http", "streamable-http"):
            return
        warmup_s = max(1.0, float(startup_timeout_seconds))
        try:
            await self._wait_for_http_endpoint_ready(endpoint, timeout_seconds=warmup_s)
        except Exception as warmup_exc:
            logger.warning(
                "[EXTERNAL_MCP] [WARMUP] endpoint=%s mode=%s not ready before handshake: %s",
                endpoint,
                run_mode,
                warmup_exc,
            )

    async def ensure_server(
        self,
        *,
        project_id: str,
        server_id: str,
        tenant_id: str,
        image: str,
        container_port: int = 8080,
        endpoint_path: Optional[str] = None,
        startup_timeout_seconds: int = 30,
        mode: str = "http",
        docker_env_vars: Optional[Dict[str, str]] = None,
        docker_cmd_args: Optional[list[str]] = None,
        idle_timeout_seconds: Optional[float] = None,
        runtime_scope: str = "project",
        on_project_complete: str = "remove",
        lock_held: bool = False,
    ) -> ExternalMCPClient:
        """Ensure external MCP container exists and return connected client."""
        key = self._key(project_id, tenant_id, server_id)
        idle_f: Optional[float] = None
        if idle_timeout_seconds is not None:
            try:
                idle_f = float(idle_timeout_seconds)
            except (TypeError, ValueError):
                idle_f = None
        opc = (on_project_complete or "remove").strip().lower()
        on_pc = "stop_only" if opc in ("stop_only", "stop", "soft") else "remove"
        durable = (idle_f is not None and idle_f < 0) or (on_pc == "stop_only")
        path = endpoint_path or self.mcp_path

        logger.info(
            "[EXTERNAL_MCP] [ENSURE] key=%s image=%s scope=%s durable=%s idle_s=%s on_project_complete=%s",
            key,
            image,
            runtime_scope,
            durable,
            idle_f if idle_f is not None else idle_timeout_seconds,
            on_pc,
        )

        async def _run() -> ExternalMCPClient:
            return await self._ensure_server_body(
                key=key,
                project_id=project_id,
                server_id=server_id,
                tenant_id=tenant_id,
                image=image,
                container_port=container_port,
                endpoint_path=path,
                startup_timeout_seconds=startup_timeout_seconds,
                mode=mode,
                docker_env_vars=docker_env_vars,
                docker_cmd_args=docker_cmd_args,
                idle_timeout_seconds=idle_timeout_seconds,
                idle_f=idle_f,
                runtime_scope=runtime_scope,
                on_pc=on_pc,
                durable=durable,
            )

        if lock_held:
            return await _run()
        _lk = await self._server_key_lock(key)
        async with _lk:
            return await _run()

    async def _ensure_server_body(
        self,
        *,
        key: str,
        project_id: str,
        server_id: str,
        tenant_id: str,
        image: str,
        container_port: int,
        endpoint_path: str,
        startup_timeout_seconds: int,
        mode: str,
        docker_env_vars: Optional[Dict[str, str]],
        docker_cmd_args: Optional[list[str]],
        idle_timeout_seconds: Optional[float],
        idle_f: Optional[float],
        runtime_scope: str,
        on_pc: str,
        durable: bool,
    ) -> ExternalMCPClient:
        existing = self._servers.get(key)
        if existing:
            config_ok = self._runtime_config_matches(
                existing,
                image=image,
                mode=mode,
                container_port=container_port,
                endpoint_path=endpoint_path,
            )
            digest_mismatch = False
            if config_ok:
                digest_mismatch = await self._runtime_digest_mismatch(existing, image)
            if config_ok and not digest_mismatch:
                existing.last_used_ts = time.time()
                logger.info(
                    "[EXTERNAL_MCP] [ENSURE] key=%s — reuse container=%s endpoint=%s",
                    key,
                    existing.container_name,
                    existing.endpoint,
                )
                return existing.client
            # Preserve by the runtime already running, not by this request's flags.
            if existing.durable:
                if config_ok and digest_mismatch:
                    want = await self.resolve_image_id(image)
                    have = existing.image_id or ""
                    logger.error(
                        "[EXTERNAL_MCP] [ENSURE] key=%s container=%s — durable image "
                        "digest mismatch want=%s have=%s; refusing recreate",
                        key,
                        existing.container_name,
                        want,
                        have,
                    )
                    raise self._durable_digest_mismatch_error(
                        existing.container_name, image, str(want), str(have)
                    )
                logger.error(
                    "[EXTERNAL_MCP] [ENSURE] key=%s container=%s — durable config "
                    "mismatch; refusing recreate",
                    key,
                    existing.container_name,
                )
                raise self._durable_preserve_error(
                    existing.container_name,
                    "does not match the requested image/mode/port/path",
                )
            logger.info(
                "[EXTERNAL_MCP] [ENSURE] key=%s — config/image mismatch, recreating",
                key,
            )
            await self.stop_server(
                project_id=project_id,
                tenant_id=tenant_id,
                server_id=server_id,
                stop_reason="config",
                lock_held=True,
            )

        container_name = self._container_name(project_id, tenant_id, server_id)
        cgroup_parent = docker_mcp_cgroup_parent()
        image_id = await self.resolve_image_id(image)
        isolated_durable = durable and bool(cgroup_parent)
        start_target = container_name
        if isolated_durable:
            start_target = await self._find_durable_container(
                container_name, cgroup_parent
            )
        client: Optional[ExternalMCPClient] = None
        run_res: Optional[Dict[str, Any]] = None
        # Snapshot before claim/start so finally can fail-closed keep a pre-existing
        # stop-only reservation without treating a brand-new free-port claim as durable.
        prior_port_reservation = self._port_by_container.get(container_name)
        saw_container = False
        try:
            if not durable:
                # Refuse before claiming/remapping ports so stop-only reservations stay.
                holder = self._cached_durable_for_container(container_name)
                if holder is not None:
                    raise self._durable_preserve_error(
                        container_name,
                        "is already held by a durable MCP runtime",
                    )
                if await self._container_omits_auto_remove(container_name):
                    raise self._durable_preserve_error(
                        container_name,
                        "already exists without AutoRemove (durable)",
                    )
            host_port = await self._resolve_host_port(
                tenant_id=tenant_id,
                server_id=server_id,
                container_name=container_name,
                project_id=project_id,
            )
            # Port already published in Docker (stopped durable) — not a fresh free claim.
            if durable and isinstance(host_port, int) and host_port in self._ports_in_docker:
                saw_container = True
            if durable and start_target:
                container_image_id = await self.resolve_container_image_id(start_target)
                if image_id and container_image_id and image_id != container_image_id:
                    # Same-tag rebuild left a stopped durable on the old digest.
                    # Ephemeral probe recreates via stop(config); durable must not
                    # silently rm — writable-layer state has no volume elsewhere.
                    logger.error(
                        "[EXTERNAL_MCP] [ENSURE] key=%s container=%s — durable image "
                        "digest mismatch want=%s have=%s; refusing recreate",
                        key,
                        start_target,
                        image_id,
                        container_image_id,
                    )
                    raise self._durable_digest_mismatch_error(
                        container_name, image, image_id, container_image_id
                    )
                else:
                    # docker start reuses the container's existing -p publish. A concurrent
                    # discovery health probe may briefly hold that host port after
                    # background_cleanup — retry start; never rm an existing durable.
                    start_attempts = 4
                    start_res: Dict[str, Any] = {"exit_code": 1, "stderr": ""}
                    for start_attempt in range(1, start_attempts + 1):
                        start_res = await run_host_cli(
                            [self.docker_binary, "start", start_target], timeout=30
                        )
                        if int(start_res.get("exit_code", 1)) == 0:
                            saw_container = True
                            mapped = await self._get_host_port_for_container(
                                start_target, container_port
                            )
                            if isinstance(mapped, int) and mapped > 0:
                                host_port = mapped
                                self._remember_container_port(container_name, host_port)
                            endpoint = f"http://127.0.0.1:{host_port}{endpoint_path or self.mcp_path}"
                            await self._wait_for_server_before_handshake(
                                endpoint, mode, startup_timeout_seconds
                            )
                            client = ExternalMCPClient(
                                ExternalMCPConfig(
                                    server_id=server_id,
                                    endpoint=endpoint,
                                    tenant_id=tenant_id,
                                    mode=mode,
                                    timeout_seconds=float(startup_timeout_seconds),
                                )
                            )
                            try:
                                tools = await client.discover_tools()
                                runtime = ExternalMCPServerRuntime(
                                    project_id=project_id,
                                    server_id=server_id,
                                    tenant_id=tenant_id,
                                    image=image,
                                    container_name=container_name,
                                    host_port=host_port,
                                    container_port=container_port,
                                    endpoint=endpoint,
                                    mode=mode,
                                    client=client,
                                    last_used_ts=time.time(),
                                    idle_timeout_seconds=idle_timeout_seconds,
                                    runtime_scope=runtime_scope,
                                    on_project_complete=on_pc,
                                    durable=durable,
                                    handshake_tools=tools if isinstance(tools, list) else [],
                                    image_id=container_image_id,
                                )
                                self._servers[key] = runtime
                                await self._save_server_port(
                                    tenant_id=tenant_id,
                                    server_id=server_id,
                                    port=host_port,
                                    project_id=project_id,
                                )
                                logger.info(
                                    "[EXTERNAL_MCP] project=%s tenant=%s server=%s container=%s"
                                    " mode=%s endpoint=%s resumed (docker start)",
                                    project_id,
                                    tenant_id,
                                    server_id,
                                    container_name,
                                    mode,
                                    endpoint,
                                )
                                return client
                            except Exception as exc:
                                await self._cleanup_untracked_runtime(
                                    container_name, client, stop_target=start_target
                                )
                                # Stop-only container remains: DurablePreserveError so
                                # ensure_server finally keeps the publish-port reservation.
                                raise DurablePreserveError(
                                    f"durable resume handshake failed for "
                                    f"{container_name}: {exc}"
                                ) from exc
                        stderr = (start_res.get("stderr") or "").strip()
                        if (
                            not isolated_durable
                            and not await self._docker_container_exists(container_name)
                        ):
                            logger.info(
                                "[EXTERNAL_MCP] [ENSURE] key=%s container=%s — docker start "
                                "exit=%s stderr=%s, container missing; running new container",
                                key,
                                container_name,
                                int(start_res.get("exit_code", 1)),
                                stderr[:500],
                            )
                            break
                        if start_attempt >= start_attempts:
                            logger.error(
                                "[EXTERNAL_MCP] [ENSURE] key=%s container=%s — docker start "
                                "failed after %s attempts (exit=%s stderr=%s); refusing "
                                "recreate of durable container",
                                key,
                                container_name,
                                start_attempts,
                                int(start_res.get("exit_code", 1)),
                                stderr[:500],
                            )
                            raise self._durable_preserve_error(
                                container_name,
                                "failed to start",
                            )
                        logger.warning(
                            "[EXTERNAL_MCP] [ENSURE] key=%s container=%s — docker start "
                            "attempt=%s/%s exit=%s stderr=%s; retry (port may be held by "
                            "health discovery)",
                            key,
                            container_name,
                            start_attempt,
                            start_attempts,
                            int(start_res.get("exit_code", 1)),
                            stderr[:300],
                        )
                        await asyncio.sleep(0.5 * start_attempt)

            max_start_attempts = 5
            last_stderr = ""
            for attempt in range(1, max_start_attempts + 1):
                if not isolated_durable:
                    holder = self._cached_durable_for_container(container_name)
                    if holder is not None:
                        raise self._durable_preserve_error(
                            container_name,
                            "is already held by a durable MCP runtime",
                        )
                    if await self._container_omits_auto_remove(container_name):
                        raise self._durable_preserve_error(
                            container_name,
                            "already exists without AutoRemove (durable)",
                        )
                    rm_res = await run_host_cli(
                        [self.docker_binary, "rm", "-f", container_name],
                        timeout=20,
                    )
                    if attempt > 1:
                        logger.warning(
                            "[EXTERNAL_MCP] [ENSURE] key=%s container=%s retry=%s/%s host_port=%s rm_exit=%s",
                            key,
                            container_name,
                            attempt,
                            max_start_attempts,
                            host_port,
                            int(rm_res.get("exit_code", 1)),
                        )
                    else:
                        logger.debug(
                            "[EXTERNAL_MCP] [ENSURE] key=%s preflight docker rm -f %s exit=%s",
                            key,
                            container_name,
                            int(rm_res.get("exit_code", 1)),
                        )
                endpoint = f"http://127.0.0.1:{host_port}{endpoint_path or self.mcp_path}"
                run_args = [
                    "--name",
                    container_name,
                    "--label",
                    _MCP_CONTAINER_LABEL,
                    "--label",
                    f"project_id={project_id}",
                    "--label",
                    f"tenant_id={tenant_id}",
                    "--label",
                    f"server_id={server_id}",
                    "-p",
                    f"{host_port}:{container_port}",
                ]
                if cgroup_parent:
                    run_args += ["--cgroup-parent", cgroup_parent]
                if not durable:
                    run_args.append("--rm")
                for ek, ev in (docker_env_vars or {}).items():
                    run_args += ["-e", f"{ek}={ev}"]
                run_args.extend(["--", image])
                if docker_cmd_args:
                    run_args.extend([str(v) for v in docker_cmd_args])

                logger.info(
                    "[EXTERNAL_MCP] [ENSURE] key=%s container=%s host_port=%s durable=%s docker_run attempt=%s/%s",
                    key,
                    container_name,
                    host_port,
                    durable,
                    attempt,
                    max_start_attempts,
                )
                # Task.cancel does not kill run_in_executor(subprocess). shield alone
                # still raises CancelledError immediately — await the Task so finally/rm
                # runs only after docker run has finished (container exists).
                run_task = asyncio.create_task(
                    self._run_docker_attempt(
                        run_args,
                        container_name=container_name,
                        timeout=startup_timeout_seconds,
                        isolated_durable=isolated_durable,
                    )
                )
                try:
                    run_res, recoverable = await asyncio.shield(run_task)
                except asyncio.CancelledError:
                    try:
                        if isolated_durable:
                            (
                                run_res,
                                _,
                            ) = await self._wait_for_docker_during_cancellation(
                                run_task
                            )
                        else:
                            await run_task
                    except Exception:
                        logger.exception(
                            "[EXTERNAL_MCP] [ENSURE] container=%s — cancelled Docker launch did not return a result",
                            container_name,
                        )
                    raise
                exit_code = int(run_res.get("exit_code", 1))
                if exit_code == 0:
                    saw_container = True
                    break
                last_stderr = (run_res.get("stderr") or "").strip()
                if recoverable and attempt < max_start_attempts:
                    logger.warning(
                        "[EXTERNAL_MCP] [ENSURE] key=%s recoverable docker_run failure attempt=%s stderr=%s",
                        key,
                        attempt,
                        last_stderr[:800],
                    )
                    host_port = await self._claim_free_port(
                        host_port + 1, container_name=container_name
                    )
                    continue
                raise RuntimeError(
                    f"Failed to start external MCP container '{container_name}': {last_stderr}"
                )

            await self._wait_for_server_before_handshake(
                endpoint, mode, startup_timeout_seconds
            )

            client = ExternalMCPClient(
                ExternalMCPConfig(
                    server_id=server_id,
                    endpoint=endpoint,
                    tenant_id=tenant_id,
                    mode=mode,
                    timeout_seconds=float(startup_timeout_seconds),
                )
            )
            try:
                tools = await client.discover_tools()

                runtime = ExternalMCPServerRuntime(
                    project_id=project_id,
                    server_id=server_id,
                    tenant_id=tenant_id,
                    image=image,
                    container_name=container_name,
                    host_port=host_port,
                    container_port=container_port,
                    endpoint=endpoint,
                    mode=mode,
                    client=client,
                    last_used_ts=time.time(),
                    idle_timeout_seconds=idle_timeout_seconds,
                    runtime_scope=runtime_scope,
                    on_project_complete=on_pc,
                    durable=durable,
                    handshake_tools=tools if isinstance(tools, list) else [],
                    image_id=image_id,
                )
                self._servers[key] = runtime
                await self._save_server_port(
                    tenant_id=tenant_id,
                    server_id=server_id,
                    port=host_port,
                    project_id=project_id,
                )
                logger.info(
                    "[EXTERNAL_MCP] project=%s tenant=%s server=%s container=%s mode=%s endpoint=%s started",
                    project_id,
                    tenant_id,
                    server_id,
                    container_name,
                    mode,
                    endpoint,
                )
                return client
            except Exception:
                await self._cleanup_failed_startup(
                    container_name,
                    client,
                    run_res,
                    isolated_durable=isolated_durable,
                )
                raise
        except asyncio.CancelledError:
            if (
                isolated_durable
                and key not in self._servers
                and run_res is not None
                and run_res.get("exit_code") == 0
            ):
                # Remove before disconnecting: a cancelled stream can interrupt teardown.
                cleanup_task = asyncio.create_task(
                    self._cleanup_failed_startup(
                        container_name, None, run_res, isolated_durable=True
                    )
                )
                await self._wait_for_docker_during_cancellation(cleanup_task)
            raise
        finally:
            if key not in self._servers:
                abort = sys.exc_info()[1]
                preserve = isinstance(abort, DurablePreserveError)
                # DurablePreserveError forbids rm. Port keep uses presence when trusted;
                # on inspect miss, fail-closed if we already knew the container/reservation.
                if preserve or durable:
                    try:
                        if client is not None:
                            await client.disconnect()
                    except Exception:
                        pass
                    try:
                        remains = await self._docker_container_exists(container_name)
                    except DurablePreserveError:
                        remains = True
                    if not remains and (
                        preserve
                        or saw_container
                        or prior_port_reservation is not None
                        or self._cached_durable_for_container(container_name) is not None
                    ):
                        remains = True
                    self._reconcile_port_after_container_decision(
                        container_name, container_remains=remains
                    )
                else:
                    await self._cleanup_untracked_runtime(container_name, client)

    @staticmethod
    async def _wait_for_docker_during_cancellation(task: asyncio.Task[Any]) -> Any:
        # Keep the server lock until Docker finishes even if the caller cancels again.
        while True:
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                if task.done():
                    return task.result()

    async def _cleanup_failed_startup(
        self,
        container_name: str,
        client: Optional[ExternalMCPClient],
        run_result: Dict[str, Any],
        *,
        isolated_durable: bool,
    ) -> None:
        created_container = None
        if isolated_durable:
            stdout = run_result.get("stdout")
            created_container = stdout.strip() if isinstance(stdout, str) else ""
            if not re.fullmatch(r"[0-9a-f]{64}", created_container):
                logger.warning(
                    "[EXTERNAL_MCP] [ENSURE] container=%s — no creation ID for failed startup cleanup",
                    container_name,
                )
                return
        await self._cleanup_untracked_runtime(
            container_name, client, remove_target=created_container
        )

    async def _run_docker_attempt(
        self,
        run_args: list[str],
        *,
        container_name: str,
        timeout: int,
        isolated_durable: bool,
    ) -> tuple[Dict[str, Any], bool]:
        cid_dir = (
            await asyncio.to_thread(tempfile.TemporaryDirectory, prefix="AppFactory-mcp-")
            if isolated_durable
            else None
        )
        try:
            cmd = [self.docker_binary, "run", "-d"]
            cidfile = Path(cid_dir.name) / "cid" if cid_dir is not None else None
            if cidfile is not None:
                # Docker writes the ID after creation, before it tries to bind the port.
                cmd += ["--cidfile", str(cidfile)]
            result = await run_host_cli(cmd + run_args, timeout=timeout)
            if int(result.get("exit_code", 1)) == 0:
                return result, False
            recoverable = self._docker_run_recoverable_stderr(result.get("stderr") or "")
            if cidfile is not None:
                removed = await self._remove_failed_durable_creation(
                    container_name, cidfile
                )
                recoverable = recoverable and removed
            return result, recoverable
        finally:
            if cid_dir is not None:
                await asyncio.to_thread(cid_dir.cleanup)

    async def _remove_failed_durable_creation(
        self, container_name: str, cidfile: Path
    ) -> bool:
        try:
            container_id = (
                await asyncio.to_thread(cidfile.read_text, encoding="ascii")
            ).strip()
        except (OSError, UnicodeError):
            container_id = ""
        if not re.fullmatch(r"[0-9a-f]{64}", container_id):
            logger.warning(
                "[EXTERNAL_MCP] [ENSURE] container=%s — no creation ID for failed launch",
                container_name,
            )
            return False

        inspected = await run_host_cli(
            [
                self.docker_binary,
                "inspect",
                "--type=container",
                "--format",
                "{{.Id}} {{.State.Status}} {{.State.StartedAt}}",
                container_id,
            ],
            timeout=15,
        )
        state = (inspected.get("stdout") or "").split()
        if inspected.get("exit_code") != 0 or state != [
            container_id,
            "created",
            "0001-01-01T00:00:00Z",
        ]:
            detail = inspected.get("stderr") or inspected.get("stdout") or ""
            logger.warning(
                "[EXTERNAL_MCP] [ENSURE] container=%s id=%s — could not verify failed creation is unstarted: %s",
                container_name,
                container_id,
                detail.strip()[:300],
            )
            return False

        removed = await run_host_cli(
            [self.docker_binary, "rm", container_id], timeout=20
        )
        if removed.get("exit_code") == 0:
            return True
        logger.warning(
            "[EXTERNAL_MCP] [ENSURE] container=%s id=%s — could not remove failed creation: %s",
            container_name,
            container_id,
            (removed.get("stderr") or "").strip()[:300],
        )
        return False

    async def discover_tools(self, *, project_id: str, tenant_id: str, server_id: str):
        """Proxy discovery call and refresh idle timestamp.

        After ensure_server handshake, returns cached tools once (no second list_tools).
        """
        k = self._key(project_id, tenant_id, server_id)
        runtime = self._servers.get(k)
        if not runtime:
            logger.warning(
                "[EXTERNAL_MCP] [DISCOVER] key=%s — not running in manager cache", k
            )
            raise RuntimeError("External MCP server is not running")
        logger.debug(
            "[EXTERNAL_MCP] [DISCOVER] key=%s container=%s", k, runtime.container_name
        )
        runtime.last_used_ts = time.time()
        if runtime.handshake_tools is not None:
            tools = runtime.handshake_tools
            runtime.handshake_tools = None
            return tools
        return await runtime.client.discover_tools()

    async def call_tool(
        self,
        *,
        project_id: str,
        tenant_id: str,
        server_id: str,
        tool_name: str,
        arguments: Optional[dict] = None,
        timeout_seconds: Optional[float] = None,
    ):
        """Proxy tool call and refresh idle timestamp."""
        k = self._key(project_id, tenant_id, server_id)
        runtime = self._servers.get(k)
        if not runtime:
            logger.warning(
                "[EXTERNAL_MCP] [CALL_TOOL] key=%s tool=%s — not running in manager cache",
                k,
                tool_name,
            )
            raise RuntimeError("External MCP server is not running")
        logger.debug(
            "[EXTERNAL_MCP] [CALL_TOOL] key=%s tool=%s container=%s",
            k,
            tool_name,
            runtime.container_name,
        )
        runtime.last_used_ts = time.time()
        return await runtime.client.call_tool(
            tool_name, arguments or {}, timeout_seconds=timeout_seconds
        )

    async def stop_all_for_tenant_mcp_server(
        self, *, tenant_id: str, mcp_server_id: str
    ) -> None:
        """Remove every cached runtime for this (tenant, server) — e.g. config deleted from DB."""
        keys: List[str] = [
            k
            for k, r in list(self._servers.items())
            if r.tenant_id == tenant_id and r.server_id == mcp_server_id
        ]
        logger.info(
            "[EXTERNAL_MCP] [STOP_ALL_TENANT] tenant_id=%s mcp_server_id=%s matching_keys=%d — %s",
            tenant_id,
            mcp_server_id,
            len(keys),
            keys,
        )
        for k in keys:
            p, t, s = k.split(":", 2)
            await self.stop_server(
                project_id=p, tenant_id=t, server_id=s, stop_reason="config"
            )
        logger.info(
            "[EXTERNAL_MCP] [STOP_ALL_TENANT] done tenant_id=%s mcp_server_id=%s",
            tenant_id,
            mcp_server_id,
        )

    async def disconnect_cached_client(
        self,
        *,
        project_id: str,
        tenant_id: str,
        server_id: str,
    ) -> None:
        """Close cached MCP client on the caller's task; leave container for stop_server.

        Health background_cleanup schedules stop_server first (peek/name known), then
        calls this from the discovery task (anyio aclose must stay on that task).
        """
        key = self._key(project_id, tenant_id, server_id)
        runtime = self._servers.get(key)
        if not runtime or runtime.client is None:
            return
        try:
            await runtime.client.disconnect()
        except Exception as e:
            logger.warning(
                "[EXTERNAL_MCP] [DISCONNECT_CACHED] key=%s tenant=%s server=%s — %s",
                key,
                tenant_id,
                server_id,
                e,
            )

    async def stop_server(
        self,
        *,
        project_id: str,
        tenant_id: str,
        server_id: str,
        stop_reason: str = "project_finalize",
        disconnect_client: bool = True,
        lock_held: bool = False,
    ) -> None:
        """Stop one external MCP server and optionally disconnect its client.

        Docker stop/rm runs before client.disconnect so a hung aclose on another task
        (health same-task teardown holding ``_connect_lock``) cannot block killing the
        container. Pass ``disconnect_client=False`` when the caller already owns
        same-task aclose (health ``background_cleanup``).

        stop_reason:
        - config: tool config removed — always remove the container if it still exists
        - lifecycle: API process shutdown — preserve durable containers (stop only)
        - sweeper: idle eviction — stop only (no rm for durable; ephemeral --rm vanishes on stop)
        - project_finalize: project-scoped runtimes only (tenant shared keys are not finalized per project).
          idle_timeout < 0: stop only, never rm. Else if durable: rm when on_project_complete=remove.
        """
        key = self._key(project_id, tenant_id, server_id)

        async def _pop() -> Optional[ExternalMCPServerRuntime]:
            return self._servers.pop(key, None)

        if lock_held:
            runtime = await _pop()
        else:
            _lk = await self._server_key_lock(key)
            async with _lk:
                runtime = await _pop()
        if not runtime:
            container_name = self._container_name(project_id, tenant_id, server_id)
            # Cancel mid-ensure_server (health wall-clock / HTTP abort) can leave a docker
            # container without a cache entry — Task.cancel does not kill run_in_executor.
            if stop_reason == "config":
                logger.warning(
                    "[EXTERNAL_MCP] [STOP] key=%s reason=%s container=%s — no cached runtime "
                    "(best-effort docker rm)",
                    key,
                    stop_reason,
                    container_name,
                )
                await self._cleanup_untracked_runtime(container_name, None)
            else:
                logger.warning(
                    "[EXTERNAL_MCP] [STOP] key=%s reason=%s container=%s — no cached runtime (skip)",
                    key,
                    stop_reason,
                    container_name,
                )
            return

        remove_after = False
        if stop_reason == "config":
            remove_after = True
        elif stop_reason == "lifecycle":
            remove_after = not runtime.durable
        elif stop_reason == "sweeper":
            remove_after = False
        elif stop_reason == "project_finalize":
            # idle_timeout < 0: long-lived / non-evict; on project end only stop, never rm
            # (user can `docker start` or next ensure_server resumes).
            eff_idle: Optional[float] = None
            if runtime.idle_timeout_seconds is not None:
                try:
                    eff_idle = float(runtime.idle_timeout_seconds)
                except (TypeError, ValueError):
                    eff_idle = None
            if eff_idle is not None and eff_idle < 0:
                remove_after = False
            elif runtime.durable:
                remove_after = runtime.on_project_complete == "remove"
        else:
            if runtime.durable:
                remove_after = True

        # Stop-only: PortBindings remain → keep publish-port reservation.
        host_port: Optional[int] = None
        if not remove_after:
            try:
                host_port = int(runtime.host_port)
            except (TypeError, ValueError):
                host_port = None
        self._reconcile_port_after_container_decision(
            runtime.container_name,
            container_remains=not remove_after,
            host_port=host_port,
        )

        logger.info(
            "[EXTERNAL_MCP] [STOP] key=%s reason=%s container=%s durable=%s on_project_complete=%s "
            "remove_after=%s disconnect_client=%s",
            key,
            stop_reason,
            runtime.container_name,
            runtime.durable,
            runtime.on_project_complete,
            remove_after,
            disconnect_client,
        )

        # Kill container before client.disconnect — hung aclose must not block docker.
        stop_cmd = [self.docker_binary, "stop", runtime.container_name]
        stop_res = await run_host_cli(stop_cmd, timeout=20)
        if int(stop_res.get("exit_code", 1)) != 0:
            logger.warning(
                "[EXTERNAL_MCP] [STOP] key=%s container=%s docker_stop exit=%s stderr=%s",
                key,
                runtime.container_name,
                int(stop_res.get("exit_code", 1)),
                (stop_res.get("stderr") or "").strip()[:800],
            )
        else:
            logger.info(
                "[EXTERNAL_MCP] [STOP] key=%s container=%s — docker stop ok",
                key,
                runtime.container_name,
            )

        if remove_after:
            rm_res = await run_host_cli(
                [self.docker_binary, "rm", "-f", runtime.container_name], timeout=20
            )
            ex = int(rm_res.get("exit_code", 1))
            if ex != 0 and "No such container" not in (rm_res.get("stderr") or ""):
                logger.warning(
                    "[EXTERNAL_MCP] [RM] key=%s container=%s exit=%s stderr=%s",
                    key,
                    runtime.container_name,
                    ex,
                    (rm_res.get("stderr") or "").strip()[:800],
                )
            else:
                logger.info(
                    "[EXTERNAL_MCP] [RM] key=%s container=%s — removed (exit=%s)",
                    key,
                    runtime.container_name,
                    ex,
                )
        else:
            logger.info(
                "[EXTERNAL_MCP] [RM] key=%s container=%s — skipped (stop only, durable or sweeper policy)",
                key,
                runtime.container_name,
            )

        if disconnect_client:
            try:
                await runtime.client.disconnect()
            except Exception as e:
                logger.warning(
                    "[EXTERNAL_MCP] [STOP] key=%s tenant=%s server=%s — disconnect failed: %s",
                    key,
                    tenant_id,
                    server_id,
                    e,
                )

        # Discovery never owns shared (tenant, server) ports — clearing would wipe a
        # concurrent project runtime mapping (worse with background_cleanup).
        # Ephemeral zip-smoke / image-probe may leave legacy rows; clear only that server_id.
        if is_ephemeral_mcp_server_id(server_id):
            await self._clear_server_port(tenant_id=tenant_id, server_id=server_id)

    async def start_lifecycle(self) -> None:
        """Start background idle sweeper."""
        if self._sweeper_task and not self._sweeper_task.done():
            return
        self._sweeper_task = asyncio.create_task(self._idle_sweeper())
        logger.info(
            "[EXTERNAL_MCP] lifecycle started idle_timeout=%ss sweep_interval=%ss",
            self.idle_timeout_seconds,
            self.sweep_interval_seconds,
        )

    async def stop_lifecycle(self) -> None:
        """Stop background sweeper and teardown all servers."""
        if self._sweeper_task:
            self._sweeper_task.cancel()
            try:
                await self._sweeper_task
            except asyncio.CancelledError:
                pass
            self._sweeper_task = None

        keys = list(self._servers.keys())
        logger.info(
            "[EXTERNAL_MCP] [LIFECYCLE] stop_sweeper — draining servers count=%d keys=%s",
            len(keys),
            keys,
        )
        for key in keys:
            project_id, tenant_id, server_id = key.split(":", 2)
            await self.stop_server(
                project_id=project_id,
                tenant_id=tenant_id,
                server_id=server_id,
                stop_reason="lifecycle",
            )
        logger.info("[EXTERNAL_MCP] [LIFECYCLE] stopped — sweeper and all in-memory runtimes cleared")

    async def _cleanup_untracked_runtime(
        self,
        container_name: str,
        client: Optional[ExternalMCPClient],
        *,
        stop_target: Optional[str] = None,
        remove_target: Optional[str] = None,
    ) -> None:
        """Best-effort cleanup when runtime failed before entering self._servers."""
        if client is not None:
            try:
                await client.disconnect()
            except Exception:
                pass
        try:
            args = (
                ["stop", stop_target]
                if stop_target
                else ["rm", "-f", remove_target or container_name]
            )
            result = await run_host_cli([self.docker_binary, *args], timeout=20)
            if remove_target and result.get("exit_code") != 0:
                logger.warning(
                    "[EXTERNAL_MCP] [ENSURE] container=%s id=%s — failed handshake cleanup: %s",
                    container_name,
                    remove_target,
                    (result.get("stderr") or "").strip()[:300],
                )
        except Exception:
            logger.exception(
                "[EXTERNAL_MCP] [ENSURE] container=%s — cleanup failed", container_name
            )
        # stop_target leaves PortBindings; rm clears them — port follows.
        self._reconcile_port_after_container_decision(
            container_name, container_remains=bool(stop_target)
        )

    async def _idle_sweeper(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.sweep_interval_seconds)
                now = time.time()
                stale = []
                for _, runtime in list(self._servers.items()):
                    eff = runtime.idle_timeout_seconds
                    if eff is None:
                        eff = float(self.idle_timeout_seconds)
                    if eff < 0:
                        continue
                    if now - runtime.last_used_ts >= eff:
                        stale.append(
                            (runtime.project_id, runtime.tenant_id, runtime.server_id)
                        )
                for project_id, tenant_id, server_id in stale:
                    st_key = self._key(project_id, tenant_id, server_id)
                    rt: Optional[ExternalMCPServerRuntime] = None
                    rt = self._servers.get(st_key)
                    age_s: Optional[float] = None
                    if rt is not None:
                        age_s = now - rt.last_used_ts
                    eff_log: Any = self.idle_timeout_seconds
                    if rt and rt.idle_timeout_seconds is not None:
                        try:
                            eff_log = float(rt.idle_timeout_seconds)
                        except (TypeError, ValueError):
                            eff_log = rt.idle_timeout_seconds
                    logger.info(
                        "[EXTERNAL_MCP] [IDLE] key=%s project=%s tenant=%s server=%s "
                        "idle_s=%s age_s=%s — sweeper stop",
                        st_key,
                        project_id,
                        tenant_id,
                        server_id,
                        eff_log,
                        round(age_s, 1) if age_s is not None else None,
                    )
                    await self.stop_server(
                        project_id=project_id,
                        tenant_id=tenant_id,
                        server_id=server_id,
                        stop_reason="sweeper",
                    )
        except asyncio.CancelledError:
            return

    async def _get_host_port_for_container(
        self, container_name: str, container_port: int
    ) -> Optional[int]:
        res = await run_host_cli(
            [self.docker_binary, "port", container_name], timeout=8
        )
        if int(res.get("exit_code", 1)) != 0:
            return None
        out = res.get("stdout") or ""
        needle = f"{container_port}/tcp"
        for line in out.splitlines():
            if needle not in line:
                continue
            for token in line.split():
                if "0.0.0.0:" in token or "127.0.0.1:" in token:
                    try:
                        return int(token.rsplit(":", 1)[-1].strip())
                    except (TypeError, ValueError):
                        continue
        return None

    @staticmethod
    def _docker_reports_container_missing(result: Dict[str, Any]) -> bool:
        detail = f"{result.get('stderr') or ''}\n{result.get('stdout') or ''}"
        return (
            "No such object" in detail
            or "No such container" in detail
            or "No such image" in detail
        )

    async def _docker_container_exists(self, container_name: str) -> bool:
        # False only on Docker not-found; any other inspect failure refuses recreate.
        res = await run_host_cli(
            [self.docker_binary, "inspect", "--format", "{{.Id}}", container_name],
            timeout=15,
        )
        if int(res.get("exit_code", 1)) == 0 and bool((res.get("stdout") or "").strip()):
            return True
        if self._docker_reports_container_missing(res):
            return False
        detail = (res.get("stderr") or res.get("stdout") or "").strip()[:300]
        exit_code = int(res.get("exit_code", 1))
        raise self._durable_preserve_error(
            container_name,
            f"presence could not be verified ({detail or f'exit={exit_code}'})",
        )

    async def _refresh_ports_in_docker(self) -> Dict[str, set[int]]:
        """Read the host ports of every external MCP container, running or stopped.

        Returns them by container name and keeps their union for the next port pick.
        Raises RuntimeError when Docker cannot be listed within the retries.
        """
        failure = ""
        for attempt in range(1, _DOCKER_LIST_ATTEMPTS + 1):
            result = await run_host_cli(
                [self.docker_binary, "ps", "-aq", "--filter", f"label={_MCP_CONTAINER_LABEL}"],
                timeout=15,
            )
            if int(result.get("exit_code", 1)) == 0:
                container_ids = (result.get("stdout") or "").split()
                if not container_ids:
                    self._ports_in_docker = set()
                    return {}
                result = await run_host_cli(
                    [
                        self.docker_binary,
                        "inspect",
                        "--format",
                        _PORT_BINDINGS_FORMAT,
                        *container_ids,
                    ],
                    timeout=15,
                )
                if int(result.get("exit_code", 1)) == 0:
                    by_container = self._parse_port_bindings(result.get("stdout") or "")
                    self._ports_in_docker = set().union(*by_container.values())
                    if self._ports_in_docker:
                        logger.info(
                            "[EXTERNAL_MCP] [PORTS] docker holds host_ports=%s containers=%d",
                            sorted(self._ports_in_docker),
                            len(by_container),
                        )
                    return by_container
            failure = (result.get("stderr") or "").strip()[:300]
            logger.warning(
                "[EXTERNAL_MCP] [PORTS] attempt=%s/%s — cannot list MCP containers in docker: %s",
                attempt,
                _DOCKER_LIST_ATTEMPTS,
                failure,
            )
            if attempt < _DOCKER_LIST_ATTEMPTS:
                await asyncio.sleep(_DOCKER_LIST_RETRY_DELAY_S * attempt)
        logger.error(
            "[EXTERNAL_MCP] [PORTS] docker did not list MCP containers after %s attempts — "
            "refusing to pick a host port: %s",
            _DOCKER_LIST_ATTEMPTS,
            failure,
        )
        # Picking without Docker's list could hand out a stopped durable container's port.
        raise RuntimeError(f"Cannot list external MCP containers in Docker: {failure}")

    @staticmethod
    def _parse_port_bindings(stdout: str) -> Dict[str, set[int]]:
        by_container: Dict[str, set[int]] = {}
        for line in stdout.splitlines():
            fields = line.split()
            if not fields:
                continue
            ports = by_container.setdefault(fields[0].lstrip("/"), set())
            ports.update(int(f) for f in fields[1:] if f.isdigit())
        return by_container

    async def _find_durable_container(self, name: str, parent: str) -> str:
        listed = await run_host_cli(
            [
                self.docker_binary,
                "ps",
                "-aq",
                "--no-trunc",
                "--filter",
                f"name=^/{re.escape(name)}$",
            ],
            timeout=15,
        )
        if listed.get("exit_code") != 0:
            raise RuntimeError(
                f"Could not check Docker for durable MCP container {name}"
            )
        ids = (listed.get("stdout") or "").split()
        if not ids:
            return ""
        if len(ids) != 1:
            raise RuntimeError(
                f"Docker returned multiple durable MCP containers named {name}"
            )
        container_id = ids[0]
        inspected = await run_host_cli(
            [
                self.docker_binary,
                "inspect",
                "--type=container",
                "--format",
                "{{.HostConfig.CgroupParent}}",
                container_id,
            ],
            timeout=15,
        )
        if inspected.get("exit_code") != 0:
            raise RuntimeError(
                f"Could not verify the MCP memory budget for durable container {name}"
            )
        if (inspected.get("stdout") or "").strip() != parent:
            raise RuntimeError(
                f"Durable container {name} is outside the MCP memory budget. "
                "Have an operator migrate its state, or temporarily restore legacy "
                "startup with DIND_MCP_MEMORY_MIB=0 in the GitHub Environment "
                "or backend.dind.mcpMemoryMib=0 in Helm."
            )
        return container_id

    def _pick_free_port(self, start: int) -> int:
        for port in range(int(start), int(start) + 2000):
            if port in self._reserved_ports or port in self._ports_in_docker:
                continue
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                if sock.connect_ex(("127.0.0.1", port)) != 0:
                    return port
        raise RuntimeError("No free port available for external MCP container")

    async def _claim_free_port(
        self, start: int, *, container_name: Optional[str] = None
    ) -> int:
        """Reserve a free port; if container_name given, bind mapping under the same lock."""
        async with self._port_alloc_lock:
            port = self._pick_free_port(start)
            self._reserved_ports.add(port)
            if container_name:
                old = self._port_by_container.get(container_name)
                if old is not None and old != port:
                    self._reserved_ports.discard(old)
                self._port_by_container[container_name] = port
            return port

    def _release_port(self, port: Optional[int]) -> None:
        if port is None:
            return
        try:
            self._reserved_ports.discard(int(port))
        except (TypeError, ValueError):
            pass

    def _remember_container_port(self, container_name: str, port: int) -> None:
        port_i = int(port)
        old = self._port_by_container.get(container_name)
        if old is not None and old != port_i:
            self._release_port(old)
        self._port_by_container[container_name] = port_i
        self._reserved_ports.add(port_i)

    def _release_container_port(self, container_name: str) -> None:
        port = self._port_by_container.pop(container_name, None)
        self._release_port(port)

    def _reconcile_port_after_container_decision(
        self,
        container_name: str,
        *,
        container_remains: bool,
        host_port: Optional[int] = None,
    ) -> None:
        if not container_remains:
            self._release_container_port(container_name)
            return
        port = host_port if host_port is not None else self._port_by_container.get(container_name)
        try:
            port_i = int(port) if port is not None else None
        except (TypeError, ValueError):
            port_i = None
        if isinstance(port_i, int) and port_i > 0:
            self._remember_container_port(container_name, port_i)

    def _container_name(self, project_id: str, tenant_id: str, server_id: str) -> str:
        def sanitize(s: str) -> str:
            return mcp_server_id_docker_form(s) or "x"

        return f"AppFactory-mcp-{sanitize(project_id)}-{sanitize(tenant_id)}-{sanitize(server_id)}"

    def _key(self, project_id: str, tenant_id: str, server_id: str) -> str:
        return f"{project_id}:{tenant_id}:{server_id}"

    def _cached_durable_for_container(
        self, container_name: str
    ) -> Optional[ExternalMCPServerRuntime]:
        for runtime in self._servers.values():
            if runtime.durable and runtime.container_name == container_name:
                return runtime
        return None

    async def _container_omits_auto_remove(self, container_name: str) -> bool:
        name = str(container_name or "").strip()
        if not name:
            return False
        if not await self._docker_container_exists(name):
            return False
        inspected = await run_host_cli(
            [
                self.docker_binary,
                "inspect",
                "--type=container",
                "--format",
                "{{.HostConfig.AutoRemove}}",
                name,
            ],
            timeout=15,
        )
        # Known-present container: unknown AutoRemove must not open a delete path.
        if int(inspected.get("exit_code", 1)) != 0:
            return True
        return (inspected.get("stdout") or "").strip().lower() in {"false", "0", ""}

    async def _resolve_host_port(
        self,
        *,
        tenant_id: str,
        server_id: str,
        container_name: str,
        project_id: str = "",
    ) -> int:
        own_ports = (await self._refresh_ports_in_docker()).get(container_name)
        if own_ports:
            # docker start rebinds the port the container was created with, and a
            # replacement after docker rm can take it over.
            port = min(own_ports)
            async with self._port_alloc_lock:
                self._remember_container_port(container_name, port)
            logger.info(
                "[EXTERNAL_MCP] [PORTS] container=%s exists in docker — keeps host_port=%s",
                container_name,
                port,
            )
            return port
        # Discovery/ephemeral must not claim the shared persisted port of a real runtime.
        if (project_id or "").startswith("discovery-") or is_ephemeral_mcp_server_id(
            server_id
        ):
            return await self._claim_free_port(
                self.host_port_start, container_name=container_name
            )
        if self.storage and hasattr(self.storage, "get_external_mcp_server_port"):
            try:
                stored_port = await self.storage.get_external_mcp_server_port(tenant_id, server_id)
                if isinstance(stored_port, int) and stored_port > 0:
                    async with self._port_alloc_lock:
                        if (
                            stored_port not in self._reserved_ports
                            and stored_port not in self._ports_in_docker
                            and self._is_port_free(stored_port)
                        ):
                            self._reserved_ports.add(stored_port)
                            old = self._port_by_container.get(container_name)
                            if old is not None and old != stored_port:
                                self._reserved_ports.discard(old)
                            self._port_by_container[container_name] = stored_port
                            return stored_port
            except Exception as e:
                logger.warning("[EXTERNAL_MCP] failed to read stored port tenant=%s server=%s: %s", tenant_id, server_id, e)
        return await self._claim_free_port(
            self.host_port_start, container_name=container_name
        )

    async def _save_server_port(
        self,
        *,
        tenant_id: str,
        server_id: str,
        port: int,
        project_id: str = "",
    ) -> None:
        if (project_id or "").startswith("discovery-") or is_ephemeral_mcp_server_id(
            server_id
        ):
            return
        if self.storage and hasattr(self.storage, "save_external_mcp_server_port"):
            try:
                await self.storage.save_external_mcp_server_port(tenant_id, server_id, int(port))
            except Exception as e:
                logger.warning("[EXTERNAL_MCP] failed to save port tenant=%s server=%s: %s", tenant_id, server_id, e)

    async def _clear_server_port(self, *, tenant_id: str, server_id: str) -> None:
        if self.storage and hasattr(self.storage, "delete_external_mcp_server_port"):
            try:
                await self.storage.delete_external_mcp_server_port(tenant_id, server_id)
            except Exception as e:
                logger.warning(
                    "[EXTERNAL_MCP] failed to clear port tenant=%s server=%s: %s",
                    tenant_id,
                    server_id,
                    e,
                )

    def _is_port_free(self, port: int) -> bool:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            return sock.connect_ex(("127.0.0.1", port)) != 0
