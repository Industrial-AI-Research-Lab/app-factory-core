"""Running a real service over MCP for the stand tests: the call wrapper, the service lifecycle and its wait loop.

Environment and fixtures come from stand_env.py; `stand.py` re-exports both.
"""

import asyncio
import json
import os
import random
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

import containers
import tables
from stand_env import CA, CA_IN_CONTAINER, CATALOG_IN_CONTAINER, IMAGES, MCP_DIR, NETWORK, T  # first: puts mcp/shared_code/stand on sys.path
import targets  # noqa: E402

@dataclass
class Reply:
    is_error: bool
    structured: dict | None
    text: str

    @property
    def code(self) -> str | None:
        """The `E_*` code of a failed call, wherever the service put it (error text or structured error)."""
        import re

        blob = json.dumps(self.structured) if self.structured else self.text
        found = re.findall(r"E_[A-Z_]+", blob)
        return found[0] if found else None


async def _call(url: str, tool: str, arguments: dict, timeout: float) -> Reply:
    async with streamablehttp_client(url, timeout=timeout, sse_read_timeout=timeout) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            result = await session.call_tool(tool, arguments)
            text = " ".join(getattr(part, "text", "") for part in result.content)
            return Reply(bool(result.isError), result.structuredContent, text)


def call(url: str, tool: str, arguments: dict, timeout: float = 60.0) -> Reply:
    return asyncio.run(_call(url, tool, arguments, timeout))


def list_tools(url: str) -> list[str]:
    async def run():
        async with streamablehttp_client(url, timeout=30) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                return sorted(tool.name for tool in (await session.list_tools()).tools)

    return asyncio.run(run())


def expected_tools(directory: str) -> set[str]:
    """The tool names a service's `scripts/smoke.py` expects (`EXPECTED_TOOLS`), read without running the script."""
    import ast

    tree = ast.parse((MCP_DIR / directory / "scripts" / "smoke.py").read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "EXPECTED_TOOLS" for t in node.targets):
            value = node.value.args[0] if isinstance(node.value, ast.Call) else node.value  # frozenset({...})
            return set(ast.literal_eval(value))
    raise LookupError(f"{directory}/scripts/smoke.py has no EXPECTED_TOOLS")


def stand_status() -> dict[str, bool]:
    return {target.label: targets.ready(target) for target in T.values()}


@dataclass
class Running:
    url: str
    log: Callable[[], str]
    exited: Callable[[], bool]
    container: str


def _wait_for_mcp(url: str, exited: Callable[[], bool], deadline: float, what: str) -> None:
    while not exited():
        try:
            list_tools(url)
            return
        except Exception:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{what} did not start") from None
            time.sleep(0.4)
    # exited: callers decide whether that is expected (a closed-by-design configuration)


def _docker(*args: str, check: bool = True) -> str:
    return containers.docker(*args, check=check)


@contextmanager
def running(
    service: str,
    env: dict,
    log_dir: Path,
    start_timeout: float = 40.0,
    name: str = "service",
    files: dict | None = None,
    internet: bool = False,
    address: str | None = None,
):
    """Start one service with exactly `env`, wait for MCP, stop it after.

    `files` maps an environment variable to a file of the test client: it is copied into the created container with
    `docker cp` (nothing is mounted from the client's machine) and the variable gets the path inside. `address` pins the
    container's IP for a caller that must put it on an allow-list; otherwise it is random. `internet` also attaches the
    default Docker network, for a service that must reach a real external API (live Jev).
    """
    copies = {CA_IN_CONTAINER: Path(CA).read_bytes(), CATALOG_IN_CONTAINER: json.dumps(tables.CATALOG).encode()}
    for variable, path in (files or {}).items():
        inside = f"/stand-files/{variable.lower()}"
        copies[inside] = Path(path).read_bytes()
        env = {**env, variable: inside}
    suffix = f"{os.getpid()}-{random.randrange(10**6)}"
    container = f"stand-{service}-{name}-{suffix}"[:60]
    # The env file holds secrets (the live Jev key): a private tmp directory, not log_dir (copied to reports).
    env_dir = Path(tempfile.mkdtemp(prefix="stand-env-"))
    env_file = env_dir / "container.env"
    log_path = log_dir / f"{container}.log"
    log_ready = False
    try:
        # Container env: no stand-only variables; PATH/HOME come from the image. Secrets stay out of `docker` arguments.
        env_file.write_text(
            "".join(f"{key}={value}\n" for key, value in {"PORT": "8080", **env}.items() if "\n" not in str(value))
        )
        env_file.chmod(0o600)
        for _ in range(20):
            ip = address or containers.random_address()
            created = subprocess.run(
                [
                    "docker",
                    "create",
                    "--name",
                    container,
                    "--network",
                    NETWORK,
                    "--ip",
                    ip,
                    "--env-file",
                    str(env_file),
                    "-e",
                    f"MCP_ALLOWED_HOSTS={ip}:8080",
                    *containers.limits(),
                    IMAGES[service],
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            if created.returncode == 0:
                containers.copy_into(container, copies)
                if internet:
                    _docker("network", "connect", "bridge", container)
                started = subprocess.run(["docker", "start", container], capture_output=True, text=True, timeout=60)
                if started.returncode == 0:
                    break
                created = started
            if not containers.address_in_use(created.stderr):
                raise RuntimeError(f"docker create/start failed: {created.stderr.strip()[:300]}")
            # Docker leaves the container it could not start in state "Created", and the next attempt reuses the name.
            _docker("rm", "-f", container, check=False)
        else:
            raise RuntimeError("no free address in the stand network")
        log_ready = True
        url = f"http://{ip}:8080/mcp"
        service_running = Running(
            url,
            lambda: _docker("logs", container, check=False),
            lambda: _docker("inspect", "-f", "{{.State.Running}}", container, check=False).strip() != "true",
            container,
        )
        _wait_for_mcp(url, service_running.exited, time.monotonic() + start_timeout, f"{service} container {container}")
        yield service_running
    finally:
        # Every exit path, also a failure before the start: neither the container nor the secret file stays behind.
        if log_ready:
            log_path.write_text(_docker("logs", container, check=False), encoding="utf-8")
        _docker("rm", "-f", container, check=False)
        shutil.rmtree(env_dir, ignore_errors=True)
