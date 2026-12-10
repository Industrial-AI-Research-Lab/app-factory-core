import json
from typing import Any, Dict, List, Optional

import httpx

from .api import EXECD_PORT, OpenSandboxError, send
from .config import docker_endpoint

# Set by the OpenSandbox 1.1.0 Docker runtime on the containers of a sandbox.
_SANDBOX_ID_LABEL = "opensandbox.io/id"
_PROXY_PORT_LABEL = "opensandbox.io/embedding-proxy-port"
_SIDECAR_LABEL = "opensandbox.io/egress-sidecar-for"
# The states dockerd still counts as running: it stops these and answers any other with 304.
_RUNNING_STATES = ("running", "paused", "restarting")
# Docker's own default for a stop; the server sets none on its sandboxes.
_STOP_GRACE_SECONDS = 10


class SandboxDaemon:
    """The Docker daemon the OpenSandbox server keeps its sandboxes on, asked what
    the server neither reports nor does: whether a sandbox's egress sidecar still
    holds the host port the server proxies to, and stopping and saving a sandbox to move
    it."""

    def __init__(self, client: httpx.AsyncClient, address: str):
        self._http = client
        self.address = address

    @classmethod
    def at(cls, address: str) -> "SandboxDaemon":
        base_url, socket_path = docker_endpoint(address)
        transport = httpx.AsyncHTTPTransport(uds=socket_path) if socket_path else None
        client = httpx.AsyncClient(base_url=base_url, transport=transport, timeout=30.0)
        return cls(client, address)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def ping(self, *, timeout: float) -> int:
        """dockerd's status for /_ping, an error status included."""
        return (await self._http.get("/_ping", timeout=timeout)).status_code

    async def proxy_port(self, sandbox_id: str) -> Optional[int]:
        """None for a sandbox created without a network policy: it has no sidecar."""
        container = await self._sandbox_container(sandbox_id)
        # Not the egress token label: a commit carries labels into every sandbox restored
        # from it, policy or not, while the network mode is set for this container alone.
        network = str((container.get("HostConfig") or {}).get("NetworkMode") or "")
        if not network.startswith("container:"):
            return None
        port = str((container.get("Labels") or {}).get(_PROXY_PORT_LABEL) or "")
        if not port.isdigit():
            raise OpenSandboxError(f"sandbox {sandbox_id} has no proxy port label: {port!r}")
        return int(port)

    async def sidecar_holds(self, sandbox_id: str, port: int) -> bool:
        # A stopped sidecar releases its host ports while the sandbox keeps running,
        # and the server proxies to that port whoever holds it next.
        for sidecar in await self._containers(_SIDECAR_LABEL, sandbox_id):
            if sidecar.get("State") == "running" and any(
                binding.get("PrivatePort") == EXECD_PORT
                and binding.get("PublicPort") == port
                and binding.get("Type") == "tcp"
                for binding in sidecar.get("Ports") or []
            ):
                return True
        return False

    async def route_held(self, sandbox_id: str) -> bool:
        port = await self.proxy_port(sandbox_id)
        return port is None or await self.sidecar_holds(sandbox_id, port)

    async def stop(self, sandbox_id: str) -> None:
        """Returns once nothing runs in the sandbox's container: Docker signals its processes
        and kills what is left after the grace."""
        container = await self._sandbox_container(sandbox_id)
        if container.get("State") not in _RUNNING_STATES:
            return
        # dockerd answers only once the container exited: after the grace, a kill and 12 s more.
        await self._send(
            "POST",
            f"/containers/{container['Id']}/stop",
            params={"t": str(_STOP_GRACE_SECONDS)},
            timeout=httpx.Timeout(30.0, read=_STOP_GRACE_SECONDS + 30.0),
        )

    async def commit(self, sandbox_id: str, image: str, *, budget_seconds: float) -> None:
        """Saves what the server's own snapshot would: the container's whole writable
        layer, which Docker commits whether or not the container is running."""
        container = await self._sandbox_container(sandbox_id)
        repository, tag = image.rsplit(":", 1)
        await self._send(
            "POST",
            "/commit",
            params={"container": container["Id"], "repo": repository, "tag": tag},
            timeout=httpx.Timeout(30.0, read=budget_seconds),
        )

    async def remove_image(self, image: str) -> None:
        """Never forced: Docker refuses (409) while a container uses the image. A forced
        delete would leave the image of a running container without a name, or delete
        the image a stopped container needs for its next commit."""
        await self._send("DELETE", f"/images/{image}", missing_ok=True)

    async def _sandbox_container(self, sandbox_id: str) -> Dict[str, Any]:
        containers = await self._containers(_SANDBOX_ID_LABEL, sandbox_id)
        if not containers:
            raise OpenSandboxError(
                f"the sandbox daemon at {self.address} has no container for sandbox {sandbox_id}"
            )
        return containers[0]

    async def _containers(self, label: str, value: str) -> List[Dict[str, Any]]:
        filters = json.dumps({"label": [f"{label}={value}"]})
        response = await self._send(
            "GET", "/containers/json", params={"all": "1", "filters": filters}
        )
        return response.json()

    async def _send(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        try:
            return await send(self._http, method, url, **kwargs)
        except OpenSandboxError as exc:
            raise OpenSandboxError(f"sandbox daemon at {self.address}: {exc}") from exc
