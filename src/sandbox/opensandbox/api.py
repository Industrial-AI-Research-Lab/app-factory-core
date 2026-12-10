import asyncio
import json
import logging
import posixpath
import time
from contextlib import aclosing
from dataclasses import dataclass
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, List, Optional
from urllib.parse import urlencode
from uuid import uuid4

import httpx

from .command_stream import REQUEST_TIMEOUT_SECONDS, error_code, error_detail, stream_command

logger = logging.getLogger(__name__)

EXECD_PORT = 44772
POLL_SECONDS = 0.5
_PAGE_SIZE = 100
_DEAD_STATES = {"Failed", "Terminated", "Stopping", "Deleting"}
# Paused passes too: the Docker runtime pauses a sandbox while it snapshots it.
_TRANSIENT_STATES = {"Pending", "Paused"}


class OpenSandboxError(RuntimeError):
    pass


@dataclass(frozen=True)
class FileStream:
    """An open download; ``close`` must be awaited once the chunks are read or abandoned."""

    size: Optional[int]
    chunks: AsyncIterator[bytes]
    close: Callable[[], Awaitable[None]]


class OpenSandboxAPI:
    """The OpenSandbox server, and each sandbox's execd agent through the server proxy.

    ``client`` must have ``base_url`` set to the server's ``/v1`` root and carry
    the API key header.
    """

    def __init__(
        self, client: httpx.AsyncClient, *, clock: Callable[[], float] = time.monotonic
    ):
        self._http = client
        self._clock = clock

    async def aclose(self) -> None:
        await self._http.aclose()

    async def status_of(
        self, url: str, *, params: Optional[Dict[str, Any]] = None, timeout: float
    ) -> int:
        """The status a GET answers with, an error status included."""
        return (await self._http.get(url, params=params, timeout=timeout)).status_code

    async def list_sandboxes(self, metadata: Dict[str, str]) -> List[Dict[str, Any]]:
        return await self._list("/sandboxes", {"metadata": urlencode(metadata)})

    async def find_sandbox(self, metadata: Dict[str, str]) -> Optional[Dict[str, Any]]:
        return preferred_sandbox(await self.list_sandboxes(metadata), metadata)

    async def patch_metadata(self, sandbox_id: str, patch: Dict[str, Optional[str]]) -> None:
        """A JSON Merge Patch: None removes the key. The server keeps it in its own
        store, so a sandbox no longer matches a search for a label the patch removed."""
        await self._send("PATCH", f"/sandboxes/{sandbox_id}/metadata", json=patch)

    async def wait_while_transient(
        self, sandbox: Dict[str, Any], *, budget_seconds: float
    ) -> Optional[str]:
        """The sandbox's state once it is neither Pending nor Paused, or still one of
        them when the budget runs out; None if the sandbox is deleted meanwhile."""
        sandbox_id = str(sandbox["id"])
        state: Optional[str] = _state(sandbox)
        deadline = time.monotonic() + budget_seconds
        while state in _TRANSIENT_STATES and time.monotonic() < deadline:
            await asyncio.sleep(POLL_SECONDS)
            state = await self.sandbox_state(sandbox_id)
        return state

    async def removed_within(self, sandbox_id: str, seconds: float) -> bool:
        deadline = time.monotonic() + seconds
        while True:
            if await self.sandbox_state(sandbox_id) is None:
                return True
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(POLL_SECONDS)

    async def sandbox_state(self, sandbox_id: str) -> Optional[str]:
        """None once the server no longer has the sandbox."""
        response = await self._send("GET", f"/sandboxes/{sandbox_id}", missing_ok=True)
        return None if response.status_code == 404 else _state(response.json())

    async def newest_ready_snapshot(self, name: str) -> Optional[Dict[str, Any]]:
        return _newest(await self._list("/snapshots", {"name": name, "state": "Ready"}))

    async def create_sandbox(self, request: Dict[str, Any], *, budget_seconds: float) -> str:
        deadline = time.monotonic() + budget_seconds
        # The Docker runtime answers only once the sandbox has started, image pulls included.
        timeout = httpx.Timeout(REQUEST_TIMEOUT_SECONDS, read=budget_seconds)
        created = (await self._send("POST", "/sandboxes", json=request, timeout=timeout)).json()
        sandbox_id = str(created["id"])
        try:
            await self._wait_for(
                f"/sandboxes/{sandbox_id}",
                sandbox_id,
                created,
                "Running",
                max(0.0, deadline - time.monotonic()),
            )
        except (asyncio.CancelledError, Exception):
            try:
                await self.delete_sandbox(sandbox_id)
            except OpenSandboxError as exc:
                logger.warning(
                    "[OPENSANDBOX] could not remove sandbox=%s after creation did not finish: %s",
                    sandbox_id,
                    exc,
                )
            raise
        return sandbox_id

    async def delete_sandbox(self, sandbox_id: str) -> None:
        await self._send("DELETE", f"/sandboxes/{sandbox_id}", missing_ok=True)

    async def wait_for_agent(self, sandbox_id: str, *, budget_seconds: float) -> None:
        """The server reports a sandbox Running before execd inside it answers,
        most visibly right after a restore from a snapshot."""
        deadline = time.monotonic() + budget_seconds
        while True:
            try:
                response = await self._http.get(_execd_path(sandbox_id, "/ping"))
                if response.status_code == 200:
                    return
                detail = f"answered {response.status_code}"
            except httpx.HTTPError as exc:
                detail = str(exc)
            if time.monotonic() >= deadline:
                raise OpenSandboxError(
                    f"sandbox agent in {sandbox_id} not ready after {budget_seconds:g}s: {detail}"
                )
            await asyncio.sleep(POLL_SECONDS)

    async def create_snapshot(self, sandbox_id: str, name: str, *, budget_seconds: float) -> str:
        created = (
            await self._send("POST", f"/sandboxes/{sandbox_id}/snapshots", json={"name": name})
        ).json()
        snapshot_id = str(created["id"])
        await self._wait_for(
            f"/snapshots/{snapshot_id}", snapshot_id, created, "Ready", budget_seconds
        )
        return snapshot_id

    async def _wait_for(
        self,
        url: str,
        resource_id: str,
        current: Dict[str, Any],
        wanted: str,
        budget_seconds: float,
    ) -> None:
        deadline = time.monotonic() + budget_seconds
        while True:
            status = current.get("status") or {}
            state = status.get("state")
            if state == wanted:
                return
            if state in _DEAD_STATES:
                detail = status.get("message") or status.get("reason") or state
                raise OpenSandboxError(f"{resource_id} is {state}: {detail}")
            if time.monotonic() >= deadline:
                raise OpenSandboxError(
                    f"{resource_id} is still {state} after {budget_seconds:g}s"
                )
            await asyncio.sleep(POLL_SECONDS)
            current = (await self._send("GET", url)).json()

    async def _list(self, path: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        page = 1
        while True:
            body = (
                await self._send(
                    "GET", path, params={**params, "page": page, "pageSize": _PAGE_SIZE}
                )
            ).json()
            items.extend(body.get("items") or [])
            if not (body.get("pagination") or {}).get("hasNextPage"):
                return items
            page += 1

    async def run_command(
        self,
        sandbox_id: str,
        command: str,
        *,
        cwd: str,
        timeout_seconds: Optional[float],
        project_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        return await stream_command(
            self._http,
            _execd_path(sandbox_id, "/command"),
            command,
            cwd=cwd,
            timeout_seconds=timeout_seconds,
            clock=self._clock,
            sandbox_id=sandbox_id,
            project_id=project_id,
        )

    async def upload_file(
        self, sandbox_id: str, path: str, data: bytes, *, mode: Optional[int] = None
    ) -> None:
        metadata: Dict[str, Any] = {"path": path}
        if mode is not None:
            metadata["mode"] = mode
        files = [
            # execd answers "metadata file is missing" unless this part has a filename.
            ("metadata", ("metadata.json", json.dumps(metadata), "application/json")),
            ("file", (posixpath.basename(path) or "file", data, "application/octet-stream")),
        ]
        await self._send("POST", _execd_path(sandbox_id, "/files/upload"), files=files)

    async def upload_file_stream(
        self,
        sandbox_id: str,
        path: str,
        chunks: AsyncIterator[bytes],
        *,
        size: int | None = None,
    ) -> None:
        """Send one file to execd without buffering the multipart body."""
        boundary = f"AppFactory-{uuid4().hex}"
        # execd expects octal permission digits represented as a JSON number.
        metadata = json.dumps({"path": path, "mode": 644})
        prefix = (
            f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="metadata"; filename="metadata.json"\r\n'
            "Content-Type: application/json\r\n\r\n"
            f"{metadata}\r\n"
            f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="file"; filename="blob"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode()
        suffix = f"\r\n--{boundary}--\r\n".encode()
        headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}
        # The lifecycle proxy expects a multipart Content-Length when known.
        if size is not None:
            headers["Content-Length"] = str(len(prefix) + size + len(suffix))

        async def body() -> AsyncIterator[bytes]:
            yield prefix
            async for chunk in chunks:
                yield chunk
            yield suffix

        async with aclosing(body()) as content:
            await self._send(
                "POST",
                _execd_path(sandbox_id, "/files/upload"),
                content=content,
                headers=headers,
                follow_redirects=False,
            )

    async def download_file(self, sandbox_id: str, path: str) -> Optional[bytes]:
        response = await self._send_to_execd(
            "GET", sandbox_id, "/files/download", params={"path": path}
        )
        return None if response.status_code == 404 else response.content

    async def file_mode(self, sandbox_id: str, path: str) -> Optional[int]:
        response = await self._send_to_execd(
            "GET", sandbox_id, "/files/info", params={"path": path}
        )
        if response.status_code == 404:
            return None
        mode = ((response.json() or {}).get(path) or {}).get("mode")
        return mode if isinstance(mode, int) else None

    async def file_infos(
        self, sandbox_id: str, paths: List[str]
    ) -> Optional[Dict[str, Dict[str, Any]]]:
        """execd's info of each path, a symlink described as itself; None if any is missing."""
        response = await self._send_to_execd(
            "GET", sandbox_id, "/files/info", params=[("path", path) for path in paths]
        )
        return None if response.status_code == 404 else response.json()

    async def open_download(self, sandbox_id: str, path: str) -> Optional[FileStream]:
        url = _execd_path(sandbox_id, "/files/download")
        try:
            response = await self._http.send(
                self._http.build_request("GET", url, params={"path": path}), stream=True
            )
            if response.status_code < 300:
                length = response.headers.get("content-length", "")
                return FileStream(
                    int(length) if length.isdigit() else None,
                    response.aiter_bytes(),
                    response.aclose,
                )
            try:
                body = await response.aread()
            finally:
                await response.aclose()
        except httpx.HTTPError as exc:
            raise OpenSandboxError(f"GET {url}: {exc}") from exc
        if response.status_code == 404 and not error_code(body).endswith("SANDBOX_NOT_FOUND"):
            return None
        raise OpenSandboxError(f"GET {url} answered {response.status_code}: {error_detail(body)}")

    async def delete_file(self, sandbox_id: str, path: str) -> None:
        await self._send_to_execd("DELETE", sandbox_id, "/files", params={"path": path})

    async def list_directory(self, sandbox_id: str, path: str) -> List[Dict[str, Any]]:
        response = await self._send(
            "GET",
            _execd_path(sandbox_id, "/directories/list"),
            params={"path": path, "depth": 1},
        )
        entries = response.json()
        if not isinstance(entries, list):
            raise OpenSandboxError(f"listing {path} did not return a list")
        return entries

    async def sandbox_log(self, sandbox_id: str, *, tail_lines: int) -> Optional[str]:
        # Plain text, though the server deprecates it for the JSON form: that form
        # returns at most 100 lines, the log of only a few commands.
        response = await self._send(
            "GET",
            f"/sandboxes/{sandbox_id}/diagnostics/logs",
            missing_ok=True,
            params={"tail": tail_lines},
        )
        return None if response.status_code == 404 else response.text

    async def _send(
        self, method: str, url: str, *, missing_ok: bool = False, **kwargs: Any
    ) -> httpx.Response:
        return await send(self._http, method, url, missing_ok=missing_ok, **kwargs)

    async def _send_to_execd(
        self, method: str, sandbox_id: str, path: str, **kwargs: Any
    ) -> httpx.Response:
        """Returns execd's own 404, a missing path, but raises on the server's 404 for a
        sandbox it no longer has, so that never reads as a missing file."""
        url = _execd_path(sandbox_id, path)
        response = await self._send(method, url, missing_ok=True, **kwargs)
        if response.status_code == 404 and error_code(response.content).endswith(
            "SANDBOX_NOT_FOUND"
        ):
            raise OpenSandboxError(f"{method} {url} answered 404: {error_detail(response.content)}")
        return response


async def send(
    http: httpx.AsyncClient, method: str, url: str, *, missing_ok: bool = False, **kwargs: Any
) -> httpx.Response:
    try:
        response = await http.request(method, url, **kwargs)
    except httpx.HTTPError as exc:
        raise OpenSandboxError(f"{method} {url}: {exc}") from exc
    if response.status_code == 404 and missing_ok:
        return response
    if response.status_code >= 300:
        raise OpenSandboxError(
            f"{method} {url} answered {response.status_code}: {error_detail(response.content)}"
        )
    return response


def preferred_sandbox(
    items: List[Dict[str, Any]], metadata: Dict[str, str]
) -> Optional[Dict[str, Any]]:
    """The newest running sandbox, else the newest one in any state."""
    found = _newest([item for item in items if _state(item) == "Running"] or items)
    if len(items) > 1:
        logger.warning(
            "[OPENSANDBOX] %d sandboxes match %s — using %s (%s)",
            len(items),
            metadata,
            found["id"],
            _state(found),
        )
    return found


def _newest(items: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    return max(items, key=lambda item: str(item.get("createdAt") or ""), default=None)


def _state(item: Dict[str, Any]) -> str:
    return (item.get("status") or {}).get("state") or "Unknown"


def _execd_path(sandbox_id: str, path: str) -> str:
    return f"/sandboxes/{sandbox_id}/proxy/{EXECD_PORT}{path}"
