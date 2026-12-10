import json
import logging
from contextlib import asynccontextmanager

import anyio
import httpx
from mcp.server.fastmcp.exceptions import ToolError

from .files import attachment_url, check_archive, read_bounded
from .settings import ModelArtifact, Profile

logger = logging.getLogger(__name__)


class DataMall:
    def __init__(
        self, profile: Profile, user_token: str, group_token: str, transport=None
    ):
        if not all(
            token
            and token.isascii()
            and not any(c.isspace() or c == ";" for c in token)
            for token in (user_token, group_token)
        ):
            raise ValueError("Configure both DataMall credentials")
        self.profile = profile
        self.facade_headers = {"Cookie": f"x-jwt-auth={user_token}"}
        self.compute_headers = {
            **self.facade_headers,
            "x-jwt-models-execution": group_token,
        }
        self.transport = transport

    @asynccontextmanager
    async def client(self):
        async with httpx.AsyncClient(
            transport=self.transport, timeout=60, trust_env=False
        ) as client:
            try:
                yield client
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                logger.warning(
                    "[DATAMALL] project=%d http_status=%d",
                    self.profile.project_id,
                    code,
                )
                raise ToolError(f"Upstream returned HTTP {code}") from None
            except httpx.RequestError:
                raise ToolError(
                    "Upstream connection failed; check state before repeating a write"
                ) from None

    async def request(self, method, url, headers=None, **kwargs):
        async with self.client() as client:
            response = await client.request(method, url, headers=headers, **kwargs)
            response.raise_for_status()
            try:
                data = response.json()
            except ValueError:
                data = None
            if not isinstance(data, dict):
                raise ToolError("Expected an upstream JSON object")
            return data

    async def upload(self, source_url, name):
        url = attachment_url(source_url, self.profile.attachment_read_prefixes)
        async with self.client() as client:
            raw = await read_bounded(client, url, {}, self.profile.max_bytes)
        await anyio.to_thread.run_sync(check_archive, raw, self.profile.max_bytes)
        result = await self.request(
            "POST",
            f"{self.profile.facade_url}/datasets/",
            self.facade_headers,
            data={"name": name},
            files={"file": ("dataset.zip", raw, "application/zip")},
        )
        return {"dataset_id": upstream_id(result)}

    def destination(self, url):
        return attachment_url(url, [self.profile.attachment_write_prefix])

    async def transfer(
        self, source, headers, destination, model: ModelArtifact | None = None
    ):
        target = self.destination(destination)
        async with self.client() as client:
            raw = await read_bounded(client, source, headers, self.profile.max_bytes)
        await anyio.to_thread.run_sync(
            check_archive, raw, self.profile.max_bytes, model
        )
        async with self.client() as client:
            response = await client.put(
                target, content=raw, headers={"Content-Type": "application/zip"}
            )
            response.raise_for_status()
        return {"bytes_written": len(raw)}

    async def dataset(self, dataset_id, destination, model=None):
        url = f"{self.profile.facade_url}/datasets/{dataset_id}/download"
        result = await self.transfer(url, self.facade_headers, destination, model)
        return {"dataset_id": dataset_id, **result}

    @property
    def executions(self):
        return f"{self.profile.computing_url}/executions/{self.profile.project_id}"

    async def start(self, name, dataset_id):
        calculation = allowed(self.profile.calculations, name, "calculation")
        path = f"{self.profile.facade_url}/projects/{self.profile.project_id}/datasets/{dataset_id}"
        bound = await self.request("PUT", path, self.facade_headers)
        upstream_id(bound, dataset_id)
        form = {
            "image": calculation.image,
            "registry": calculation.registry,
            "timeout": str(calculation.timeout),
            "input_path": "/input",
            "output_path": "/output",
            "config_path": "/config.json",
        }
        config = json.dumps(
            {"dataset_id": dataset_id, "data_directory": f"/input/data/{dataset_id}"}
        )
        result = await self.request(
            "POST",
            self.executions,
            self.compute_headers,
            data=form,
            files={"config_file": ("config.json", config, "application/json")},
        )
        return {"execution_id": upstream_id(result), "status": upstream_status(result)}

    async def status(self, execution_id):
        result = await self.request(
            "GET", f"{self.executions}/{execution_id}", self.compute_headers
        )
        return {
            "execution_id": upstream_id(result, execution_id),
            "status": upstream_status(result),
        }

    async def output(self, execution_id, destination):
        self.destination(destination)
        result = await self.status(execution_id)
        if result["status"] != "Succeeded":
            raise ToolError(
                f"Calculation has no successful result (status: {result['status']})"
            )
        archive = await self.transfer(
            f"{self.executions}/{execution_id}/download",
            self.compute_headers,
            destination,
        )
        return {**result, **archive}

    async def service(self, name, *, place):
        service = allowed(self.profile.services, name, "service")
        project = self.profile.project_id
        url = f"{self.profile.kube_url}/additional-software/{project}/{service.id}"
        if place:
            result = await self.request(
                "PUT",
                url,
                json={**service.model_dump(), "additional_software_type": name},
            )
            return {
                "service_id": upstream_id(result, service.id),
                "project_id": project,
            }
        result = await self.request("GET", url, params={"skip_cache": "true"})
        if result.get("project_id") != project:
            raise ToolError("Unexpected DataMall project")
        return {
            "service_id": upstream_id(result, service.id),
            "project_id": project,
            "status": upstream_status(result),
        }


def allowed(items, name, kind):
    if name not in items:
        raise ToolError(f"Unknown configured {kind}")
    return items[name]


def upstream_id(data, expected=None):
    value = data.get("id")
    if (
        not isinstance(value, int)
        or isinstance(value, bool)
        or value <= 0
        or (expected is not None and value != expected)
    ):
        raise ToolError("Unexpected upstream object ID")
    return value


def upstream_status(data):
    status = data.get("status")
    if not isinstance(status, str) or not status.strip():
        raise ToolError("Missing upstream status")
    return status
