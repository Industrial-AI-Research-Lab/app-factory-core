import hashlib
import io
import json
from zipfile import ZipFile

import httpx
import pytest
from mcp.shared.memory import create_connected_server_and_client_session

WEIGHTS = b"synthetic weights"
DIGEST = hashlib.sha256(WEIGHTS).hexdigest()


def archive():
    buf = io.BytesIO()
    with ZipFile(buf, "w") as writer:
        writer.writestr("weights.bin", WEIGHTS)
        writer.writestr("measurements.csv", b"pressure\n10\n")
    return buf.getvalue()


@pytest.fixture
def anyio_backend():
    return "asyncio"


class Contract:
    def __init__(self, project):
        self.project = project
        self.raw = archive()
        self.uploads = []
        self.history = []
        self.state = "Succeeded"
        self.store = f"https://objects.test/bucket/presigned_tool/{project}/"
        self.get_url = self.store + "run/source.zip?X-Amz-Signature=fixture"
        self.put_url = self.store + "run/output.zip?X-Amz-Signature=fixture"

    def config(self):
        return {
            "project_id": self.project,
            "facade_url": "https://facade.test/base",
            "computing_url": "https://compute.test/base",
            "kube_url": "https://kube.test/base",
            "attachment_read_prefixes": [self.store],
            "attachment_write_prefix": self.store,
            "models": {
                "demo": {"dataset_id": 7, "member": "weights.bin", "sha256": DIGEST}
            },
            "calculations": {"pressure": {"image": "pressure:v1"}},
            "services": {
                "well": {
                    "id": 4,
                    "image": "well:v1",
                    "service_port": 80,
                    "service_target_port": 9000,
                }
            },
        }

    def handle(self, req):
        method, path = req.method, req.url.path
        self.history.append((method, path))
        if req.url.host == "objects.test":
            assert (
                "cookie" not in req.headers
                and "x-jwt-models-execution" not in req.headers
            )
            if method == "GET":
                return httpx.Response(200, content=self.raw)
            assert method == "PUT" and req.headers["content-type"] == "application/zip"
            self.uploads.append(req.content)
            return httpx.Response(200)
        if req.url.host != "kube.test":
            assert req.headers["cookie"] == f"x-jwt-auth=user-{self.project}"
        root = f"/base/projects/{self.project}/datasets/7"
        execution = f"/base/executions/{self.project}"
        software = f"/base/additional-software/{self.project}/4"
        if (method, path) == ("POST", "/base/datasets/"):
            assert self.raw in req.content and b'name="name"' in req.content
            return httpx.Response(200, json={"id": 7})
        if (method, path) == ("GET", "/base/datasets/7/download"):
            return httpx.Response(200, content=self.raw)
        if (method, path) == ("PUT", root):
            return httpx.Response(200, json={"id": 7})
        if req.url.host == "compute.test":
            assert req.headers["x-jwt-models-execution"] == f"group-{self.project}"
            if (method, path) == ("POST", execution):
                assert ("PUT", root) in self.history
                for value in (b'name="config_file"', b"pressure:v1", b"/input/data/7"):
                    assert value in req.content
                return httpx.Response(200, json={"id": 11, "status": "Pending"})
            if (method, path) == ("GET", execution + "/11"):
                return httpx.Response(200, json={"id": 11, "status": self.state})
            if (method, path) == ("GET", execution + "/11/download"):
                return httpx.Response(200, content=self.raw)
        if (method, path) == ("PUT", software):
            body = json.loads(req.content)
            assert body == {
                "id": 4,
                "image": "well:v1",
                "additional_software_type": "well",
                "service_port": 80,
                "service_target_port": 9000,
            }
            return httpx.Response(201, json=body)
        if (method, path) == ("GET", software):
            return httpx.Response(
                200, json={"id": 4, "project_id": self.project, "status": "Running"}
            )
        raise AssertionError((method, path))


def server(c, config=None):
    from datamall.server import create_server
    from datamall.settings import Profile

    return create_server(
        Profile.model_validate(config or c.config()),
        user_token=f"user-{c.project}",
        group_token=f"group-{c.project}",
        transport=httpx.MockTransport(c.handle),
    )


async def call(session, tool_name, **args):
    result = await session.call_tool(tool_name, args)
    assert not result.isError, result.content
    return json.loads(result.content[0].text)


@pytest.mark.anyio
@pytest.mark.parametrize("project", [2, 4], ids=["platform", "oil"])
async def test_two_profiles_exchange_files_compute_and_place_service(project):
    c = Contract(project)
    async with create_connected_server_and_client_session(
        server(c)._mcp_server
    ) as session:
        assert len((await session.list_tools()).tools) == 8
        dataset = await call(
            session, "upload_dataset", source_url=c.get_url, name="measurements"
        )
        assert dataset["dataset_id"] == 7
        dest = {"destination_url": c.put_url}
        await call(session, "download_dataset", dataset_id=7, **dest)
        weights = await call(session, "get_model_weights", model="demo", **dest)
        assert weights["sha256"] == DIGEST
        run = await call(
            session, "start_calculation", calculation="pressure", dataset_id=7
        )
        assert run == {"execution_id": 11, "status": "Pending"}
        status = await call(session, "calculation_status", execution_id=11)
        assert status["status"] == "Succeeded"
        await call(session, "download_calculation_result", execution_id=11, **dest)
        assert c.uploads == [c.raw] * 3
        placed = await call(session, "place_service", service="well")
        assert placed["service_id"] == 4
        state = await call(session, "service_status", service="well")
        assert state["status"] == "Running"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "failure", ["digest", "unknown service", "failed run", "foreign storage"]
)
async def test_failure_stops_before_side_effect(failure):
    c = Contract(4)
    cfg = c.config()
    cfg["models"]["demo"]["sha256"] = "0" * 64
    c.state = "Failed"
    attempts = {
        "digest": (
            "get_model_weights",
            {"model": "demo", "destination_url": c.put_url},
        ),
        "unknown service": ("place_service", {"service": "other"}),
        "failed run": (
            "download_calculation_result",
            {"execution_id": 11, "destination_url": c.put_url},
        ),
        "foreign storage": (
            "upload_dataset",
            {"source_url": "https://other.test/private", "name": "test"},
        ),
    }
    async with create_connected_server_and_client_session(
        server(c, cfg)._mcp_server
    ) as session:
        result = await session.call_tool(*attempts[failure])
        assert result.isError
        assert not c.uploads
        if failure in {"unknown service", "foreign storage"}:
            assert not c.history
        if failure == "failed run":
            assert all(not path.endswith("/download") for _, path in c.history)
