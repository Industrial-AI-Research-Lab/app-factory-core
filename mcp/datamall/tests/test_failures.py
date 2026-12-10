from pathlib import Path

import httpx
import pytest
from mcp.shared.memory import create_connected_server_and_client_session

from datamall.settings import Profile
from test_contract import Contract, server


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.parametrize("name", ["oil", "platform"])
def test_example_is_a_valid_profile(name):
    path = Path(__file__).parents[1] / "profiles" / f"{name}.example.json"
    profile = Profile.model_validate_json(path.read_bytes())
    assert profile.project_id == {"platform": 2, "oil": 4}[name]
    assert profile.attachment_write_prefix.endswith(f"/{name}/")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "case, error",
    [
        ("denied_bind", "HTTP 403"),
        ("bad_digest_source", "exactly one"),
        ("rejected_put", "HTTP 403"),
        ("small_limit", "size limit"),
        ("invalid_zip", "ZIP"),
        ("invalid_id", "upstream object ID"),
        ("expired_get", "HTTP 403"),
        ("unapproved_calculator", "Unknown configured calculation"),
        ("foreign_destination", "outside"),
    ],
)
async def test_failed_operation_returns_specific_error_and_stops(case, error):
    c = Contract(4)
    cfg = c.config()
    original = c.handle
    if case == "small_limit":
        cfg["max_bytes"] = len(c.raw) - 1
    if case == "bad_digest_source":
        cfg["models"]["demo"]["member"] = "absent.bin"
    if case == "invalid_zip":
        c.raw = b"not a zip"

    def handler(request):
        if (
            (case == "denied_bind" and request.method == "PUT")
            or (case == "expired_get" and request.method == "GET")
            or (case == "rejected_put" and request.url.host == "objects.test")
        ):
            return httpx.Response(403, text="private-upstream-body")
        if case == "invalid_id" and request.method == "POST":
            return httpx.Response(200, json={"id": None})
        return original(request)

    c.handle = handler
    tool = "upload_dataset"
    args = {"name": "archive", "source_url": c.get_url}
    if case in {"denied_bind", "unapproved_calculator"}:
        tool = "start_calculation"
        args = {
            "dataset_id": 7,
            "calculation": "pressure" if case == "denied_bind" else "unlisted",
        }
    if case in {"bad_digest_source", "rejected_put", "foreign_destination"}:
        tool = "get_model_weights"
        args = {"model": "demo", "destination_url": c.put_url}
        if case == "foreign_destination":
            args["destination_url"] = c.put_url.replace("/4/", "/2/")
    async with create_connected_server_and_client_session(
        server(c, cfg)._mcp_server
    ) as session:
        result = await session.call_tool(tool, args)
        assert result.isError
        message = result.content[0].text
        assert error in message
        assert (
            "private-upstream-body" not in message and "X-Amz-Signature" not in message
        )
        assert c.uploads == []
        if case in {
            "denied_bind",
            "small_limit",
            "invalid_zip",
            "expired_get",
            "unapproved_calculator",
            "foreign_destination",
        }:
            assert not any(method == "POST" for method, _ in c.history)
