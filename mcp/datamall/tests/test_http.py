import json

import httpx
import pytest

from test_contract import Contract


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
async def test_container_factory_discovers_tools_from_its_environment(monkeypatch):
    from uvicorn.importer import import_from_string

    fixture = Contract(2)
    monkeypatch.setenv("DATAMALL_PROFILE_JSON", json.dumps(fixture.config()))
    monkeypatch.setenv("MCP_ACCESS_TOKEN", "platform-only")
    monkeypatch.setenv("DATAMALL_USER_TOKEN", "fixture-user")
    monkeypatch.setenv("DATAMALL_GROUP_TOKEN", "fixture-group")
    app = import_from_string("datamall.server:app_from_env")()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://adapter.test"
        ) as client:
            reply = await client.post(
                "/mcp",
                headers={
                    "Accept": "application/json, text/event-stream",
                    "Authorization": "Bearer platform-only",
                },
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
    tools = {item["name"]: item for item in reply.json()["result"]["tools"]}
    assert len(tools) == 8
    assert "well" in tools["place_service"]["description"]
    assert set(tools["place_service"]["inputSchema"]["properties"]) == {"service"}


@pytest.mark.anyio
async def test_streamable_http_requires_profile_token_and_calls_tool():
    from datamall.server import create_app
    from datamall.settings import Profile

    fixture = Contract(4)
    app = create_app(
        Profile.model_validate(fixture.config()),
        access_token="oil-only",
        user_token="user-4",
        group_token="group-4",
        transport=httpx.MockTransport(fixture.handle),
    )
    rpc = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "calculation_status", "arguments": {"execution_id": 11}},
    }
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://adapter.test"
        ) as client:
            headers = {"Accept": "application/json, text/event-stream"}
            for token in ("", "Bearer platform-only"):
                reply = await client.post(
                    "/mcp", headers={**headers, "Authorization": token}, json=rpc
                )
                assert reply.status_code == 401
            assert fixture.history == []
            headers["Authorization"] = "Bearer oil-only"
            reply = await client.post("/mcp", headers=headers, json=rpc)
            assert reply.status_code == 200
            assert reply.json()["result"]["structuredContent"]["status"] == "Succeeded"
