import pytest
from starlette.testclient import TestClient

from protollm_text.server import create_app


def rpc(client, method, params=None):
    response = client.post(
        "/mcp",
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params or {},
        },
        headers={
            "Authorization": "Bearer test-token",
            "Accept": "application/json, text/event-stream",
        },
    )
    assert response.status_code == 200
    return response.json()["result"]


def test_discovers_and_calls_only_split_tool_without_model_configuration():
    with TestClient(create_app(access_token="test-token")) as client:
        tools = rpc(client, "tools/list")["tools"]
        arguments = {
            "text": "Проверь насос. " * 20,
            "source_id": "note",
            "chunk_size": 80,
        }
        first = rpc(
            client,
            "tools/call",
            {"name": "protollm_split_text", "arguments": arguments},
        )
        second = rpc(
            client,
            "tools/call",
            {"name": "protollm_split_text", "arguments": arguments},
        )
    assert [t["name"] for t in tools] == ["protollm_split_text"]
    assert tools[0]["inputSchema"]["properties"]["chunk_size"]["minimum"] == 64
    assert first["isError"] is False
    assert first["structuredContent"] == second["structuredContent"]
    assert len(first["structuredContent"]["chunks"]) > 1


@pytest.mark.parametrize("value", [True, "80", 0, 8193, None])
def test_invalid_chunk_size_returns_mcp_error(value):
    with TestClient(create_app(access_token="test-token")) as client:
        result = rpc(
            client,
            "tools/call",
            {
                "name": "protollm_split_text",
                "arguments": {
                    "text": "Текст",
                    "source_id": "note",
                    "chunk_size": value,
                },
            },
        )
    assert result["isError"] is True


@pytest.mark.parametrize("token", [None, "", "   "])
def test_rejects_missing_access_token(token):
    with pytest.raises(ValueError):
        create_app(access_token=token)


@pytest.mark.parametrize("header", ["", "Bearer wrong"])
def test_requires_token_for_mcp_but_not_health(header):
    with TestClient(create_app(access_token="test-token")) as client:
        assert client.get("/ping").json() == {"status": "ok"}
        response = client.post("/mcp", headers={"Authorization": header}, json={})
    assert response.status_code == 401
