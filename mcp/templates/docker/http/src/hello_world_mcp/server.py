"""AppFactory legacy JSON-RPC HTTP MCP (Discover mode: http).

POST application/json to /mcp with methods initialize | tools/list | tools/call.
Matches AppFactory ExternalMCPClient._http_rpc / _normalize_http_result.
"""

from __future__ import annotations

import os
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from hello_world_mcp.tool import HELLO_WORLD_TOOL, hello_world

PORT = int(os.environ.get("PORT", "8080"))
PROTOCOL_VERSION = "2024-11-05"


def _ok(req_id: Any, result: dict[str, Any]) -> JSONResponse:
    return JSONResponse({"jsonrpc": "2.0", "id": req_id, "result": result})


def _err(req_id: Any, code: int, message: str) -> JSONResponse:
    return JSONResponse(
        {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}
    )


async def mcp_rpc(request: Request) -> Response:
    if request.method == "GET":
        # Health / probe — AppFactory uses POST only for RPC.
        return JSONResponse({"status": "ok", "transport": "legacy-http", "path": "/mcp"})

    try:
        body = await request.json()
    except Exception:
        return _err(None, -32700, "Parse error")

    if not isinstance(body, dict):
        return _err(None, -32600, "Invalid Request")

    req_id = body.get("id")
    method = body.get("method")
    params = body.get("params") or {}
    if not isinstance(params, dict):
        params = {}

    # Notifications have no id; acknowledge quietly.
    if req_id is None and isinstance(method, str) and method.startswith("notifications/"):
        return Response(status_code=204)

    if method == "initialize":
        return _ok(
            req_id,
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "hello-world", "version": "1.0.0"},
            },
        )

    if method == "tools/list":
        return _ok(req_id, {"tools": [HELLO_WORLD_TOOL]})

    if method == "tools/call":
        name = str(params.get("name") or "")
        args = params.get("arguments") or {}
        if not isinstance(args, dict):
            args = {}
        if name != "hello_world":
            return _err(req_id, -32601, f"Unknown tool: {name}")
        text = hello_world(str(args.get("name") or "world"))
        return _ok(
            req_id,
            {
                "content": [{"type": "text", "text": text}],
                "text": text,
            },
        )

    if method == "ping":
        return _ok(req_id, {})

    return _err(req_id, -32601, f"Method not found: {method}")


async def healthz(_: Request) -> JSONResponse:
    return JSONResponse({"ok": True})


app = Starlette(
    routes=[
        Route("/mcp", mcp_rpc, methods=["GET", "POST"]),
        Route("/healthz", healthz, methods=["GET"]),
    ]
)


def main() -> None:
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")


if __name__ == "__main__":
    main()
