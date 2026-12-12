import hmac
import logging
import os
from typing import Any

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from starlette.datastructures import Headers
from starlette.responses import JSONResponse

from protollm_text.schema import ChunkSize, SourceId, Text
from protollm_text.splitting import split_text, splitter_class

logger = logging.getLogger(__name__)


class RequireToken:
    def __init__(self, app, token):
        self.app = app
        self.token = token

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"] != "/ping":
            provided = Headers(scope=scope).get("authorization", "")
            if not hmac.compare_digest(
                provided.encode(), f"Bearer {self.token}".encode()
            ):
                response = JSONResponse({"error": "Unauthorized"}, status_code=401)
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)


def create_app(*, access_token):
    if not isinstance(access_token, str) or not access_token.strip():
        raise ValueError("MCP_ACCESS_TOKEN must be configured")
    splitter_class()
    mcp = FastMCP(
        "protollm-text",
        host="0.0.0.0",
        stateless_http=True,
        json_response=True,
        max_request_body_size=1048576,
    )

    @mcp.custom_route("/ping", methods=["GET"])
    async def ping(_request):
        return JSONResponse({"status": "ok"})

    @mcp.tool(
        description=(
            "Split supplied text into fragments using ProtoLLM without model or network calls. "
            "Use chunk IDs as references when analysing the document. Whitespace may be trimmed. "
            "Identical inputs and component version produce identical chunks."
        )
    )
    async def protollm_split_text(
        text: Text, source_id: SourceId, chunk_size: ChunkSize
    ) -> dict[str, Any]:
        try:
            result = await anyio.to_thread.run_sync(
                split_text, text, source_id, chunk_size
            )
        except ValueError:
            raise ToolError("Invalid text splitting input") from None
        logger.info(
            "[PROTOLLM_SPLIT] input_chars=%d chunks=%d version=%s",
            len(text),
            len(result["chunks"]),
            result["protollm_version"],
        )
        return result

    app = mcp.streamable_http_app()
    app.add_middleware(RequireToken, token=access_token)
    return app


def app_from_env():
    return create_app(access_token=os.environ.get("MCP_ACCESS_TOKEN"))
