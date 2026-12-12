from __future__ import annotations

import argparse
import asyncio
import logging
import os

from mcp.server.fastmcp import FastMCP
from starlette.requests import Request
from starlette.responses import PlainTextResponse

from repo2mcp_wrap.model_bootstrap import model_bootstrap
from repo2mcp_wrap.settings import get_settings
from repo2mcp_wrap.tools import register_tools

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
# httpx INFO logs the full request URL, including presigned query secrets.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

PORT = int(os.environ.get("PORT", "8080"))

mcp = FastMCP(
    "repo2mcp-wrap",
    host="0.0.0.0",
    port=PORT,
)


@mcp.custom_route("/ping", methods=["GET"])
async def ping(_request: Request) -> PlainTextResponse:
    return PlainTextResponse("ok")


register_tools(mcp)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="repo2mcp_wrap")
    parser.add_argument(
        "--transport",
        default="streamable-http",
        choices=("streamable-http",),
        help="MCP transport (AppFactory mode: streamable-http)",
    )
    parser.parse_args(argv)
    get_settings()
    asyncio.run(model_bootstrap())
    mcp.run(transport="streamable-http")


if __name__ == "__main__":
    main()
