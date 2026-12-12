"""Minimal MCP server: Streamable HTTP + tool hello_world.

AppFactory Discover mode: streamable-http
Endpoint: http://<host>:8080/mcp
"""

from __future__ import annotations

import os

from mcp.server.fastmcp import FastMCP

PORT = int(os.environ.get("PORT", "8080"))

mcp = FastMCP(
    "hello-world",
    host="0.0.0.0",
    port=PORT,
)


@mcp.tool()
def hello_world(name: str = "world") -> str:
    """Return a greeting. Optional name defaults to world."""
    return f"Hello, {name}!"


def main() -> None:
    mcp.run(transport="streamable-http")
