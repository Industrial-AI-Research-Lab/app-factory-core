"""Minimal MCP server: Streamable HTTP + tool hello_world.

AppFactory ZIP / Discover mode: streamable-http
Endpoint: http://<host>:8080/mcp
"""

from __future__ import annotations

import argparse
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


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="hello_world_mcp")
    parser.add_argument(
        "--transport",
        default="streamable-http",
        choices=("streamable-http",),
        help="MCP transport (AppFactory mode: streamable-http)",
    )
    parser.parse_args(argv)
    mcp.run(transport="streamable-http")
