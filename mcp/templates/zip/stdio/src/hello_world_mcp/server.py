"""Minimal MCP server: stdio + tool hello_world.

AppFactory Discover mode: stdio (image → docker run --rm -i).
"""

from __future__ import annotations

import argparse

from mcp.server.fastmcp import FastMCP

mcp = FastMCP("hello-world")


@mcp.tool()
def hello_world(name: str = "world") -> str:
    """Return a greeting. Optional name defaults to world."""
    return f"Hello, {name}!"


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="hello_world_mcp")
    parser.add_argument(
        "--transport",
        default="stdio",
        choices=("stdio",),
        help="MCP transport (AppFactory mode: stdio)",
    )
    parser.parse_args(argv)
    mcp.run(transport="stdio")
