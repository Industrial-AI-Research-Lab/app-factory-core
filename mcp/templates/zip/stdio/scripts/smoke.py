#!/usr/bin/env python3
"""Smoke: list_tools + call hello_world over stdio via docker run -i."""

from __future__ import annotations

import asyncio
import shutil
import subprocess
import sys
from contextlib import AsyncExitStack
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

ROOT = Path(__file__).resolve().parents[1]
IMAGE = "mcp-hello-world-zip-stdio:local"


def _ensure_image() -> None:
    if not shutil.which("docker"):
        raise SystemExit("docker not found on PATH")
    inspect = subprocess.run(
        ["docker", "image", "inspect", IMAGE],
        capture_output=True,
        check=False,
    )
    if inspect.returncode == 0:
        return
    build = subprocess.run(
        ["docker", "compose", "build"],
        cwd=ROOT,
        check=False,
    )
    if build.returncode != 0:
        raise SystemExit("docker compose build failed")


async def _run() -> None:
    _ensure_image()
    params = StdioServerParameters(
        command="docker",
        args=["run", "--rm", "-i", IMAGE],
    )
    async with AsyncExitStack() as stack:
        read, write = await stack.enter_async_context(stdio_client(params))
        session = await stack.enter_async_context(ClientSession(read, write))
        await session.initialize()

        listed = await session.list_tools()
        names = {t.name for t in listed.tools}
        if "hello_world" not in names:
            raise SystemExit(f"hello_world missing; tools={sorted(names)}")

        bare = await session.call_tool("hello_world", {})
        bare_text = _tool_text(bare)
        if "Hello" not in bare_text:
            raise SystemExit(f"unexpected bare reply: {bare_text!r}")

        named = await session.call_tool("hello_world", {"name": "AppFactory"})
        named_text = _tool_text(named)
        if "AppFactory" not in named_text:
            raise SystemExit(f"unexpected named reply: {named_text!r}")

    print("smoke_ok stdio hello_world")


def _tool_text(result: object) -> str:
    parts: list[str] = []
    for block in getattr(result, "content", None) or []:
        text = getattr(block, "text", None)
        parts.append(text if isinstance(text, str) else str(block))
    return "\n".join(parts).strip()


def main() -> None:
    try:
        asyncio.run(_run())
    except Exception as exc:
        print(f"smoke_failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
