#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import subprocess
import sys
import threading
from contextlib import AsyncExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

import os

# Compose publishes 18080; host-run server uses PORT (default 8080).
_SMOKE_BASE = os.environ.get("SMOKE_BASE", "http://127.0.0.1:18080").rstrip("/")
ENDPOINT = f"{_SMOKE_BASE}/mcp"
PING_URL = f"{_SMOKE_BASE}/ping"
OBJECT_PORT = int(os.environ.get("SMOKE_OBJECT_PORT", "18765"))
# Inside Docker use host.docker.internal; host-run server uses 127.0.0.1.
HOST_OBJECT_ORIGIN = os.environ.get(
    "SMOKE_OBJECT_ORIGIN",
    f"http://host.docker.internal:{OBJECT_PORT}",
).rstrip("/")
_CONNECT_ATTEMPTS = 20
_CONNECT_SLEEP_S = 0.5

_STORE: dict[str, bytes] = {}


class _ObjectHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        return

    def do_GET(self) -> None:
        if self.path.startswith("/oversize"):
            limit = int(self.headers.get("X-Oversize-Bytes", "2048"))
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(limit))
            self.end_headers()
            chunk = b"x" * 1024
            sent = 0
            while sent < limit:
                piece = chunk[: max(0, limit - sent)]
                self.wfile.write(piece)
                sent += len(piece)
            return
        body = _STORE.get(self.path)
        if body is None:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        _STORE[self.path] = body
        self.send_response(200)
        self.end_headers()


def _start_object_server() -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", OBJECT_PORT), _ObjectHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def _tool_text(result: object) -> str:
    parts: list[str] = []
    for block in getattr(result, "content", None) or []:
        text = getattr(block, "text", None)
        parts.append(text if isinstance(text, str) else str(block))
    return "\n".join(parts).strip()


async def _ping() -> None:
    import urllib.request

    with urllib.request.urlopen(PING_URL, timeout=5) as response:
        body = response.read().decode("ascii")
        if response.status != 200 or body != "ok":
            raise SystemExit(f"ping failed: status={response.status} body={body!r}")


async def _run_mcp_checks() -> None:
    payload = b"repo2mcp-smoke-payload"
    digest = hashlib.sha256(payload).hexdigest()
    _STORE["/in.bin"] = payload
    _STORE.pop("/out.bin", None)

    async with AsyncExitStack() as stack:
        read, write, _ = await stack.enter_async_context(
            streamablehttp_client(ENDPOINT, timeout=30.0)
        )
        session = await stack.enter_async_context(ClientSession(read, write))
        await session.initialize()

        listed = await session.list_tools()
        names = {t.name for t in listed.tools}
        if "hello_world" not in names or "copy_by_url" not in names:
            raise SystemExit(f"tools missing; tools={sorted(names)}")

        bare = await session.call_tool("hello_world", {})
        if "Hello" not in _tool_text(bare):
            raise SystemExit(f"unexpected hello reply: {_tool_text(bare)!r}")

        named = await session.call_tool("hello_world", {"name": "AppFactory"})
        if "AppFactory" not in _tool_text(named):
            raise SystemExit(f"unexpected named hello: {_tool_text(named)!r}")

        copied = await session.call_tool(
            "copy_by_url",
            {
                "input_url": f"{HOST_OBJECT_ORIGIN}/in.bin",
                "output_url": f"{HOST_OBJECT_ORIGIN}/out.bin",
                "expected_sha256": digest,
            },
        )
        text = _tool_text(copied)
        if payload.hex() in text or "repo2mcp-smoke-payload" in text:
            raise SystemExit("copy_by_url returned payload bytes in chat text")
        meta = json.loads(text)
        if meta.get("sha256") != digest or meta.get("size_bytes") != len(payload):
            raise SystemExit(f"bad copy metadata: {meta!r}")
        if _STORE.get("/out.bin") != payload:
            raise SystemExit("uploaded bytes mismatch")


async def _run_default() -> None:
    server = _start_object_server()
    try:
        last: BaseException | None = None
        for _ in range(_CONNECT_ATTEMPTS):
            try:
                await _ping()
                await _run_mcp_checks()
                print("smoke_ok repo2mcp ping hello_world copy_by_url")
                return
            except SystemExit:
                raise
            except Exception as exc:
                last = exc
                await asyncio.sleep(_CONNECT_SLEEP_S)
        assert last is not None
        raise last
    finally:
        server.shutdown()


def _run_model_oversize() -> None:
    server = _start_object_server()
    try:
        model_url = f"{HOST_OBJECT_ORIGIN}/oversize"
        cmd = [
            "docker",
            "compose",
            "run",
            "--rm",
            "-e",
            f"MODEL_URL={model_url}",
            "-e",
            "MAX_MODEL_BYTES=1024",
            "-e",
            f"OBJECT_STORAGE_ALLOWED_ORIGINS={HOST_OBJECT_ORIGIN}",
            "-e",
            "ALLOW_INSECURE_OBJECT_STORAGE=true",
            "repo2mcp-wrap",
        ]
        proc = subprocess.run(
            cmd,
            cwd=Path(__file__).resolve().parent.parent,
            capture_output=True,
            text=True,
            check=False,
        )
        combined = f"{proc.stdout}\n{proc.stderr}"
        if proc.returncode == 0:
            raise SystemExit("expected non-zero exit for MODEL oversize")
        if "[MODEL_BOOTSTRAP]" not in combined:
            raise SystemExit(f"missing [MODEL_BOOTSTRAP] in logs:\n{combined}")
        print("smoke_ok repo2mcp model_oversize")
    finally:
        server.shutdown()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--check-model-oversize",
        action="store_true",
        help="compose run with oversized MODEL_URL (needs docker)",
    )
    args = parser.parse_args()
    try:
        if args.check_model_oversize:
            _run_model_oversize()
        else:
            asyncio.run(_run_default())
    except Exception as exc:
        print(f"smoke_failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
