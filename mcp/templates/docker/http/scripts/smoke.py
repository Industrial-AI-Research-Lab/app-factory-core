#!/usr/bin/env python3
"""Smoke: JSON-RPC initialize + tools/list + tools/call (AppFactory legacy http)."""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request

ENDPOINT = "http://127.0.0.1:18080/mcp"
_CONNECT_ATTEMPTS = 20
_CONNECT_SLEEP_S = 0.5


def _rpc(method: str, params: dict | None = None, req_id: int = 1) -> dict:
    payload = {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": method,
        "params": params or {},
    }
    req = urllib.request.Request(
        ENDPOINT,
        data=json.dumps(payload).encode("utf-8"),
        headers={"content-type": "application/json", "accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    if "error" in body:
        raise RuntimeError(f"RPC error for {method}: {body['error']}")
    result = body.get("result")
    if not isinstance(result, dict):
        raise RuntimeError(f"invalid result for {method}: {body!r}")
    return result


def _rpc_ready(method: str, params: dict | None = None, req_id: int = 1) -> dict:
    """Retry connect until the container accepts TCP (compose up -d race)."""
    last: BaseException | None = None
    for _ in range(_CONNECT_ATTEMPTS):
        try:
            return _rpc(method, params, req_id=req_id)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            last = exc
            time.sleep(_CONNECT_SLEEP_S)
    assert last is not None
    raise last


def main() -> None:
    try:
        _rpc_ready("initialize", {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "smoke", "version": "1.0.0"},
        })
        listed = _rpc("tools/list", {}, req_id=2)
        tools = listed.get("tools") or []
        names = {t.get("name") for t in tools if isinstance(t, dict)}
        if "hello_world" not in names:
            raise SystemExit(f"hello_world missing; tools={sorted(names)}")

        bare = _rpc("tools/call", {"name": "hello_world", "arguments": {}}, req_id=3)
        bare_text = str(bare.get("text") or "")
        if "Hello" not in bare_text:
            raise SystemExit(f"unexpected bare reply: {bare!r}")

        named = _rpc(
            "tools/call",
            {"name": "hello_world", "arguments": {"name": "AppFactory"}},
            req_id=4,
        )
        named_text = str(named.get("text") or "")
        if "AppFactory" not in named_text:
            raise SystemExit(f"unexpected named reply: {named!r}")

        print("smoke_ok legacy-http hello_world")
    except (urllib.error.URLError, TimeoutError, RuntimeError, SystemExit, ConnectionError) as exc:
        print(f"smoke_failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
