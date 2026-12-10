"""MCP readiness probe: initialize, then tools/list over streamable-http (stdlib only).

    python3 /probe/readiness_probe.py TOOL [TOOL ...]

Exit 0 only when the server answers `initialize` and lists exactly the given tools, compared as whole names.
The answer may be plain JSON or SSE framing.

Calls `http://127.0.0.1:$PORT/mcp` (`PROBE_URL` overrides it, for tests). Sends the first non-wildcard
MCP_ALLOWED_HOSTS entry as Host (else 127.0.0.1:$PORT), so the allow-list needs no loopback entry.
Works in both stateful mode (closes `Mcp-Session-Id` with DELETE so probes do not pile up) and stateless
HTTP mode (`MCP_STATELESS_HTTP=true`, where `Mcp-Session-Id` is absent and no DELETE is sent).
"""

import json
import os
import sys
import urllib.request

PORT = os.environ.get("PORT", "8080")
BASE = os.environ.get("PROBE_URL", f"http://127.0.0.1:{PORT}/mcp")
HEADERS = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}


def probe_url() -> str:
    port = os.environ.get("PORT", PORT)
    return os.environ.get("PROBE_URL", f"http://127.0.0.1:{port}/mcp")


def probe_host() -> str:
    port = os.environ.get("PORT", PORT)
    for entry in os.environ.get("MCP_ALLOWED_HOSTS", "").split(","):
        entry = entry.strip()
        if entry and "*" not in entry:
            return entry
    return f"127.0.0.1:{port}"


def post(payload: dict, session: str | None = None) -> tuple[str | None, str]:
    headers = {**HEADERS, "Host": probe_host()}
    if session:
        headers["Mcp-Session-Id"] = session
    request = urllib.request.Request(probe_url(), data=json.dumps(payload).encode(), headers=headers, method="POST")
    with urllib.request.urlopen(request, timeout=8) as reply:
        raw_session = reply.headers.get("Mcp-Session-Id")
        session_id = raw_session.strip() if raw_session else ""
        return (session_id or None), reply.read().decode("utf-8", "replace")


def _jsonrpc_messages(body: str) -> list[dict]:
    messages: list[dict] = []
    for line in body.splitlines():
        text = line[5:].strip() if line.startswith("data:") else line.strip()
        if text.startswith("{"):
            try:
                parsed = json.loads(text)
            except Exception:
                continue
            if isinstance(parsed, dict):
                messages.append(parsed)
    return messages


def has_result(body: str) -> bool:
    return any("result" in msg and "error" not in msg for msg in _jsonrpc_messages(body))


def tool_names(body: str) -> set[str]:
    for msg in _jsonrpc_messages(body):
        try:
            return {tool["name"] for tool in msg["result"]["tools"]}
        except Exception:
            pass
    return set()


def main(expected: set[str]) -> int:
    if not expected:
        return 2
    session: str | None = None
    try:
        session, init_body = post(
            {
                "jsonrpc": "2.0",
                "id": "k8s-ready-1",
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "k8s-readiness", "version": "0.0.0"},
                },
            }
        )
        if not has_result(init_body):
            return 1
        try:  # notifications/initialized is fire-and-forget
            post({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}, session=session)
        except Exception:
            pass
        _, listing = post({"jsonrpc": "2.0", "id": "k8s-ready-2", "method": "tools/list", "params": {}}, session=session)
        return 0 if tool_names(listing) == expected else 1
    except Exception:
        return 1
    finally:
        if session:
            try:
                headers = {"Mcp-Session-Id": session, "Host": probe_host()}
                urllib.request.urlopen(urllib.request.Request(probe_url(), headers=headers, method="DELETE"), timeout=3)
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main(set(sys.argv[1:])))
