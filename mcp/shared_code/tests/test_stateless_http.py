
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import threading

import pytest

import mcp_transport
from mcp_transport import stateless_http_enabled
from mcp_transport.stateless import (
    MCP_STATELESS_HTTP_ENV,
    stateless_http_enabled as direct_stateless_http_enabled,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
PROBE_SCRIPT = REPO_ROOT / "infra" / "k8s" / "mcp" / "readiness_probe.py"


def test_stateless_http_enabled_is_reexported_from_package():
    assert stateless_http_enabled is direct_stateless_http_enabled
    assert "stateless_http_enabled" in mcp_transport.__all__


def test_stateless_http_defaults_to_false_when_unset(monkeypatch, caplog):
    monkeypatch.delenv(MCP_STATELESS_HTTP_ENV, raising=False)
    with caplog.at_level(logging.INFO, logger="mcp_transport.stateless"):
        assert stateless_http_enabled() is False
    assert "[MCP_TRANSPORT] stateless_http=False" in caplog.text


@pytest.mark.parametrize(
    "raw",
    ["1", "true", "TRUE", "True", "yes", "YES", "  true  ", "\t1\n", " yEs "],
)
def test_stateless_http_accepts_truthy_values(monkeypatch, caplog, raw):
    monkeypatch.setenv(MCP_STATELESS_HTTP_ENV, raw)
    with caplog.at_level(logging.INFO, logger="mcp_transport.stateless"):
        assert stateless_http_enabled() is True
    assert "[MCP_TRANSPORT] stateless_http=True" in caplog.text


@pytest.mark.parametrize(
    "raw",
    ["", "   ", "0", "false", "FALSE", "False", "no", "NO", "  false  ", "\t0\n", " nO "],
)
def test_stateless_http_accepts_falsy_values(monkeypatch, caplog, raw):
    monkeypatch.setenv(MCP_STATELESS_HTTP_ENV, raw)
    with caplog.at_level(logging.INFO, logger="mcp_transport.stateless"):
        assert stateless_http_enabled() is False
    assert "[MCP_TRANSPORT] stateless_http=False" in caplog.text


@pytest.mark.parametrize("raw", ["2", "on", "off", "y", "n", "enabled", "true1", "maybe", "secret-canary-val"])
def test_stateless_http_rejects_invalid_values(monkeypatch, caplog, raw):
    monkeypatch.setenv(MCP_STATELESS_HTTP_ENV, raw)
    with caplog.at_level(logging.WARNING, logger="mcp_transport.stateless"):
        with pytest.raises(ValueError, match=r"^MCP_STATELESS_HTTP must be a boolean$"):
            stateless_http_enabled()
    assert len(caplog.records) == 1
    assert caplog.records[0].getMessage() == "[MCP_TRANSPORT] env=MCP_STATELESS_HTTP -- invalid boolean value"
    if len(raw) > 2:
        assert raw not in caplog.text


def test_stateless_http_accepts_explicit_environ_mapping(monkeypatch):
    monkeypatch.delenv(MCP_STATELESS_HTTP_ENV, raising=False)
    assert stateless_http_enabled({MCP_STATELESS_HTTP_ENV: "yes"}) is True
    assert stateless_http_enabled({MCP_STATELESS_HTTP_ENV: "no"}) is False
    assert stateless_http_enabled({}) is False


class _ProbeTestHandler(BaseHTTPRequestHandler):
    """Minimal fake streamable-HTTP MCP endpoint configurable for stateful or stateless mode."""

    def log_message(self, *args):
        pass

    def _send(self, body: bytes, status: int = 200, include_session: bool = True) -> None:
        self.send_response(status)
        if include_session and self.server.session_id is not None:
            self.send_header("Mcp-Session-Id", self.server.session_id)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        request = json.loads(self.rfile.read(length))
        method = request.get("method")
        self.server.requests.append((method, self.headers.get("Mcp-Session-Id")))
        if method == "initialize":
            if self.server.init_error:
                payload = {"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32000, "message": "init failed"}}
            else:
                payload = {
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                        "serverInfo": {"name": "fake", "version": "0"},
                    },
                }
        elif method == "tools/list":
            payload = {
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {"tools": [{"name": name} for name in sorted(self.server.tools)]},
            }
        else:
            self._send(b"", status=202)
            return
        document = json.dumps(payload)
        encoded = (f"event: message\ndata: {document}\n\n" if self.server.sse else document).encode("utf-8")
        self._send(encoded)

    def do_DELETE(self) -> None:
        self.server.deleted.append(self.headers.get("Mcp-Session-Id"))
        self._send(b"", status=200, include_session=False)


@pytest.fixture
def mcp_server():
    httpd = HTTPServer(("127.0.0.1", 0), _ProbeTestHandler)
    httpd.tools = {"schedule_project", "generate_contractor", "schedule_project_file"}
    httpd.sse = False
    httpd.session_id = None
    httpd.init_error = False
    httpd.requests = []
    httpd.deleted = []
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield httpd
    httpd.shutdown()
    httpd.server_close()


@pytest.fixture
def run_readiness_probe(mcp_server, wait_seconds):
    def run(
        expected: set[str],
        *,
        served: set[str] | None = None,
        sse: bool = False,
        session_id: str | None = None,
        init_error: bool = False,
    ) -> int:
        mcp_server.tools = set(expected) if served is None else set(served)
        mcp_server.sse = sse
        mcp_server.session_id = session_id
        mcp_server.init_error = init_error
        mcp_server.requests.clear()
        mcp_server.deleted.clear()
        env = {"PATH": "", "PROBE_URL": f"http://127.0.0.1:{mcp_server.server_port}/mcp"}
        if "SYSTEMROOT" in os.environ:
            env["SYSTEMROOT"] = os.environ["SYSTEMROOT"]
        proc = subprocess.run(
            [sys.executable, str(PROBE_SCRIPT), *sorted(expected)],
            env=env,
            capture_output=True,
            timeout=wait_seconds,
        )
        return proc.returncode

    return run


@pytest.mark.parametrize("sse", [False, True], ids=["json", "sse"])
def test_readiness_probe_stateful_mode_sends_and_deletes_session(mcp_server, run_readiness_probe, sse):
    expected = {"schedule_project", "generate_contractor", "schedule_project_file"}
    rc = run_readiness_probe(expected, sse=sse, session_id="session-42")
    assert rc == 0
    assert mcp_server.requests == [
        ("initialize", None),
        ("notifications/initialized", "session-42"),
        ("tools/list", "session-42"),
    ]
    assert mcp_server.deleted == ["session-42"]


@pytest.mark.parametrize("sse", [False, True], ids=["json", "sse"])
@pytest.mark.parametrize("session_header", [None, "   "], ids=["absent", "blank"])
def test_readiness_probe_stateless_mode_succeeds_without_session_header(
    mcp_server, run_readiness_probe, sse, session_header
):
    expected = {"map_project_graph"}
    rc = run_readiness_probe(expected, sse=sse, session_id=session_header)
    assert rc == 0
    assert mcp_server.requests == [
        ("initialize", None),
        ("notifications/initialized", None),
        ("tools/list", None),
    ]
    assert mcp_server.deleted == []


def test_readiness_probe_stateless_mode_fails_on_tool_mismatch_without_delete(mcp_server, run_readiness_probe):
    expected = {"works_csv_normalize_inline", "works_csv_write_normalized"}
    rc = run_readiness_probe(expected, served={"works_csv_normalize_inline"}, session_id=None)
    assert rc == 1
    assert mcp_server.deleted == []


def test_readiness_probe_stateless_mode_fails_on_initialize_error(mcp_server, run_readiness_probe):
    expected = {"works_csv_normalize_inline"}
    rc = run_readiness_probe(expected, session_id=None, init_error=True)
    assert rc == 1
    assert mcp_server.deleted == []
