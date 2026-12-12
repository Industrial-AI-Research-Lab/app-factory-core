"""The shared readiness probe, run against a fake MCP server that answers as plain JSON or SSE.

The probe must require the exact contract tools, not substrings of their names.
"""

import json
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest


class FakeMcp(BaseHTTPRequestHandler):
    """Answers `initialize` and `tools/list`; what it was asked is kept on the server for the test to read."""

    def log_message(self, *args):
        pass

    def _send(self, body: bytes, status=200, session=True):
        self.send_response(status)
        if session:
            self.send_header("Mcp-Session-Id", "session-1")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.server.hosts.append(self.headers.get("Host"))
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if request.get("method") == "initialize":
            result = {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "serverInfo": {"name": "fake", "version": "0"},
            }
        elif request.get("method") == "tools/list":
            result = {"tools": [{"name": name} for name in sorted(self.server.tools)]}
        else:
            return self._send(b"", 202)
        document = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result})
        self._send((f"event: message\ndata: {document}\n\n" if self.server.sse else document).encode())

    def do_DELETE(self):
        self.server.deleted.append(self.headers.get("Mcp-Session-Id"))
        self._send(b"", 200, session=False)


@pytest.fixture
def server():
    httpd = HTTPServer(("127.0.0.1", 0), FakeMcp)
    httpd.tools, httpd.sse, httpd.deleted, httpd.hosts = set(), False, [], []
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield httpd
    httpd.shutdown()
    httpd.server_close()


@pytest.fixture
def run_probe(server, repo_root, wait_seconds):
    """Run the probe script the way a pod does and return its exit code."""
    script = repo_root / "infra" / "k8s" / "mcp" / "readiness_probe.py"

    def run(expected: set, served: set, sse: bool = False, env: dict | None = None) -> int:
        server.tools, server.sse = served, sse
        environment = {"PATH": "", "PROBE_URL": f"http://127.0.0.1:{server.server_port}/mcp", **(env or {})}
        command = [sys.executable, str(script), *sorted(expected)]
        return subprocess.run(command, env=environment, capture_output=True, timeout=wait_seconds).returncode

    return run


@pytest.fixture(params=["planning-deployment.yaml", "semantic-deployment.yaml"])
def expected_tools(request, contract_tools):
    return contract_tools[request.param]


@pytest.mark.parametrize("sse", [False, True], ids=["json", "sse"])
def test_the_probe_passes_with_exactly_the_contract_tools_and_closes_its_session(
    server, run_probe, expected_tools, sse
):
    assert run_probe(expected_tools, served=expected_tools, sse=sse) == 0
    assert server.deleted == ["session-1"]


def test_the_probe_fails_when_a_tool_is_missing_or_an_unknown_one_is_present(run_probe, expected_tools):
    assert run_probe(expected_tools, served=expected_tools - {sorted(expected_tools)[0]}) == 1
    assert run_probe(expected_tools, served=expected_tools | {"extra_tool"}) == 1
    assert run_probe(expected_tools, served=set()) == 1


def test_a_longer_tool_name_does_not_stand_in_for_a_missing_one(run_probe):
    expected = {"schedule_project", "generate_contractor", "schedule_project_file"}

    assert run_probe(expected, served={"schedule_project_file", "generate_contractor"}) == 1


def test_a_probe_without_tools_to_expect_is_a_usage_error_not_a_pass(run_probe):
    assert run_probe(set(), served={"x"}) == 2


@pytest.mark.parametrize(
    "allowed,expected_host",
    [
        ("oil-gas-planning:8080,other:9", "oil-gas-planning:8080"),  # the Service name the clients use
        ("*:8080,oil-gas-planning:8080", "oil-gas-planning:8080"),  # a wildcard is not a name to send
        ("", "127.0.0.1:8080"),  # the server's own loopback default
    ],
)
def test_the_probe_sends_the_first_allowed_host_as_its_host_header(
    server, run_probe, contract_tools, allowed, expected_host
):
    tools = contract_tools["planning-deployment.yaml"]

    assert run_probe(tools, served=tools, env={"MCP_ALLOWED_HOSTS": allowed}) == 0
    assert set(server.hosts) == {expected_host}
