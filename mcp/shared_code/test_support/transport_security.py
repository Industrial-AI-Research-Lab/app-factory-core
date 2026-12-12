"""One behavioral transport policy contract, run in each service's own runtime."""

import asyncio
import importlib.util
import socket
import sys
from http import HTTPStatus

import pytest
from mcp.server.transport_security import TransportSecurityMiddleware
from starlette.requests import Request


def status(server, host, origin=None):
    headers = [(b"host", host.encode()), (b"content-type", b"application/json")]
    if origin:
        headers.append((b"origin", origin.encode()))
    request = Request({"type": "http", "method": "POST", "headers": headers})
    protection = TransportSecurityMiddleware(server.mcp.settings.transport_security)
    response = asyncio.run(protection.validate_request(request, is_post=True))
    return response.status_code if response else None


class TransportSecurityContract:
    @pytest.fixture
    def ports(self):
        with socket.socket() as internal, socket.socket() as published:
            internal.bind(("127.0.0.1", 0))
            published.bind(("127.0.0.1", 0))
            yield internal.getsockname()[1], published.getsockname()[1]

    @pytest.fixture
    def start_server(self, monkeypatch, ports):
        for name in ("MCP_ALLOWED_HOSTS", "MCP_ALLOWED_ORIGINS", "MCP_PUBLISHED_PORT"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("PORT", str(ports[0]))
        server_path = importlib.util.find_spec(self.server_module).origin

        def start(**environment):
            for name, value in environment.items():
                monkeypatch.setenv(name, value)
            # Load a fresh module inside the real package so relative imports work,
            # without replacing another test's server.
            package = self.server_module.rpartition(".")[0]
            spec = importlib.util.spec_from_file_location(
                f"{package}._transport_contract_server", server_path
            )
            server = importlib.util.module_from_spec(spec)
            monkeypatch.setitem(sys.modules, spec.name, server)
            spec.loader.exec_module(server)
            return server

        return start

    def test_default_policy_accepts_loopback_and_rejects_untrusted_callers(
        self, start_server, ports
    ):
        server = start_server()
        loopback = f"127.0.0.1:{ports[0]}"

        assert status(server, loopback) is None
        assert status(server, "untrusted.invalid") == HTTPStatus.MISDIRECTED_REQUEST
        assert (
            status(server, loopback, "https://untrusted.invalid")
            == HTTPStatus.FORBIDDEN
        )

    def test_configured_policy_replaces_defaults(self, start_server, ports):
        allowed_host, allowed_origin = (
            "mcp.test.invalid",
            "https://AppFactory.test.invalid",
        )
        server = start_server(
            MCP_ALLOWED_HOSTS=allowed_host, MCP_ALLOWED_ORIGINS=allowed_origin
        )

        assert status(server, allowed_host, allowed_origin) is None
        assert status(server, f"127.0.0.1:{ports[0]}") == HTTPStatus.MISDIRECTED_REQUEST
        assert (
            status(server, allowed_host, "https://untrusted.invalid")
            == HTTPStatus.FORBIDDEN
        )

    @pytest.mark.parametrize("setting", ["MCP_ALLOWED_HOSTS", "MCP_ALLOWED_ORIGINS"])
    def test_wildcards_are_rejected_at_startup(self, start_server, setting):
        with pytest.raises(ValueError, match="exact"):
            start_server(**{setting: "*"})

    @pytest.mark.parametrize("whitespace", [False, True], ids=["plain", "trimmed"])
    def test_published_port_is_accepted_from_configuration(
        self, start_server, ports, whitespace
    ):
        internal, published = ports
        value = f" {published} " if whitespace else str(published)
        server = start_server(MCP_PUBLISHED_PORT=value)

        assert status(server, f"127.0.0.1:{internal}") is None
        assert (
            status(server, f"127.0.0.1:{published}", f"http://127.0.0.1:{published}")
            is None
        )

    @pytest.mark.parametrize("value", ["", "0", "-1", "65536", "not-a-port"])
    def test_invalid_published_port_does_not_open_access(
        self, start_server, ports, value
    ):
        server = start_server(MCP_PUBLISHED_PORT=value)

        assert status(server, f"127.0.0.1:{ports[0]}") is None
        assert status(server, f"127.0.0.1:{ports[1]}") == HTTPStatus.MISDIRECTED_REQUEST
