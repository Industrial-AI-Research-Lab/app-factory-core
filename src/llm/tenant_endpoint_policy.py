from __future__ import annotations

import asyncio
import ipaddress
import os
import socket
from collections.abc import Awaitable, Callable, Iterable
from typing import Any
from urllib.parse import urlsplit

import httpcore
import httpx
from httpcore._backends.auto import AutoBackend
from httpx._transports.default import map_httpcore_exceptions


DEFAULT_TENANT_ENDPOINT_LIMITS = httpx.Limits(
    max_connections=100,
    max_keepalive_connections=20,
    keepalive_expiry=5.0,
)


class TenantEndpointError(ValueError):
    pass


Resolver = Callable[[str, int], Awaitable[Iterable[str]]]

_PRIVATE_TENANT_NETWORKS = (
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("fc00::/7"),
)


def allowed_private_tenant_networks() -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]:
    configured_networks = []
    for raw_network in os.getenv("TENANT_LLM_ALLOWED_PRIVATE_NETWORKS", "").split(","):
        value = raw_network.strip()
        if not value:
            continue
        try:
            network = ipaddress.ip_network(value)
        except ValueError as exc:
            raise TenantEndpointError(
                "TENANT_LLM_ALLOWED_PRIVATE_NETWORKS must contain CIDR networks"
            ) from exc
        if not any(
            network.version == private.version and network.subnet_of(private)
            for private in _PRIVATE_TENANT_NETWORKS
        ):
            raise TenantEndpointError(
                "TENANT_LLM_ALLOWED_PRIVATE_NETWORKS must contain only RFC 1918 IPv4 or IPv6 ULA networks"
            )
        configured_networks.append(network)
    return tuple(configured_networks)


def is_public_ip_address(address: str) -> bool:
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError:
        return False
    return parsed.is_global and not (
        parsed.is_loopback
        or parsed.is_link_local
        or parsed.is_multicast
        or parsed.is_unspecified
        or parsed.is_reserved
    )


def is_allowed_tenant_ip_address(
    address: str,
    allowed_private_networks: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...],
) -> bool:
    if is_public_ip_address(address):
        return True
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError:
        return False
    return any(parsed in network for network in allowed_private_networks)


def normalize_tenant_base_url(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = value.strip()
    parsed = urlsplit(normalized)
    if (
        not normalized
        or parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or not parsed.hostname
    ):
        raise TenantEndpointError("base_url must be an absolute HTTP or HTTPS URL")
    if parsed.username is not None or parsed.password is not None:
        raise TenantEndpointError("base_url cannot contain embedded credentials")
    try:
        parsed.port
    except ValueError as exc:
        raise TenantEndpointError("base_url has an invalid port") from exc
    return normalized.rstrip("/")


def tenant_connection_requires_public_endpoint(connection: dict[str, Any]) -> bool:
    if connection.get("system_env_endpoint") is True:
        return False
    options = connection.get("provider_options")
    return not (
        "system_env_endpoint" not in connection
        and isinstance(options, dict)
        and "legacy_key_source" in options
    )


async def _resolve_host(host: str, port: int) -> list[str]:
    try:
        records = await asyncio.get_running_loop().getaddrinfo(
            host, port, type=socket.SOCK_STREAM
        )
    except socket.gaierror as exc:
        raise TenantEndpointError("base_url host could not be resolved") from exc
    return list(dict.fromkeys(record[4][0] for record in records))


async def resolve_public_host(
    host: str, port: int, *, resolver: Resolver | None = None
) -> list[str]:
    allowed_networks = allowed_private_tenant_networks()
    if is_allowed_tenant_ip_address(host, allowed_networks):
        return [host]
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    if literal is not None:
        raise TenantEndpointError(
            "base_url host must resolve to public or permitted private addresses"
        )
    addresses = list(await (resolver or _resolve_host)(host, port))
    if not addresses or any(
        not is_allowed_tenant_ip_address(address, allowed_networks)
        for address in addresses
    ):
        raise TenantEndpointError(
            "base_url host must resolve only to public or permitted private addresses"
        )
    return addresses


async def validate_tenant_endpoint_url(
    base_url: str | None, *, resolver: Resolver | None = None
) -> None:
    normalized = normalize_tenant_base_url(base_url)
    if normalized is None:
        return
    parsed = urlsplit(normalized)
    await resolve_public_host(
        parsed.hostname or "",
        parsed.port or (443 if parsed.scheme == "https" else 80),
        resolver=resolver,
    )


class PublicInternetNetworkBackend(httpcore.AsyncNetworkBackend):
    def __init__(
        self,
        *,
        resolver: Resolver | None = None,
        backend: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._resolver = resolver
        self._backend = backend or AutoBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options=None,
    ):
        addresses = await resolve_public_host(host, port, resolver=self._resolver)
        last_error: Exception | None = None
        for address in addresses:
            try:
                return await self._backend.connect_tcp(
                    host=address,
                    port=port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except Exception as exc:
                last_error = exc
        if last_error is not None:
            raise last_error
        raise TenantEndpointError("base_url host could not be connected")

    async def connect_unix_socket(self, *args, **kwargs):
        raise TenantEndpointError("tenant endpoints cannot use Unix sockets")

    async def sleep(self, seconds: float) -> None:
        await self._backend.sleep(seconds)


class _ResponseStream(httpx.AsyncByteStream):
    def __init__(self, stream) -> None:
        self._stream = stream

    async def __aiter__(self):
        with map_httpcore_exceptions():
            async for part in self._stream:
                yield part

    async def aclose(self) -> None:
        with map_httpcore_exceptions():
            await self._stream.aclose()


class TenantEndpointTransport(httpx.AsyncBaseTransport):
    def __init__(
        self,
        *,
        network_backend: httpcore.AsyncNetworkBackend | None = None,
        limits: httpx.Limits | None = None,
    ):
        limits = limits or DEFAULT_TENANT_ENDPOINT_LIMITS
        self._pool = httpcore.AsyncConnectionPool(
            network_backend=network_backend or PublicInternetNetworkBackend(),
            max_connections=limits.max_connections,
            max_keepalive_connections=limits.max_keepalive_connections,
            keepalive_expiry=limits.keepalive_expiry,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        core_request = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        try:
            with map_httpcore_exceptions():
                response = await self._pool.handle_async_request(core_request)
        except TenantEndpointError as exc:
            raise httpx.ConnectError(str(exc), request=request) from exc
        return httpx.Response(
            status_code=response.status,
            headers=response.headers,
            stream=_ResponseStream(response.stream),
            extensions=response.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()


def tenant_http_client(
    *,
    headers: dict[str, str] | None = None,
    timeout: float | httpx.Timeout | None = None,
    limits: httpx.Limits | None = None,
) -> httpx.AsyncClient:
    limits = limits or DEFAULT_TENANT_ENDPOINT_LIMITS
    return httpx.AsyncClient(
        headers=headers,
        timeout=timeout,
        limits=limits,
        transport=TenantEndpointTransport(limits=limits),
        follow_redirects=False,
        trust_env=False,
    )
