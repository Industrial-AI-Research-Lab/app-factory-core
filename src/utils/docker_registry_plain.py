import asyncio
import ipaddress
import socket
import ssl

import httpx

PROBE_TIMEOUT = 5.0

_MISMATCH = {"WRONG_VERSION_NUMBER", "UNKNOWN_PROTOCOL", "HTTP_REQUEST"}


async def _lookup(host: str) -> list:
    try:
        found = await asyncio.wait_for(
            asyncio.get_running_loop().getaddrinfo(host, None, type=socket.SOCK_STREAM),
            PROBE_TIMEOUT,
        )
        return [ipaddress.ip_address(item[4][0]) for item in found if "%" not in item[4][0]]
    except (OSError, ValueError, asyncio.TimeoutError):
        return []


def _chain(exc: BaseException):
    seen, todo = set(), [exc]
    while todo:
        err = todo.pop()
        if err is not None and id(err) not in seen:
            seen.add(id(err))
            yield err
            todo += [err.__cause__, err.__context__, *getattr(err, "exceptions", ())]


def _may_plaintext(plan: tuple, explicit_port: bool, exc: BaseException) -> bool:
    _, named, loopback = plan
    tls = [e for e in _chain(exc) if isinstance(e, ssl.SSLError)]
    if any(getattr(e, "reason", None) in _MISMATCH for e in tls) and not any(
        isinstance(e, ssl.SSLCertVerificationError) for e in tls
    ):
        return explicit_port or not named
    refused = isinstance(exc, httpx.ConnectError) and any(
        isinstance(e, ConnectionRefusedError) for e in _chain(exc)
    )
    return refused and not explicit_port and loopback


class PinnedTransport(httpx.AsyncHTTPTransport):
    """Connects plaintext requests to one numeric IP; TLS requests are never remapped."""

    pin: tuple[str, int, str] | None = None

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url, pin = request.url, self.pin
        if url.scheme == "http" and pin is not None:
            if (url.host, url.port or 80) != pin[:2]:
                raise httpx.ConnectError("plaintext request outside the pinned origin")
            request = httpx.Request(
                request.method,
                url.copy_with(host=pin[2]),
                headers=request.headers,
                stream=request.stream,
                extensions=request.extensions,
            )
        return await super().handle_async_request(request)


async def plan_plaintext(info, host, authority, explicit, resolve) -> tuple | None:
    config = (info or {}).get("RegistryConfig") or {}
    indexes = config.get("IndexConfigs") or {}
    key = next((k for k in (authority, authority.lower()) if k in indexes), None)
    nets = []
    if key is not None:
        if indexes[key].get("Secure") is not False:
            return None
    else:
        for cidr in config.get("InsecureRegistryCIDRs") or []:
            try:
                nets.append(ipaddress.ip_network(cidr, strict=False))
            except ValueError:
                continue
        if not nets:
            return None
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    named = literal is None
    loopback_only = host == "localhost" or (named and not explicit)
    for address in [literal] if literal else await resolve(host):
        if address.version == 6 and address.ipv4_mapped:
            address = address.ipv4_mapped
        if loopback_only and not address.is_loopback:
            continue
        if key is not None or any(address in net for net in nets):
            return str(address) if named else None, named, loopback_only or address.is_loopback
    return None
