import asyncio
import base64
import json
import re
import ssl
from contextlib import asynccontextmanager
from pathlib import Path

import httpx

from utils.docker_registry_origin import RegistryError, _ca_context, _valid_authority
from utils.docker_registry_plain import (
    PROBE_TIMEOUT,
    PinnedTransport,
    _lookup,
    _may_plaintext,
    plan_plaintext,
)

DOCKER_CERTS_DIR = Path("/etc/docker/certs.d")
MAX_BODY = 4 << 20
_MAX_HOPS = 5
_REDIRECTS = {301, 302, 303, 307, 308}
_BAD = re.compile(r"[\x00-\x20\x7f\\]")
_REF_AUTHORITY = re.compile(r"(?:[A-Za-z][A-Za-z0-9+.-]*:)?//([^/?#]*)")
_PARAM = re.compile(r'([A-Za-z0-9_.-]+)[ \t]*=[ \t]*(?:"((?:[^"\\]|\\.)*)"|([^\s",]+))')
_SCHEME = re.compile(r"([A-Za-z0-9!#$%&'*+.^_`|~-]+)(?=[ \t,]|\Z)")
_END = re.compile(r"[ \t]*(?:,|\Z)")


def _bearer(resp: httpx.Response) -> dict[str, str] | None:
    """The single Bearer challenge (Basic may accompany it); anything malformed or duplicated fails."""
    found: list[dict[str, str]] = []
    for value in resp.headers.get_list("www-authenticate"):
        pos, current = 0, None
        if not value.isascii():
            raise RegistryError("malformed registry auth challenge", resp.status_code)
        while True:
            pos += len(value[pos:]) - len(value[pos:].lstrip(" \t,"))
            if pos >= len(value):
                break
            if m := _PARAM.match(value, pos):
                key = m[1].lower()
                if current is None or key in current or not _END.match(value, m.end()):
                    raise RegistryError("malformed registry auth challenge", resp.status_code)
                current[key] = re.sub(r"\\(.)", r"\1", m[2]) if m[3] is None else m[3]
            elif m := _SCHEME.match(value, pos):
                current = {}
                if m[1].lower() == "bearer":
                    found.append(current)
            else:
                raise RegistryError("malformed registry auth challenge", resp.status_code)
            pos = m.end()
    if len(found) > 1:
        raise RegistryError("ambiguous registry auth challenge", resp.status_code)
    if found and not found[0].get("realm"):
        raise RegistryError("malformed registry auth challenge", resp.status_code)
    return found[0] if found else None


def _wrap(exc: Exception) -> RegistryError:
    tls = isinstance(exc, ssl.SSLError) or isinstance(exc.__cause__, ssl.SSLError)
    if tls or "CERTIFICATE" in str(exc).upper():
        return RegistryError("registry TLS verification failed")
    return RegistryError(f"registry request failed: {type(exc).__name__}")


async def chunks(resp: httpx.Response, limit: int | None = None):
    if resp.headers.get("content-encoding", "identity").strip().lower() != "identity":
        raise RegistryError("unexpected registry content encoding", resp.status_code)
    size = 0
    try:
        async for chunk in resp.aiter_bytes():
            size += len(chunk)
            if limit is not None and size > limit:
                raise RegistryError("registry response too large", resp.status_code)
            yield chunk
    except httpx.HTTPError as exc:
        raise _wrap(exc) from None


class RegistryHTTPClient:
    """One scheme+host+port; starts on HTTPS and may switch once to plaintext before credentials flow."""

    def __init__(
        self,
        authority: str,
        username: str | None = None,
        password: str | None = None,
        *,
        certs_dir: Path = DOCKER_CERTS_DIR,
        timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
        docker_info: dict | None = None,
        resolve=None,
    ):
        if not _valid_authority(authority):
            raise RegistryError("malformed registry authority")
        try:
            self._urls = {s: httpx.URL(f"{s}://{authority}/") for s in ("https", "http")}
        except httpx.InvalidURL:
            raise RegistryError("malformed registry authority") from None
        if not self._urls["https"].host:
            raise RegistryError("malformed registry authority")
        self.authority = authority
        self._base = self._urls["https"]
        port = authority.rpartition(":")[2]
        self._port = int(port) if port.isdigit() else None
        creds = base64.b64encode(f"{username}:{password}".encode()).decode()
        self._basic = f"Basic {creds}" if username and password else None
        context = _ca_context(authority, certs_dir)
        self._transport = transport or PinnedTransport(verify=context)
        self._client = httpx.AsyncClient(
            verify=context,
            trust_env=False,
            follow_redirects=False,
            timeout=timeout,
            transport=self._transport,
        )
        self._info, self._resolve, self._selected = docker_info, resolve or _lookup, False

    def _url(self, ref: str, base: httpx.URL | None = None) -> httpx.URL:
        ref = str(ref)
        if not ref.isascii() or _BAD.search(ref) or "#" in ref:
            raise RegistryError("invalid registry URL")
        if (m := _REF_AUTHORITY.match(ref)) and not _valid_authority(m[1]):
            raise RegistryError(
                "invalid registry URL"
            )  # empty userinfo, '%', ambiguous or bad port
        try:
            url = (base or self._base).join(ref)
        except (httpx.InvalidURL, ValueError):
            raise RegistryError("invalid registry URL") from None
        b = self._base
        same = (url.scheme, url.host, url.port) == (b.scheme, b.host, b.port)
        if not same or url.userinfo or url.fragment:
            raise RegistryError("URL is outside the registry origin")
        return url

    async def _probe(self) -> int:
        req = self._client.build_request(
            "GET", self._base.join("/v2/"), headers={"Accept-Encoding": "identity"}
        )
        resp = await asyncio.wait_for(self._client.send(req, stream=True), PROBE_TIMEOUT)
        await resp.aclose()
        return resp.status_code

    def _pin(self, ip: str | None) -> None:
        if isinstance(self._transport, PinnedTransport):
            self._transport.pin = (self._base.host, self._base.port or 80, ip) if ip else None

    async def _select(self) -> None:
        if self._selected:
            return
        self._selected = True
        try:
            plan = await plan_plaintext(
                self._info, self._base.host, self.authority, self._port is not None, self._resolve
            )
        except (AttributeError, TypeError):
            return
        if plan is None:
            return
        try:
            await self._probe()
            return
        except Exception as exc:  # noqa: BLE001 - only typed mismatch/refusal may downgrade
            if not _may_plaintext(plan, self._port is not None, exc):
                return
        self._base = self._urls["http"]
        self._pin(plan[0])
        try:
            ok = await self._probe() in (200, 401)
        except Exception:  # noqa: BLE001
            ok = False
        if not ok:
            self._base = self._urls["https"]
            self._pin(None)

    def _check(self, req: httpx.Request) -> None:
        u, b = req.url, self._base
        if (u.scheme, u.host, u.port) != (b.scheme, b.host, b.port) or u.userinfo or u.fragment:
            raise RegistryError("request is outside the registry origin")
        if req.headers.get("host") != b.netloc.decode():
            raise RegistryError("request is outside the registry origin")

    async def _send(self, method, url, authz, headers, content, length) -> httpx.Response:
        await self._select()
        if any(k.lower() in ("host", "authorization") for k in headers or {}):
            raise RegistryError("Host and Authorization headers are managed by the client")
        replay = content is None or isinstance(content, bytes) or callable(content)
        target = self._url(url)
        for _ in range(_MAX_HOPS + 1):
            sent = {**(headers or {}), "Accept-Encoding": "identity"}
            if authz:
                sent["Authorization"] = authz
            if length is not None:
                sent["Content-Length"] = str(length)
            try:
                req = self._client.build_request(
                    method,
                    target,
                    headers=sent,
                    content=content() if callable(content) else content,
                )
                self._check(req)
                resp = await self._client.send(req, stream=True)
            except (ssl.SSLError, httpx.HTTPError, httpx.InvalidURL) as exc:
                raise _wrap(exc) from None
            location = resp.headers.get("location")
            if resp.status_code not in _REDIRECTS or location is None:
                return resp
            try:
                nxt = self._url(location, resp.request.url)
                if not replay or (
                    method not in ("GET", "HEAD") and resp.status_code not in (307, 308)
                ):
                    raise RegistryError("redirect would change a mutation", resp.status_code)
            finally:
                await resp.aclose()
            target = nxt
        raise RegistryError("too many registry redirects")

    async def _token(self, challenge: dict[str, str], base: httpx.URL) -> str:
        url = self._url(challenge["realm"], base).copy_merge_params(
            {k: challenge[k] for k in ("service", "scope") if challenge.get(k)}
        )
        resp = await self._send("GET", url, self._basic, {"Accept": "application/json"}, None, None)
        try:
            if resp.status_code != 200:
                raise RegistryError(f"token failed: HTTP {resp.status_code}", resp.status_code)
            raw = b"".join([c async for c in chunks(resp, MAX_BODY)])
        finally:
            await resp.aclose()
        try:
            token = (data := json.loads(raw)).get("token") or data.get("access_token")
        except (ValueError, AttributeError):
            token = None
        if not isinstance(token, str) or not token or not token.isascii() or _BAD.search(token):
            raise RegistryError("token response invalid", resp.status_code)
        return token

    @asynccontextmanager
    async def request(self, method, url, *, headers=None, content=None, length=None):
        """Yield a streaming response; ``content`` is bytes or a factory so a 401 can be replayed."""
        resp = await self._send(method, url, self._basic, headers, content, length)
        if resp.status_code == 401:
            try:
                challenge = _bearer(resp)
            except RegistryError:
                await resp.aclose()
                raise
            if challenge is not None:
                await resp.aclose()
                if not (content is None or isinstance(content, bytes) or callable(content)):
                    raise RegistryError("auth required for non-replayable body; retry", 401)
                token = await self._token(challenge, resp.request.url)
                resp = await self._send(method, url, f"Bearer {token}", headers, content, length)
        try:
            yield resp
        finally:
            await resp.aclose()

    def location(self, resp: httpx.Response) -> httpx.URL:
        ref = resp.headers.get("location")
        if not ref:
            raise RegistryError("missing upload location", resp.status_code)
        return self._url(ref, resp.request.url)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> "RegistryHTTPClient":
        return self

    async def __aexit__(self, *exc) -> None:
        await self.aclose()
