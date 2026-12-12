from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import re
from collections.abc import AsyncIterator
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from repo2mcp_wrap.settings import get_settings, origin_key_from_url, scheme_allowed

logger = logging.getLogger(__name__)

TRANSFER_ATTEMPTS = 3
TRANSFER_RETRY_DELAYS_SECONDS = (1.0, 5.0)
# Bound the chunk size because HTTPX applies the timeout to each socket write.
UPLOAD_CHUNK_BYTES = 256 * 1024
_SHA256_PATTERN = re.compile(r"[0-9a-fA-F]{64}")


@dataclass(frozen=True)
class DownloadedObject:
    sha256: str
    size_bytes: int


@dataclass(frozen=True)
class UploadResult:
    sha256: str
    size_bytes: int
    content_type: str


def safe_location(url: httpx.URL) -> str:
    return f"{url.host or '<invalid-host>'}{url.path or '/'}"


def identity_encoded(response: httpx.Response) -> bool:
    encoding = response.headers.get("Content-Encoding", "")
    return encoding.strip().casefold() in {"", "identity"}


def is_retryable(exc: httpx.HTTPError) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code >= 500
    return isinstance(exc, httpx.TransportError)


def failure_detail(exc: httpx.HTTPError) -> str:
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    return type(exc).__name__


def validate_signed_url(url: str) -> httpx.URL:
    if not isinstance(url, str) or not url.strip():
        raise ValueError("Signed object URL is invalid")
    if any(character.isspace() or ord(character) < 32 for character in url):
        raise ValueError("Signed object URL is invalid")
    try:
        split_url = urlsplit(url)
        parsed = httpx.URL(url)
    except (httpx.InvalidURL, UnicodeError, ValueError) as exc:
        raise ValueError("Signed object URL is invalid") from exc
    if not split_url.hostname or split_url.username or split_url.password:
        raise ValueError("Signed object URL is invalid")
    settings = get_settings()
    transport_host = (parsed.raw_host or b"").decode("ascii")
    origin = origin_key_from_url(parsed)
    if origin not in settings.object_storage_allowed_origins:
        raise ValueError("Signed object URL origin is not allowed")
    if not scheme_allowed(
        parsed.scheme,
        transport_host,
        allow_insecure_loopback=settings.allow_insecure_loopback,
        allow_insecure_object_storage=settings.allow_insecure_object_storage,
    ):
        raise ValueError("Signed object URL must use HTTPS outside local tests")
    return parsed


def _http_client() -> httpx.AsyncClient:
    settings = get_settings()
    return httpx.AsyncClient(
        timeout=settings.request_timeout_seconds,
        follow_redirects=False,
        headers={"Accept-Encoding": "identity"},
    )


def _client_context(client: httpx.AsyncClient | None):
    return _http_client() if client is None else nullcontext(client)


def _validated_sha256(value: str) -> str:
    if _SHA256_PATTERN.fullmatch(value) is None:
        raise ValueError("expected_sha256 must be 64 hex characters")
    return value.lower()


async def download_to_file(
    url: str,
    path: Path,
    *,
    max_bytes: int,
    expected_sha256: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> DownloadedObject:
    if max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer")
    expected = None if expected_sha256 is None else _validated_sha256(expected_sha256)
    validated_url = validate_signed_url(url)
    location = safe_location(validated_url)
    downloaded: DownloadedObject | None = None
    for attempt in range(1, TRANSFER_ATTEMPTS + 1):
        try:
            downloaded = await _download_once(
                validated_url, path, max_bytes, location, client
            )
            break
        except httpx.HTTPError as exc:
            detail = failure_detail(exc)
            if attempt < TRANSFER_ATTEMPTS and is_retryable(exc):
                logger.warning(
                    "[SIGNED_IO] operation=download location=%s attempt=%d/%d "
                    "cause=%s — retrying",
                    location,
                    attempt,
                    TRANSFER_ATTEMPTS,
                    detail,
                )
                await asyncio.sleep(TRANSFER_RETRY_DELAYS_SECONDS[attempt - 1])
                continue
            raise RuntimeError(
                f"Could not download source at {location} ({detail})"
            ) from None
    assert downloaded is not None
    if expected is not None and not hmac.compare_digest(downloaded.sha256, expected):
        raise RuntimeError(f"Source checksum does not match at {location}")
    logger.info(
        "[SIGNED_IO] operation=download location=%s bytes=%d sha256=%s",
        location,
        downloaded.size_bytes,
        downloaded.sha256,
    )
    return downloaded


async def _download_once(
    url: httpx.URL,
    path: Path,
    max_bytes: int,
    location: str,
    client: httpx.AsyncClient | None,
) -> DownloadedObject:
    digest = hashlib.sha256()
    size = 0
    async with (
        _client_context(client) as http,
        http.stream("GET", url) as response,
    ):
        response.raise_for_status()
        if not identity_encoded(response):
            raise RuntimeError(f"Source encoding is not supported at {location}")
        with path.open("wb") as output:
            async for chunk in response.aiter_bytes():
                size += len(chunk)
                if size > max_bytes:
                    raise RuntimeError(
                        f"Source at {location} exceeds the download limit"
                    )
                digest.update(chunk)
                await asyncio.to_thread(output.write, chunk)
    return DownloadedObject(sha256=digest.hexdigest(), size_bytes=size)


def _valid_content_type(value: str) -> bool:
    if not value.strip():
        return False
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError:
        return False
    return value == value.strip() and all(32 <= byte < 127 for byte in encoded)


async def _upload_chunks(payload: bytes) -> AsyncIterator[bytes]:
    for start in range(0, len(payload), UPLOAD_CHUNK_BYTES):
        yield payload[start : start + UPLOAD_CHUNK_BYTES]


async def upload_bytes(
    url: str,
    payload: bytes,
    *,
    content_type: str = "application/octet-stream",
    client: httpx.AsyncClient | None = None,
) -> UploadResult:
    if not isinstance(payload, bytes):
        raise ValueError("payload must be bytes")
    if not _valid_content_type(content_type):
        raise ValueError(
            "content_type must be printable ASCII without surrounding whitespace"
        )
    validated_url = validate_signed_url(url)
    location = safe_location(validated_url)
    for attempt in range(1, TRANSFER_ATTEMPTS + 1):
        try:
            async with (
                _client_context(client) as http,
                http.stream(
                    "PUT",
                    validated_url,
                    content=_upload_chunks(payload),
                    headers={
                        "Content-Type": content_type,
                        "Content-Length": str(len(payload)),
                    },
                ) as response,
            ):
                response.raise_for_status()
            break
        except httpx.HTTPError as exc:
            detail = failure_detail(exc)
            if attempt < TRANSFER_ATTEMPTS and is_retryable(exc):
                logger.warning(
                    "[SIGNED_IO] operation=upload location=%s attempt=%d/%d "
                    "cause=%s — retrying",
                    location,
                    attempt,
                    TRANSFER_ATTEMPTS,
                    detail,
                )
                await asyncio.sleep(TRANSFER_RETRY_DELAYS_SECONDS[attempt - 1])
                continue
            raise RuntimeError(
                f"Could not upload result to {location} ({detail})"
            ) from None
    sha256 = hashlib.sha256(payload).hexdigest()
    logger.info(
        "[SIGNED_IO] operation=upload location=%s bytes=%d sha256=%s",
        location,
        len(payload),
        sha256,
    )
    return UploadResult(
        sha256=sha256, size_bytes=len(payload), content_type=content_type
    )
