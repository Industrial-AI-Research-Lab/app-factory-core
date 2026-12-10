"""One POST to Tavily for search and extract: identity encoding, a byte cap on
the body and one status-to-code table, so both report a failure the same way."""

from __future__ import annotations

import asyncio
import logging
import time

import httpx

from websearch.errors import ProviderFailure

logger = logging.getLogger(__name__)


def _identity_encoded(response: httpx.Response) -> bool:
    encoding = response.headers.get("Content-Encoding", "")
    return encoding.strip().casefold() in {"", "identity"}


async def tavily_post(
    client: httpx.AsyncClient,
    url: str,
    *,
    api_key: str,
    json: dict,
    max_bytes: int,
    timeout_seconds: float,
    tag: str,
    request_id: str,
) -> bytes:
    started_at = time.monotonic()

    def fail(code: str, message: str, reason: str) -> ProviderFailure:
        logger.warning(
            "[%s] request_id=%s provider=tavily duration_ms=%d code=%s — %s",
            tag,
            request_id,
            int((time.monotonic() - started_at) * 1_000),
            code,
            reason,
        )
        return ProviderFailure(code, f"Search provider {message}")

    try:
        async with asyncio.timeout(timeout_seconds):
            async with client.stream(
                "POST",
                url,
                headers={
                    "Accept-Encoding": "identity",
                    "Authorization": f"Bearer {api_key}",
                },
                json=json,
            ) as response:
                response.raise_for_status()
                if not _identity_encoded(response):
                    raise fail(
                        "PROVIDER_RESPONSE_INVALID",
                        "returned an invalid response",
                        "provider response used an unsupported encoding",
                    )
                payload = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(payload) + len(chunk) > max_bytes:
                        raise fail(
                            "PROVIDER_RESPONSE_TOO_LARGE",
                            "response exceeds the size limit",
                            "provider response exceeded the byte limit",
                        )
                    payload.extend(chunk)
                return bytes(payload)
    except (TimeoutError, httpx.TimeoutException):
        raise fail(
            "PROVIDER_TIMEOUT", "request timed out", "provider request timed out"
        ) from None
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        if status in {401, 403}:
            raise fail(
                "PROVIDER_AUTH",
                "authentication failed",
                "provider rejected authentication",
            ) from None
        if status == 429:
            raise fail(
                "PROVIDER_RATE_LIMIT",
                "rate limit exceeded",
                "provider rate limit was exceeded",
            ) from None
        code, outcome = (
            ("PROVIDER_REJECTED", "rejected the request")
            if 400 <= status < 500
            else ("PROVIDER_UNAVAILABLE", "is unavailable")
        )
        raise fail(
            code,
            f"{outcome} (HTTP {status})",
            f"provider returned an unsuccessful response (HTTP {status})",
        ) from None
    except httpx.HTTPError:
        raise fail(
            "PROVIDER_UNAVAILABLE", "is unavailable", "provider connection failed"
        ) from None
