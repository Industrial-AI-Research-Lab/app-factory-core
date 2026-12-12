
import logging
import os
from urllib.parse import urlsplit

import httpx


logger = logging.getLogger(__name__)

DOWNLOAD_TIMEOUT = float(os.getenv("DOWNLOAD_TIMEOUT", "300"))
UPLOAD_TIMEOUT = float(os.getenv("UPLOAD_TIMEOUT", "300"))
MAX_INPUT_BYTES = int(
    os.getenv("MAX_INPUT_BYTES", str(100 * 1024 * 1024))
)

_DEFAULT_PORTS = {"http": 80, "https": 443}


def _origin(url: str) -> str | None:
    try:
        parts = urlsplit(url.strip())

        if (
            parts.scheme.lower() not in _DEFAULT_PORTS
            or not parts.hostname
            or parts.username
            or parts.password
        ):
            return None

        port = parts.port or _DEFAULT_PORTS[parts.scheme.lower()]

        return (
            f"{parts.scheme.lower()}://"
            f"{parts.hostname.lower()}:{port}"
        )

    except ValueError:
        return None


def _check_presigned_url(
    url: str,
    allowed_origins_env: str,
) -> None:
    """
    Validate a presigned URL against an environment allowlist.

    HTTPS is required unless ALLOW_INSECURE_OBJECT_STORAGE=true.
    An empty allowlist denies all URLs.
    """

    allowed = {
        _origin(entry)
        for entry in os.environ.get(
            allowed_origins_env, ""
        ).split(",")
        if entry.strip()
    }
    allowed.discard(None)

    insecure = (
        os.environ.get(
            "ALLOW_INSECURE_OBJECT_STORAGE", "false"
        ).strip().casefold() == "true"
    )

    origin = _origin(url)
    scheme = urlsplit(url.strip()).scheme.lower()

    scheme_ok = scheme == "https" or (
        insecure and scheme == "http"
    )

    if origin is None or origin not in allowed or not scheme_ok:
        raise ValueError(
            f"URL origin is not allowed. "
            f"Check {allowed_origins_env}"
        )


async def download_file(
    download_url: str,
    max_bytes: int | None = None,
) -> bytes:
    _check_presigned_url(
        download_url,
        "DOWNLOAD_ALLOWED_ORIGINS",
    )

    limit = MAX_INPUT_BYTES if max_bytes is None else max_bytes

    if limit <= 0:
        raise ValueError("max_bytes must be positive")

    logger.info("[download] Starting file download")

    async with httpx.AsyncClient(
        timeout=DOWNLOAD_TIMEOUT,
        follow_redirects=False,
    ) as client:

        async with client.stream(
            "GET",
            download_url,
        ) as response:

            if response.is_redirect:
                raise RuntimeError(
                    "Redirects are not allowed for presigned GET"
                )

            response.raise_for_status()

            content_length = response.headers.get(
                "Content-Length"
            )

            if (
                content_length is not None
                and int(content_length) > limit
            ):
                raise ValueError(
                    f"Downloaded file exceeds {limit} bytes"
                )

            data = bytearray()

            async for chunk in response.aiter_bytes():
                data.extend(chunk)

                if len(data) > limit:
                    raise ValueError(
                        f"Downloaded file exceeds {limit} bytes"
                    )

    result = bytes(data)

    if not result:
        raise ValueError("Downloaded file is empty")

    logger.info(
        "[download] Completed, size=%d bytes",
        len(result),
    )

    return result


async def upload_document(
    upload_url: str,
    content: bytes,
    content_type: str,
) -> None:
    """content_type must match the Content-Type used to sign the PUT URL, if signed."""

    _check_presigned_url(
        upload_url,
        "UPLOAD_ALLOWED_ORIGINS",
    )

    if not content_type or not content_type.strip():
        raise ValueError("content_type must not be empty")

    logger.info(
        "[upload] Starting upload, size=%d bytes, content_type=%s",
        len(content),
        content_type,
    )

    async with httpx.AsyncClient(
        timeout=UPLOAD_TIMEOUT,
        follow_redirects=False,
    ) as client:

        response = await client.put(
            upload_url,
            content=content,
            headers={
                "Content-Type": content_type,
            },
        )

        response.raise_for_status()

    logger.info(
        "[upload] Completed, status=%d",
        response.status_code,
    )
