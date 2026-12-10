import hashlib
import io
from urllib.parse import unquote, urlsplit
from zipfile import BadZipFile, ZipFile
from zlib import error as DecompressionError

import httpx
from mcp.server.fastmcp.exceptions import ToolError

from .settings import ModelArtifact


def attachment_url(value: str, prefixes: list[str]) -> str:
    url = urlsplit(value)
    path = unquote(url.path)
    if (
        url.username is not None
        or url.fragment
        or not url.query
        or "%" in path
        or "\\" in path
        or any(part in {".", ".."} for part in path.split("/"))
        or any(ord(ch) < 32 for ch in value + path)
    ):
        raise ToolError("Invalid attachment URL")
    for prefix in prefixes:
        allowed = urlsplit(prefix)
        if (
            url.scheme == allowed.scheme
            and url.netloc == allowed.netloc
            and url.path.startswith(allowed.path)
            and path != unquote(allowed.path)
        ):
            return value
    raise ToolError("Attachment URL is outside the configured storage paths")


async def read_bounded(
    client: httpx.AsyncClient, url: str, headers: dict, limit: int
) -> bytes:
    async with client.stream("GET", url, headers=headers) as response:
        response.raise_for_status()
        data = bytearray()
        async for chunk in response.aiter_bytes(65536):
            if len(chunk) > limit - len(data):
                raise ToolError("File exceeds the configured size limit")
            data.extend(chunk)
        return bytes(data)


def check_archive(raw: bytes, limit: int, model: ModelArtifact | None = None) -> None:
    try:
        with ZipFile(io.BytesIO(raw)) as archive:
            entries = archive.infolist()
            if sum(entry.file_size for entry in entries) > limit:
                raise ToolError("Expanded archive exceeds the configured size limit")
            if model:
                matches = [
                    e for e in entries if e.filename == model.member and not e.is_dir()
                ]
                if len(matches) != 1:
                    raise ToolError("Expected exactly one configured weights file")
                with archive.open(matches[0]) as weights:
                    digest = hashlib.file_digest(weights, "sha256").hexdigest()
                if digest != model.sha256:
                    raise ToolError("Weights SHA-256 mismatch")
    except (BadZipFile, RuntimeError, OSError, DecompressionError):
        raise ToolError("Unreadable ZIP archive") from None
