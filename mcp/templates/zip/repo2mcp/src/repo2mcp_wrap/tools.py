from __future__ import annotations

import json
import tempfile
from pathlib import Path

from mcp.server.fastmcp import FastMCP

from repo2mcp_wrap.settings import get_settings
from repo2mcp_wrap.signed_io import download_to_file, upload_bytes


def register_tools(mcp: FastMCP) -> None:
    @mcp.tool()
    def hello_world(name: str = "world") -> str:
        return f"Hello, {name}!"

    @mcp.tool()
    async def copy_by_url(
        input_url: str,
        output_url: str,
        expected_sha256: str | None = None,
        content_type: str = "application/octet-stream",
    ) -> str:
        """Metadata only (sha256, size_bytes, content_type); never payload bytes."""
        settings = get_settings()
        with tempfile.TemporaryDirectory(prefix="repo2mcp-") as tmp:
            path = Path(tmp) / "payload.bin"
            await download_to_file(
                input_url,
                path,
                max_bytes=settings.max_download_bytes,
                expected_sha256=expected_sha256,
            )
            payload = path.read_bytes()
            uploaded = await upload_bytes(
                output_url,
                payload,
                content_type=content_type,
            )
        return json.dumps(
            {
                "sha256": uploaded.sha256,
                "size_bytes": uploaded.size_bytes,
                "content_type": uploaded.content_type,
            },
            separators=(",", ":"),
        )
