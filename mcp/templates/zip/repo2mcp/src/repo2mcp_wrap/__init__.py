from __future__ import annotations

from typing import Any

__all__ = ["main", "mcp"]


def __getattr__(name: str) -> Any:
    if name in {"main", "mcp"}:
        from repo2mcp_wrap.server import main, mcp

        return main if name == "main" else mcp
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
