"""Shared hello_world tool logic (legacy HTTP adapter calls this)."""

from __future__ import annotations


def hello_world(name: str = "world") -> str:
    """Return a greeting. Optional name defaults to world."""
    return f"Hello, {name}!"


HELLO_WORLD_TOOL = {
    "name": "hello_world",
    "description": "Return a greeting. Optional name defaults to world.",
    "inputSchema": {
        "type": "object",
        "properties": {
            "name": {
                "type": "string",
                "description": "Name to greet",
                "default": "world",
            }
        },
        "additionalProperties": False,
    },
}
