from __future__ import annotations

import re
from typing import Any

from storage.file_blob_store import PRESIGNED_TOOL_SEGMENT

ATTACHMENT_SOURCE_USER = "user"
ATTACHMENT_SOURCE_AGENT = "agent"
ATTACHMENT_SOURCES = frozenset({ATTACHMENT_SOURCE_USER, ATTACHMENT_SOURCE_AGENT})

_PRESIGNED_TOOL_KEY = re.compile("^" + re.escape(f"{PRESIGNED_TOOL_SEGMENT}/"))


def attachment_source(doc: dict[str, Any]) -> str:
    """Rows stored before ``source`` existed are classified by key layout: only
    the agents' presigned upload writes under the presigned-tool prefix."""
    stored = doc.get("source")
    if stored in ATTACHMENT_SOURCES:
        return stored
    object_key = str(doc.get("object_key") or "")
    if _PRESIGNED_TOOL_KEY.match(object_key):
        return ATTACHMENT_SOURCE_AGENT
    return ATTACHMENT_SOURCE_USER


def attachment_source_filter(source: str) -> dict[str, Any]:
    """Mongo filter for exactly the rows ``attachment_source`` assigns to ``source``.
    Raises ValueError for any other value."""
    if source not in ATTACHMENT_SOURCES:
        raise ValueError(f"unknown attachment source: {source!r}")
    key_rule: Any = _PRESIGNED_TOOL_KEY
    if source == ATTACHMENT_SOURCE_USER:
        key_rule = {"$not": _PRESIGNED_TOOL_KEY}
    unclassified = {
        "source": {"$nin": sorted(ATTACHMENT_SOURCES)},
        "object_key": key_rule,
    }
    return {"$or": [{"source": source}, unclassified]}
