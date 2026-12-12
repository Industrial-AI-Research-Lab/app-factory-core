
from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

try:
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client
except ImportError:  # keep the import error structured, not a traceback dump
    print(json.dumps({"status": "error", "code": "E_INTERNAL",
                      "hint": "mcp SDK not installed (mcp[cli]==1.23.3 per mcp/*/server/requirements.txt)"}))
    raise SystemExit(2)

__all__ = (
    "CheckReport", "ClientSession", "E2EContext", "GRAPH_SCHEMA", "describe", "open_session", "result_is_error",
    "result_structured", "result_text", "utcnow", "write_json",
)

GRAPH_SCHEMA = "project-graph/v1"


@dataclass
class CheckReport:
    name: str
    status: str  # "pass" | "fail"
    detail: str = ""
    code: str = ""


@dataclass
class E2EContext:
    planning_url: str
    semantic_url: str
    demo_path: Path
    out_dir: Path
    timeout_s: float = 60.0
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    schedule_artifact_id: str = field(default_factory=lambda: "sched-" + uuid.uuid4().hex[:12])
    graph_artifact_id: str = ""  # filled from map_project_graph (service-issued id)
    planning_artifact_id: str = ""  # filled from map_project_graph (service-issued id)
    checks: list = field(default_factory=list)

    def record(self, name: str, status: str, detail: str = "", code: str = "") -> None:
        self.checks.append(CheckReport(name, status, detail, code))

    @property
    def failed(self) -> bool:
        return any(c.status != "pass" for c in self.checks)

    @property
    def trace_ids(self) -> dict:
        return {"run_id": self.run_id, "graph_artifact_id": self.graph_artifact_id,
                "planning_artifact_id": self.planning_artifact_id,
                "schedule_artifact_id": self.schedule_artifact_id}


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def describe(exc: BaseException) -> str:
    """Exception class and the first 300 characters of its message."""
    return "%s: %s" % (type(exc).__name__, str(exc)[:300])


def result_text(result) -> str:
    try:
        blocks = getattr(result, "content", None) or []
        return "\n".join((getattr(b, "text", "") or "") for b in blocks)
    except Exception:
        return ""


def result_is_error(result) -> tuple[bool, str]:
    """Parity with ExternalMCPClient._normalized_tool_status: isError=true is an error, never content."""
    if not bool(getattr(result, "isError", False) or getattr(result, "is_error", False)):
        return False, ""
    return True, result_text(result).strip()[:500] or "MCP tool returned isError=true"


def result_structured(result):
    structured = getattr(result, "structuredContent", None)
    if isinstance(structured, (dict, list)):
        return structured
    text = result_text(result)
    try:
        return json.loads(text) if text.strip() else None
    except Exception:
        return None


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


async def open_session(stack: AsyncExitStack, url: str, timeout_s: float) -> ClientSession:
    """Initialize over streamable-http; the SDK sends notifications/initialized itself."""
    read, write, _ = await stack.enter_async_context(streamablehttp_client(url, timeout=timeout_s))
    session = await stack.enter_async_context(ClientSession(read, write))
    await asyncio.wait_for(session.initialize(), timeout=timeout_s)
    return session
