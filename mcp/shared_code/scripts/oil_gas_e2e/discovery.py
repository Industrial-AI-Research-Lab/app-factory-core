
from __future__ import annotations

import json
from contextlib import AsyncExitStack
from dataclasses import dataclass

from .common import GRAPH_SCHEMA, ClientSession, E2EContext, describe, open_session

EXPECTED_PLANNING_TOOLS = frozenset({"schedule_project", "generate_contractor", "schedule_project_file"})
EXPECTED_SEMANTIC_TOOLS = frozenset({"map_project_graph"})


@dataclass
class Sessions:
    planning: ClientSession | None
    semantic: ClientSession | None


async def _discover(ctx: E2EContext, stack: AsyncExitStack, label: str, url: str, expected: frozenset) -> ClientSession | None:
    """initialize + tools/list; the server must offer exactly the expected tools."""
    try:
        session = await open_session(stack, url, ctx.timeout_s)
        names = {tool.name for tool in (await session.list_tools()).tools}
    except Exception as exc:
        ctx.record(f"{label}.discovery", "fail", describe(exc), code="E_INTERNAL")
        return None
    if names != expected:
        ctx.record(f"{label}.discovery", "fail", "tool mismatch expected=%s actual=%s" % (sorted(expected), sorted(names)),
                   code="E_INTERNAL")
        return None
    ctx.record(f"{label}.discovery", "pass", "tools=%s" % sorted(names))
    return session


async def check_discovery(ctx: E2EContext, stack: AsyncExitStack) -> Sessions:
    """Both sessions live as long as `stack`; a server that fails discovery gives None and a failed check."""
    planning = await _discover(ctx, stack, "planning", ctx.planning_url, EXPECTED_PLANNING_TOOLS)
    semantic = await _discover(ctx, stack, "semantic", ctx.semantic_url, EXPECTED_SEMANTIC_TOOLS)
    return Sessions(planning=planning, semantic=semantic)


def load_demo_graph(ctx: E2EContext) -> dict:
    """The demo is a project-graph/v1 object, sent to map_project_graph unchanged. {} when it cannot be used."""
    try:
        data = json.loads(ctx.demo_path.read_text(encoding="utf-8"))
    except Exception as exc:
        ctx.record("demo.load", "fail", describe(exc), code="E_GRAPH_SCHEMA_INVALID")
        return {}
    data = data if isinstance(data, dict) else {}
    works, hierarchy = data.get("works"), data.get("hierarchy")
    if data.get("schema_version") != GRAPH_SCHEMA or not isinstance(works, list) or not works \
            or not isinstance(hierarchy, list) or not hierarchy:
        ctx.record("demo.load", "fail", "not a %s object with hierarchy[] and works[]: %s" % (GRAPH_SCHEMA, ctx.demo_path),
                   code="E_GRAPH_SCHEMA_INVALID")
        return {}
    if not 50 <= len(works) <= 100:
        ctx.record("demo.load", "fail", "demo must have 50..100 works, got %d" % len(works), code="E_GRAPH_LIMIT_EXCEEDED")
        return {}
    ctx.record("demo.load", "pass", "works=%d hierarchy=%d" % (len(works), len(hierarchy)))
    return data
