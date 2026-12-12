"""Negative cases: each passes only for the expected rejection, never for any exception.

A bad input is rejected as isError=true with the reason in the text, except by map_project_graph, which answers
status=error with error.code. A broken connection, an unexpected exception or an accepted bad input is a failed check.
"""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack

from .common import GRAPH_SCHEMA, ClientSession, E2EContext, describe, open_session, result_is_error, result_structured
from .discovery import Sessions

# Exception class names of a refused or unreachable connection, also inside ExceptionGroups and cause chains.
CONNECTION_ERRORS = frozenset({"ConnectError", "ConnectionRefusedError", "ConnectTimeout", "ConnectionError"})


def error_names(exc: BaseException) -> set[str]:
    """Class names of an exception, its group members, causes and contexts."""
    names, pending, seen = set(), [exc], set()
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        names.add(type(current).__name__)
        pending.extend(getattr(current, "exceptions", None) or ())
        pending.extend((current.__cause__, current.__context__))
    return names


async def expect_tool_error(ctx: E2EContext, name: str, session: ClientSession, tool: str, arguments: dict, fragment: str) -> None:
    """The tool must answer isError=true and its text must contain `fragment` (the reason)."""
    try:
        result = await asyncio.wait_for(session.call_tool(tool, arguments), timeout=ctx.timeout_s)
    except Exception as exc:
        ctx.record(name, "fail", "expected a tool error with %r, got an exception: %s" % (fragment, describe(exc)), code="E_INTERNAL")
        return
    bad, message = result_is_error(result)
    if not bad:
        ctx.record(name, "fail", "the bad input was accepted (expected %r)" % fragment, code="E_INTERNAL")
    elif fragment not in message:
        ctx.record(name, "fail", "rejected for another reason, expected %r: %s" % (fragment, message[:200]), code="E_INTERNAL")
    else:
        ctx.record(name, "pass", "rejected with %r" % fragment)


async def expect_graph_error(ctx: E2EContext, name: str, session: ClientSession, project: dict, code: str) -> None:
    """map_project_graph must answer a structured status=error with exactly `code` (and no isError)."""
    try:
        result = await asyncio.wait_for(session.call_tool("map_project_graph", {"project": project}), timeout=ctx.timeout_s)
    except Exception as exc:
        ctx.record(name, "fail", "expected status=error %s, got an exception: %s" % (code, describe(exc)), code=code)
        return
    bad, message = result_is_error(result)
    response = result_structured(result)
    error = response.get("error") if isinstance(response, dict) else None
    if bad:
        ctx.record(name, "fail", "isError instead of a structured response: %s" % message[:200], code=code)
    elif not (isinstance(response, dict) and response.get("status") == "error" and isinstance(error, dict)):
        ctx.record(name, "fail", "expected status=error code=%s, got status=%s" % (
            code, response.get("status") if isinstance(response, dict) else type(response).__name__), code=code)
    elif error.get("code") != code:
        ctx.record(name, "fail", "expected code=%s, got %s" % (code, error.get("code")), code=str(error.get("code")))
    else:
        ctx.record(name, "pass", "rejected with %s (stage %s)" % (code, error.get("stage")))


async def check_unreachable(ctx: E2EContext) -> None:
    """A bogus endpoint must fail fast with a CONNECTION error, not hang and not fail for another reason."""
    try:
        async with AsyncExitStack() as stack:
            await asyncio.wait_for(open_session(stack, "http://127.0.0.1:9/mcp", 5.0), timeout=10.0)
        ctx.record("negative.unreachable", "fail", "unexpected connection to the test endpoint", code="E_INTERNAL")
    except Exception as exc:
        names = error_names(exc)
        if names & CONNECTION_ERRORS:
            ctx.record("negative.unreachable", "pass", "connection failed as expected (%s)" % sorted(names & CONNECTION_ERRORS))
        else:
            ctx.record("negative.unreachable", "fail", "not a connection error: %s" % sorted(names), code="E_INTERNAL")


async def check_negatives(ctx: E2EContext, sessions: Sessions) -> None:
    semantic, planning = sessions.semantic, sessions.planning
    if semantic is None:
        ctx.record("negative.semantic-skipped", "fail", "no semantic session", code="E_INTERNAL")
    else:
        empty = {"schema_version": GRAPH_SCHEMA, "hierarchy": [], "works": []}
        unknown_parent = {
            "schema_version": GRAPH_SCHEMA,
            "hierarchy": [{"id": "S1", "name": "Section", "level": 2, "parent_id": "MISSING"}],
            "works": [{"id": "W1", "name": "Work", "volume": 1, "measurement": "m3", "hierarchy_id": "S1"}],
        }
        await expect_graph_error(ctx, "negative.graph-empty", semantic, empty, "E_GRAPH_EMPTY")
        await expect_graph_error(ctx, "negative.graph-unknown-parent", semantic, unknown_parent, "E_GRAPH_UNKNOWN_PARENT")
        await expect_graph_error(ctx, "negative.graph-bad-schema", semantic,
                                 {"schema_version": "project-graph/v0", "hierarchy": [], "works": []}, "E_GRAPH_SCHEMA_INVALID")
        await expect_tool_error(ctx, "negative.unknown-tool", semantic, "no_such_tool_xyz", {}, "no_such_tool_xyz")
    if planning is None:
        ctx.record("negative.planning-skipped", "fail", "no planning session", code="E_INTERNAL")
    else:
        await expect_tool_error(
            ctx, "negative.bad-csv-scheme", planning, "schedule_project",
            {"csv_url": "ftp://example.invalid/plan.csv", "algorithm": "heft", "optimization_objective": "min_time"},
            "E_URL_INVALID")
    await check_unreachable(ctx)
