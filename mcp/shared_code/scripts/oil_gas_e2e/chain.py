"""The positive path: map_project_graph, then schedule_project, chained by the returned URI."""

from __future__ import annotations

import asyncio

from .common import (
    ClientSession, E2EContext, describe, result_is_error, result_structured, utcnow, write_json,
)


async def check_map_project_graph(ctx: E2EContext, session: ClientSession | None, graph: dict) -> dict | None:
    """Returns the response only when status is `ready`; any other status is a failed check."""
    name = "semantic.map_project_graph"
    if session is None:
        ctx.record(name, "fail", "no session (discovery failed)", code="E_INTERNAL")
        return None
    try:
        result = await asyncio.wait_for(session.call_tool("map_project_graph", {"project": graph}),
                                        timeout=max(ctx.timeout_s, 310.0))
    except Exception as exc:
        ctx.record(name, "fail", describe(exc), code="E_GRAPH_MAPPING_FAILED")
        return None
    bad, message = result_is_error(result)
    if bad:
        ctx.record(name, "fail", message, code="E_GRAPH_MAPPING_FAILED")
        return None
    response = result_structured(result)
    if not isinstance(response, dict) or response.get("schema_version") != "semantic-graph-tool/v1":
        ctx.record(name, "fail", "response shape invalid", code="E_INTERNAL")
        return None
    status = response.get("status")
    if status == "needs_review":
        diagnostics = (response.get("result") or {}).get("diagnostics") or []
        codes = sorted({str(d.get("code")) for d in diagnostics if isinstance(d, dict)})
        ctx.record(name, "fail", "needs_review: %d diagnostics, codes=%s; no planning table exists, planning must not run"
                   % (len(diagnostics), codes), code=codes[0] if codes else "E_GRAPH_UNMAPPED")
        return None
    if status != "ready":
        error = response.get("error") or {}
        ctx.record(name, "fail", "status=%s stage=%s" % (status, error.get("stage")), code=str(error.get("code") or "E_INTERNAL"))
        return None
    graph_artifact = response.get("graph_artifact") or {}
    planning_artifact = response.get("planning_artifact") or {}
    uri = planning_artifact.get("uri")
    if not (isinstance(uri, str) and uri.startswith("s3://") and graph_artifact.get("artifact_id")
            and planning_artifact.get("artifact_id")):
        ctx.record(name, "fail", "ready without stored artifacts", code="E_GRAPH_ARTIFACT_FAILED")
        return None
    ctx.graph_artifact_id = str(graph_artifact["artifact_id"])
    ctx.planning_artifact_id = str(planning_artifact["artifact_id"])
    try:
        write_json(ctx.out_dir / ("graph-%s.json" % ctx.run_id),
                   {"run_id": ctx.run_id, "created_at": utcnow(), "response": response, "trace_ids": ctx.trace_ids})
    except Exception as exc:
        ctx.record(name, "fail", "save failed: %s" % type(exc).__name__, code="E_INTERNAL")
        return None
    ctx.record(name, "pass", "graph_artifact_id=%s planning_artifact_id=%s works=%s"
               % (ctx.graph_artifact_id, ctx.planning_artifact_id, planning_artifact.get("work_count")))
    return response


def check_schedule_shape(ctx: E2EContext, graph: dict, schedule: dict) -> bool:
    """Result 1.1 invariants a Gantt client relies on; every graph work id must be scheduled."""
    works = schedule.get("works")
    if schedule.get("schema_version") != "1.1" or not isinstance(works, list) or not works:
        ctx.record("schedule.shape", "fail", "ScheduleResult 1.1 expected with works[]", code="E_INTERNAL")
        return False
    if not schedule.get("project_start_date") or not schedule.get("project_end_date"):
        ctx.record("schedule.shape", "fail", "project dates missing", code="E_INTERNAL")
        return False
    scheduled_ids = {w.get("id") for w in works if isinstance(w, dict)}
    missing = [w["id"] for w in graph["works"] if w["id"] not in scheduled_ids]
    if missing:
        ctx.record("schedule.shape", "fail", "%d graph works missing from the schedule, e.g. %s" % (len(missing), missing[:3]),
                   code="E_SCHEDULING_FAILED")
        return False
    contractor_ids = {c.get("id") for c in (schedule.get("contractors") or []) if isinstance(c, dict)}
    dangling = [w.get("id") for w in works if w.get("contractor_id") and w.get("contractor_id") not in contractor_ids]
    if dangling:
        ctx.record("schedule.shape", "fail", "works reference unknown contractors: %s" % dangling[:3], code="E_INTERNAL")
        return False
    ctx.record("schedule.shape", "pass", "works=%d contractors=%d" % (len(works), len(contractor_ids)))
    return True


async def check_planning_call(ctx: E2EContext, session: ClientSession | None, graph: dict, mapped: dict) -> dict | None:
    """Calls schedule_project with the planning URI from map_project_graph, passed unchanged."""
    if session is None:
        ctx.record("planning.call", "fail", "no session (discovery failed)", code="E_INTERNAL")
        return None
    params = {"csv_url": mapped["planning_artifact"]["uri"], "algorithm": "heft", "optimization_objective": "min_time"}
    try:
        result = await asyncio.wait_for(session.call_tool("schedule_project", params), timeout=max(ctx.timeout_s, 300.0))
    except Exception as exc:
        ctx.record("planning.call", "fail", describe(exc), code="E_SCHEDULING_FAILED")
        return None
    bad, message = result_is_error(result)
    if bad:
        ctx.record("planning.call", "fail", message, code="E_SCHEDULING_FAILED")
        return None
    schedule = result_structured(result)
    if not isinstance(schedule, dict):
        ctx.record("planning.call", "fail", "ScheduleResult shape invalid", code="E_INTERNAL")
        return None
    if not check_schedule_shape(ctx, graph, schedule):
        return None
    artifact = {"artifact_id": ctx.schedule_artifact_id, "graph_artifact_id": ctx.graph_artifact_id,
                "planning_artifact_id": ctx.planning_artifact_id, "params": params, "schedule": schedule,
                "trace_ids": ctx.trace_ids}
    try:
        write_json(ctx.out_dir / ("schedule-%s.json" % ctx.schedule_artifact_id), artifact)
        write_json(ctx.out_dir / ("params-%s.json" % ctx.run_id),
                   {"run_id": ctx.run_id, "params": params, "trace_ids": ctx.trace_ids, "created_at": utcnow()})
    except Exception as exc:
        ctx.record("planning.call", "fail", describe(exc), code="E_INTERNAL")
        return None
    ctx.record("planning.call", "pass", "schedule_artifact_id=%s graph_artifact_id=%s works=%d"
               % (ctx.schedule_artifact_id, ctx.graph_artifact_id, len(schedule.get("works") or [])))
    return artifact
