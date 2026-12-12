"""Command line and the order of the checks; exit code 0 when everything is green, 1 when any check failed."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from contextlib import AsyncExitStack
from pathlib import Path

from .chain import check_map_project_graph, check_planning_call
from .common import E2EContext, utcnow, write_json
from .discovery import check_discovery, load_demo_graph
from .negatives import check_negatives


def parse_args(argv: list | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="oil-gas-e2e-check", description=(
        "End-to-end check (needs live MCP endpoints: local services or real ones). See docs/mcp/development.md, section 'Проверить работающую цепочку'."))
    parser.add_argument("--planning-url", default=os.environ.get("OIL_GAS_PLANNING_URL", "http://127.0.0.1:18086/mcp"))
    parser.add_argument("--semantic-url", default=os.environ.get("OIL_GAS_SEMANTIC_URL", "http://127.0.0.1:18085/mcp"))
    parser.add_argument("--demo-json", default=os.environ.get("OIL_GAS_DEMO_JSON", "mcp/shared_code/samples/oil-gas/oil-gas-demo-70-graph.json"),
                        help="project-graph/v1 object with 50..100 works; the path is relative to the working directory")
    parser.add_argument("--out-dir", default=os.environ.get("OIL_GAS_OUT_DIR", "mcp/shared_code/scripts/oil-gas-e2e-out"))
    parser.add_argument("--timeout", type=float, default=60.0)
    return parser.parse_args(argv)


async def run(args: argparse.Namespace) -> int:
    ctx = E2EContext(planning_url=args.planning_url, semantic_url=args.semantic_url, demo_path=Path(args.demo_json),
                     out_dir=Path(args.out_dir), timeout_s=float(args.timeout))
    async with AsyncExitStack() as stack:
        sessions = await check_discovery(ctx, stack)
        graph = load_demo_graph(ctx)
        if graph:
            mapped = await check_map_project_graph(ctx, sessions.semantic, graph)
            if mapped:
                await check_planning_call(ctx, sessions.planning, graph, mapped)
        await check_negatives(ctx, sessions)
    report = {"run_id": ctx.run_id, "created_at": utcnow(), "trace_ids": ctx.trace_ids,
              "checks": [{"name": c.name, "status": c.status, "code": c.code, "detail": c.detail} for c in ctx.checks],
              "status": "error" if ctx.failed else "ok"}
    try:
        write_json(ctx.out_dir / ("report-%s.json" % ctx.run_id), report)
    except OSError as exc:  # the report is also printed below; an unwritable directory must not hide the result
        report["report_file"] = "not written: %s" % type(exc).__name__
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 1 if ctx.failed else 0


def main(argv: list | None = None) -> None:
    raise SystemExit(asyncio.run(run(parse_args(argv))))
