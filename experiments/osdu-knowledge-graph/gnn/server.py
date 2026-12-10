import asyncio
import json
import os
from datetime import timedelta
from pathlib import Path

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel

from .graph import QUERY, Subgraph
from .model import ARCHITECTURE, DEFAULT_CATALOG, load_model, result

mcp = FastMCP("volve-gnn", host="0.0.0.0", port=int(os.getenv("PORT", "8080")))


class EmbeddingResult(BaseModel):
    architecture: str
    wellbore_id: str
    model_id: str
    model_version: str
    weights_sha256: str
    node_count: int
    edge_count: int
    subgraph_sha256: str
    volve_commit: str | None
    vector: list[float]
    max_abs_deviation: float | None
    tolerance: float | None
    reference_passed: bool | None


def query_rows(response):
    blocks = [block.text for block in response.content if block.type == "text"]
    if response.isError:
        raise ValueError("FalkorDB MCP rejected the subgraph query")
    payload = response.structuredContent
    if payload is None:
        payload = json.loads("\n".join(blocks))
    rows = payload.get("data") if isinstance(payload, dict) else payload
    if not isinstance(rows, list) or not all(
        isinstance(row, dict) and set(row) == {"id", "label", "edge"}
        and all(isinstance(value, str) for value in row.values())
        for row in rows
    ):
        raise ValueError("FalkorDB MCP returned invalid subgraph rows")
    return rows


async def read_subgraph(wellbore_id):
    url = os.environ["FALKORDB_READONLY_MCP_URL"]
    async with asyncio.timeout(20):
        async with streamablehttp_client(url, timeout=timedelta(seconds=15)) as streams:
            async with ClientSession(*streams[:2]) as session:
                await session.initialize()
                response = await session.call_tool(
                    "query_graph_readonly",
                    {"graphName": os.getenv("FALKORDB_GRAPH", "osdu-volve"),
                     "query": QUERY, "params": {"wellbore_id": wellbore_id}},
                )
    return Subgraph.from_rows(wellbore_id, query_rows(response))


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def gnn_embed(model_id: str, wellbore_id: str) -> EmbeddingResult:
    """Compute the given Volve wellbore embedding on CPU with local model weights."""
    prefix = "osdu:master-data--Wellbore:"
    if (not model_id.strip() or not wellbore_id.startswith(prefix)
            or wellbore_id == prefix or wellbore_id != wellbore_id.strip()):
        raise ValueError("Supply a model_id and canonical OSDU wellbore_id")
    catalog = Path(os.getenv("GNN_MODEL_CATALOG", str(DEFAULT_CATALOG)))
    entry, checksum, weights = load_model(catalog, model_id)
    references = json.loads(DEFAULT_CATALOG.with_name("references.json").read_bytes())
    graph = await read_subgraph(wellbore_id)
    return EmbeddingResult(
        architecture=ARCHITECTURE, **result(graph, entry, checksum, weights, references)
    )


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
