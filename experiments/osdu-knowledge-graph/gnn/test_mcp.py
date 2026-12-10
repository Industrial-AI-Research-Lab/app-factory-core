import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx
from mcp.client.streamable_http import streamablehttp_client
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from .graph import QUERY, TARGET, Subgraph, canonical, digest
from .model import DEFAULT_CATALOG
from .server import mcp
from .train import train


class McpTest(unittest.IsolatedAsyncioTestCase):
    async def test_tool_over_mcp_with_read_only_upstream(self):
        upstream = FastMCP("falkor-test", stateless_http=True, json_response=True)
        data = json.loads(DEFAULT_CATALOG.with_name("control-subgraph.json").read_bytes())
        labels = dict(data["nodes"])
        calls = []

        @upstream.tool()
        def query_graph_readonly(graphName: str, query: str, params: dict) -> dict:
            calls.append((graphName, query, params))
            rows = [{"id": TARGET, "label": "Wellbore", "edge": ""}]
            for kind, start, end in data["edges"]:
                neighbor = end if start == TARGET else start
                rows.append({"id": neighbor, "label": labels[neighbor], "edge": kind})
            return {"data": rows}

        app = upstream.streamable_http_app()

        def transport(url, **kwargs):
            def client_factory(**options):
                return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), **options)

            return streamablehttp_client(url, httpx_client_factory=client_factory, **kwargs)

        settings = {"FALKORDB_READONLY_MCP_URL": "http://falkor.test/mcp",
                    "FALKORDB_GRAPH": "osdu-volve"}
        with tempfile.TemporaryDirectory() as folder:
            catalog = Path(folder) / "catalog.json"
            graph = Subgraph(TARGET, ((TARGET, "Wellbore"),), ())
            weights = canonical(train([graph], seed=570))
            weight_file = catalog.with_name("third.json")
            weight_file.write_bytes(weights)
            catalog.write_bytes(canonical({"models": [
                {"id": "third", "version": "2", "path": weight_file.name, "sha256": digest(weights)}
            ]}))
            settings["GNN_MODEL_CATALOG"] = str(DEFAULT_CATALOG)
            with (patch.dict(os.environ, settings),
                  patch("gnn.server.streamablehttp_client", transport)):
                async with app.router.lifespan_context(app):
                    async with create_connected_server_and_client_session(mcp._mcp_server) as client:
                        tools = await client.list_tools()
                        self.assertEqual([tool.name for tool in tools.tools], ["gnn_embed"])
                        self.assertTrue(tools.tools[0].annotations.readOnlyHint)
                        for model_id in ("volve-gnn-568", "volve-gnn-569"):
                            response = await client.call_tool(
                                "gnn_embed", {"model_id": model_id, "wellbore_id": TARGET}
                            )
                            self.assertFalse(response.isError, response.content)
                            self.assertTrue(response.structuredContent["reference_passed"])
                        with patch.dict(os.environ, {"GNN_MODEL_CATALOG": str(catalog)}):
                            arguments = {"model_id": "third", "wellbore_id": TARGET}
                            response = await client.call_tool("gnn_embed", arguments)
                            self.assertFalse(response.isError, response.content)
                            self.assertEqual(response.structuredContent["model_id"], "third")
                            weight_file.write_bytes(weights + b" ")
                            mismatch = await client.call_tool("gnn_embed", arguments)
                            self.assertTrue(mismatch.isError)
                            self.assertIn("SHA-256 mismatch", mismatch.content[0].text)
                            missing = await client.call_tool(
                                "gnn_embed", {**arguments, "model_id": "missing"}
                            )
                            self.assertTrue(missing.isError)
                            self.assertIn("Unknown model_id", missing.content[0].text)
        self.assertEqual(calls, [("osdu-volve", QUERY, {"wellbore_id": TARGET})] * 3)
