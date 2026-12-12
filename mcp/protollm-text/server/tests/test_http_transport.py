import asyncio
import socket
import threading
import time
from contextlib import contextmanager

import httpx
import uvicorn
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from protollm_text.server import create_app


@contextmanager
def serve(app):
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, log_level="error"))
    worker = threading.Thread(
        target=server.run, kwargs={"sockets": [listener]}, daemon=True
    )
    worker.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started:
            if time.monotonic() > deadline or not worker.is_alive():
                raise RuntimeError("Test HTTP server did not start")
            time.sleep(0.01)
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        worker.join(timeout=10)
        listener.close()
        assert not worker.is_alive()


def test_real_mcp_sdk_over_http_without_model():
    async def call(url):
        async with (
            httpx.AsyncClient(headers={"Authorization": "Bearer test-token"}) as http,
            streamable_http_client(url + "/mcp", http_client=http) as (read, write, _),
            ClientSession(read, write) as session,
        ):
            await session.initialize()
            tools = await session.list_tools()
            result = await session.call_tool(
                "protollm_split_text",
                {
                    "text": "Проверь насос. " * 20,
                    "source_id": "note",
                    "chunk_size": 80,
                },
            )
            assert [t.name for t in tools.tools] == ["protollm_split_text"]
            assert not result.isError
            return result.structuredContent

    with serve(create_app(access_token="test-token")) as url:
        payload = asyncio.run(call(url))
    assert len(payload["chunks"]) > 1
    assert payload["component"] == "ProtoLLM.RecursiveSplitter"
