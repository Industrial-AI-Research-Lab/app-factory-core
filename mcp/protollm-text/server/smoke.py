import asyncio
import json
import os

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


async def main():
    url = os.environ.get("MCP_URL", "http://127.0.0.1:8080/mcp")
    async with (
        httpx.AsyncClient(
            headers={"Authorization": f"Bearer {os.environ['MCP_ACCESS_TOKEN']}"},
            timeout=30,
        ) as http,
        streamable_http_client(url, http_client=http) as (read, write, _),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        tools = await session.list_tools()
        assert [t.name for t in tools.tools] == ["protollm_split_text"]
        text = "При снижении подачи насоса проверьте давление на входе и ток двигателя. Проверьте фильтр и обратный клапан. Запишите результаты измерений в журнал."
        arguments = {"text": text, "source_id": "pump-note", "chunk_size": 80}
        first = await session.call_tool("protollm_split_text", arguments)
        second = await session.call_tool("protollm_split_text", arguments)
        assert not first.isError and not second.isError
        payload = first.structuredContent
        assert payload == second.structuredContent
        assert payload["component"] == "ProtoLLM.RecursiveSplitter"
        assert payload["protollm_version"] == "0.1.8"
        assert len(payload["chunks"]) > 1
        assert all(
            c["source_id"] == "pump-note"
            and 0 < len(c["text"]) <= 80
            and c["text"] in text
            for c in payload["chunks"]
        )
        assert len({c["id"] for c in payload["chunks"]}) == len(payload["chunks"])
        print(json.dumps(payload, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
