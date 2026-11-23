from __future__ import annotations

import asyncio
import os
from pathlib import Path

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


async def run() -> None:
    mode = os.environ["AGENTBUS_STUB_MODE"]
    if mode == "exit":
        return
    if mode == "hang":
        await asyncio.Event().wait()
    if "AGENTBUS_TOKEN" in os.environ or "AGENTBUS_NATS_PASSWORD" in os.environ:
        raise RuntimeError("runner credentials reached the stub")
    headers = {"Authorization": "Bearer " + os.environ["AGENTBUS_TASK_TOKEN"]}
    async with httpx.AsyncClient(headers=headers, trust_env=False) as http:
        async with streamable_http_client(
            os.environ["AGENTBUS_TASK_MCP_URL"], http_client=http
        ) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                task = (await session.call_tool("get_task")).structuredContent
                ref = task["inputs"][0]
                source = await session.call_tool(
                    "pull_document", {"doc_id": ref["id"], "revision": ref["revision"]}
                )
                if source.isError:
                    raise RuntimeError("Unable to pull task input")
                Path("outputs/plan.md").write_text(
                    f"# Stub result\n\nReviewed {ref['id']}:{ref['revision']}.\n"
                )
                result = await session.call_tool(
                    "publish_result",
                    {"subject": "Stub harness result", "content_path": "plan.md"},
                )
                if result.isError:
                    raise RuntimeError("Unable to publish task output")
                if mode == "publish-then-hang":
                    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(run())
