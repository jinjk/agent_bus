import asyncio
import os

import pytest
from agentbus import Agent

from examples.poc.demo import ROOT, demo_config, wait_task

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.getenv("AGENTBUS_OUTAGE_TEST") != "1",
        reason="requires exclusive use of the local test stack",
    ),
]


async def compose(*args):
    command = await asyncio.create_subprocess_exec(
        "docker",
        "compose",
        "--env-file",
        "deploy/.env",
        "-f",
        "deploy/docker-compose.yml",
        *args,
        cwd=ROOT,
    )
    assert await command.wait() == 0


async def test_outbox_recovers_after_nats_stops():
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-2")) as planner,
    ):
        await compose("stop", "nats")
        try:
            document = await manager.create_requirement(
                "NATS outage", "Saved while delivery is unavailable."
            )
            queued = await manager.delegate(
                trace_id=document.metadata["trace_id"],
                assigned_agent="planner-2",
                subject="Drain the outbox",
                inputs=[document.ref],
            )
            assert queued["status"] == "pending"
            assert (await manager.get_document(document.ref)).ref == document.ref
        finally:
            await compose("up", "-d", "--wait", "nats")

        @planner.task("planner")
        async def handler(task):
            await task.publish_result(
                subject="Delivered after reconnect",
                content="The queued request survived.",
            )

        worker = asyncio.create_task(planner.run())
        try:
            completed = await wait_task(manager, queued["task_id"], timeout=35)
            assert (await manager.get_document(completed["result"])).metadata[
                "history"
            ] == [document.ref]
            assert completed["attempt_count"] == 1
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
