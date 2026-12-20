import asyncio
import os

import pytest
from agentbus import Agent

from examples.poc.demo import MODULE, PLANNER, demo_config, wait_task

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.getenv("AGENTBUS_OUTAGE_TEST") != "1",
        reason="set AGENTBUS_OUTAGE_TEST=1 to enable the NATS outage test",
    ),
]


async def compose(*args):
    from scripts.testenv import COMPOSE, compose_env

    command = await asyncio.create_subprocess_exec(*COMPOSE, *args, env=compose_env())
    assert await command.wait() == 0


async def test_outbox_recovers_after_nats_stops():
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-2")) as planner,
    ):
        await compose("stop", "nats")
        try:
            queued = await manager.create_task(
                name="Drain the outbox", module_id=MODULE, role_id=PLANNER,
            )
            assert queued["status"] == "pending"
            member = await manager.membership()
            document = await manager.publish_task_md_file(
                queued["id"], trace_id=queued["trace_id"],
                from_endpoint={"role_id": member["role_id"], "worker_id": member["worker_id"]},
                to_endpoint={"role_id": PLANNER}, subject="NATS outage",
                content="Saved while delivery is unavailable.",
            )
            source = await manager.get_task_md_file(queued["id"], document["file_name"])
            assert source.body == "Saved while delivery is unavailable."
        finally:
            await compose("up", "-d", "--wait", "nats")

        @planner.task(PLANNER)
        async def handler(task):
            assert (await task.pull_file()).file_name == source.file_name
            await task.publish_result(
                subject="Delivered after reconnect",
                content="The queued request survived.", final=True,
            )

        worker = asyncio.create_task(planner.run())
        try:
            completed = await wait_task(manager, queued["task_id"], timeout=35)
            result = await manager.get_task_md_file(queued["id"], completed["result_file_name"])
            assert result.metadata.history[0].id == queued["dispatch_message_id"]
            assert completed["attempt_count"] == 1
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
