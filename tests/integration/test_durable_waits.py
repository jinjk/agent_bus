"""Run against an isolated, seeded stack with no other workers."""
import asyncio
import os
from contextlib import AsyncExitStack

import pytest
from agentbus import Agent, AgentMsg, RegistryError

from examples.poc.demo import MODULE, PLANNER, REVIEWER, WORKERS, demo_config, wait_task

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(os.getenv("AGENTBUS_INTEGRATION") != "1", reason="set AGENTBUS_INTEGRATION=1 to run integration tests"),
]


async def claim(manager, planner):
    task = await manager.create_task(module_id=MODULE, role_id=PLANNER, name="Review")
    assert "worker_id" not in task
    path = f"{planner.prefix}/tasks/{task['id']}"
    await planner.request("POST", path + "/attempts", {})
    await planner.request("POST", path + "/attempts/1/session", {"session_ref": "original"})
    return task["id"], path


async def test_concurrent_waits_and_recovery():
    async with AsyncExitStack() as stack:
        manager, planner, reviewer, peer = [
            await stack.enter_async_context(Agent(demo_config(name)))
            for name in ("manager-1", "planner-1", "reviewer-1", "planner-2")
        ]
        tid, path = await claim(manager, planner)
        role_queue = (await planner.membership())["role_subject"]
        requests = [{"to": {"role_id": REVIEWER, "worker_id": WORKERS["reviewer-1"]},
                     "reply_to": role_queue, "content": question} for question in ("A", "B")]
        wait = path + "/attempts/1/wait"
        with pytest.raises(RegistryError, match="Forbidden"):
            await planner.request("POST", wait, {"requests": [
                requests[0], dict(requests[1], reply_to=(await reviewer.membership())["role_subject"])
            ]})
        assert not any(m["task_id"] == tid for m in (await reviewer.inbox())["messages"])
        parked = await planner.request("POST", wait, {"requests": requests})
        assert len(parked["waits"]) == 2
        messages = {m["content"]: AgentMsg.model_validate(m) for m in
                    (await reviewer.inbox())["messages"] if m["task_id"] == tid}
        with pytest.raises(RegistryError, match="Forbidden"):
            await peer.reply(messages["A"], "wrong worker")
        await reviewer.reply(messages["B"], "second")
        assert (await planner.request("GET", path))["status"] == "waiting"
        with pytest.raises(RegistryError, match="WaitClosed"):
            await reviewer.reply(messages["B"], "duplicate")
        await reviewer.reply(messages["A"], "first")
        async with Agent(demo_config("planner-1")) as restarted:
            assert any(m["task_id"] == tid for m in (await restarted.inbox())["pending"])
            assert not any(m["task_id"] == tid for m in (await peer.inbox())["pending"])
            assert (await restarted.request("GET", path))["agent_session_id"] == "original"
            attempt = await restarted.request("POST", path + "/attempts", {})
            assert [msg["content"] for msg in attempt["responses"]] == ["first", "second"]
            await restarted.request("POST", path + "/attempts/2/complete", {})


@pytest.mark.parametrize("terminal", ["cancelled", "failed"])
async def test_late_reply_cannot_resume(terminal):
    async with AsyncExitStack() as stack:
        manager, planner, reviewer = [
            await stack.enter_async_context(Agent(demo_config(name)))
            for name in ("manager-1", "planner-1", "reviewer-1")
        ]
        tid, path = await claim(manager, planner)
        await planner.request("POST", path + "/attempts/1/wait", {
            "timeout": 1 if terminal == "failed" else 60,
            "requests": [{"to": {"role_id": REVIEWER, "worker_id": WORKERS["reviewer-1"]},
                          "content": "Review"}],
        })
        message = next(AgentMsg.model_validate(m) for m in (await reviewer.inbox())["messages"]
                       if m["task_id"] == tid)
        if terminal == "cancelled":
            await manager.request("POST", path + "/cancel", {})
        await asyncio.wait_for(wait_task(manager, tid, terminal=terminal), 10)
        with pytest.raises(RegistryError, match="TerminalTask"):
            await reviewer.reply(message, "late")
