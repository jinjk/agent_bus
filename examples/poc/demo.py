from __future__ import annotations

import asyncio
import json
import os
from contextlib import AsyncExitStack
from pathlib import Path

from agentbus import (
    Agent,
    Config,
    AgentMsg,
    TaskContext,
)

ROOT = Path(__file__).resolve().parents[2]

PROJECT = "project-11111111-1111-4111-8111-111111111111"
MODULE = "module-22222222-2222-4222-8222-222222222222"
PLANNER = "role-33333333-3333-4333-8333-333333333333"
REVIEWER = "role-cccccccc-cccc-4ccc-8ccc-cccccccccccc"
WORKERS = {
    "manager-1": "worker-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
    "planner-1": "worker-44444444-4444-4444-8444-444444444444",
    "planner-2": "worker-44444444-4444-4444-8444-444444444445",
    "reviewer-1": "worker-dddddddd-dddd-4ddd-8ddd-dddddddddddd",
}


def demo_config(agent_id: str) -> Config:
    testing = os.getenv("AGENTBUS_TEST_STACK") == "1"
    data_dir = ROOT / ("build/test-stack" if testing else "build")
    env_file = data_dir / ".env" if testing else ROOT / "deploy/.env"
    secrets = dict(
        line.split("=", 1)
        for line in env_file.read_text().splitlines()
        if "=" in line and not line.startswith("#")
    )
    tokens = json.loads((data_dir / "dev-credentials.json").read_text())
    passwords = {
        "manager-1": "MANAGER_NATS_PASSWORD",
        "planner-1": "PLANNER_NATS_PASSWORD",
        "planner-2": "PLANNER2_NATS_PASSWORD",
        "reviewer-1": "REVIEWER_NATS_PASSWORD",
    }
    return Config(
        tokens[agent_id],
        WORKERS[agent_id],
        PROJECT,
        nats_password=secrets[passwords[agent_id]],
        registry_url=f"http://localhost:{secrets.get('REGISTRY_PORT', '8080')}",
        nats_url=f"nats://localhost:{secrets.get('NATS_PORT', '4222')}",
        workspace=data_dir / agent_id,
    )


async def wait_task(
    agent: Agent, task_id: str, *, terminal: str = "completed", timeout: float = 65
) -> dict:
    async def poll():
        while True:
            task = await agent.request("GET", f"{agent.prefix}/tasks/{task_id}")
            if task["status"] == terminal:
                return task
            if task["status"] in {"failed", "cancelled", "completed"}:
                raise RuntimeError(
                    f"{task_id} reached {task['status']}: {task['attempts']}"
                )
            await asyncio.sleep(0.2)

    return await asyncio.wait_for(poll(), timeout)


async def run_demo() -> dict:
    async with AsyncExitStack() as stack:
        manager, planner, other_planner, reviewer = [
            await stack.enter_async_context(Agent(demo_config(identity)))
            for identity in ("manager-1", "planner-1", "planner-2", "reviewer-1")
        ]
        executions = []

        async def plan(task: TaskContext):
            if not task.responses:
                executions.append(task.task_id)
                result = await task.publish_result(
                    subject="Implementation plan", content="# Plan\n\nAdd authentication.",
                )
                await task.set_session("demo-" + task.task_id)
                await task.request_many([{
                    "to": {"role_id": REVIEWER, "worker_id": WORKERS["reviewer-1"]},
                    "content": "Review the plan",
                    "files": [result["file_name"]],
                    "reply_to": (await task.agent.membership())["role_subject"],
                }], timeout=45)
                return
            assert task.session_ref == "demo-" + task.task_id
            assert task.responses[0].content == "Approved"
            await task.transition("complete", {})

        async def review(message: AgentMsg):
            document = await reviewer.get_task_md_file(message.task_id, message.files[0])
            assert document.metadata.task_id == message.task_id
            assert "Add authentication" in document.body
            await reviewer.reply(message, "Approved", key="review-" + message.id)

        for worker in (planner, other_planner):
            worker.task(PLANNER)(plan)
        reviewer.events["request"] = review
        workers = [asyncio.create_task(agent.run()) for agent in (planner, other_planner, reviewer)]
        try:
            task = await manager.create_task(
                module_id=MODULE, role_id=PLANNER, name="Plan authentication"
            )
            finished = await wait_task(manager, task["id"])
            history = await manager.request("GET", f"{manager.prefix}/tasks/{task['id']}/history")
            replies = [
                item["envelope"] for item in history["items"]
                if item["envelope"].get("content") == "Approved"
            ]
            assert len(replies) == 1
            parent = replies[0]["in_reply_to"]
            request = next(item["envelope"] for item in history["items"] if item["message_id"] == parent)
            return {
                "task": finished["id"], "files": finished["files"],
                "planner_executions": len(executions),
                "lineage": [request["id"], replies[0]["id"]],
            }
        finally:
            for task in workers:
                task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run_demo()), indent=2))
