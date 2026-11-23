from __future__ import annotations

import asyncio
import json
from contextlib import AsyncExitStack
from pathlib import Path

from agentbus import (
    Agent,
    Config,
    InferenceDependencyChangedEnvelope,
    TaskContext,
)

ROOT = Path(__file__).resolve().parents[2]


def demo_config(agent_id: str) -> Config:
    secrets = dict(
        line.split("=", 1)
        for line in (ROOT / "deploy/.env").read_text().splitlines()
        if "=" in line and not line.startswith("#")
    )
    tokens = json.loads((ROOT / "build/dev-credentials.json").read_text())
    passwords = {
        "manager-1": "MANAGER_NATS_PASSWORD",
        "planner-1": "PLANNER_NATS_PASSWORD",
        "planner-2": "PLANNER2_NATS_PASSWORD",
        "reviewer-1": "REVIEWER_NATS_PASSWORD",
    }
    return Config(
        tokens[agent_id],
        agent_id,
        "PROJECT-001",
        nats_password=secrets[passwords[agent_id]],
        registry_url=f"http://localhost:{secrets.get('REGISTRY_PORT', '8080')}",
        nats_url=f"nats://localhost:{secrets.get('NATS_PORT', '4222')}",
        workspace=ROOT / "build" / agent_id,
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
        handled = []
        stale_event = asyncio.get_running_loop().create_future()
        requirement_id = None

        async def stale(event: InferenceDependencyChangedEnvelope):
            if not stale_event.done() and event.payload.caused_by.id == requirement_id:
                stale_event.set_result(event.payload)

        for worker in (planner, other_planner):
            worker.on("inference.dependency.changed")(stale)

            @worker.task("planner")
            async def plan(task: TaskContext):
                requirement = await task.pull_document()
                handled.append(task.task["task_id"])
                breakdown = task.workspace / "plan.json"
                breakdown.parent.mkdir(parents=True, exist_ok=True)
                breakdown.write_text(
                    json.dumps({"requirement": requirement.ref}), encoding="utf-8"
                )
                result = await task.publish_result(
                    subject="Implementation plan",
                    content=f"# Plan\n\nReview {requirement.ref['id']} requirements.",
                    files={"files/task-breakdown.json": breakdown},
                )
                await task.complete(result=result.ref)

        @reviewer.task("reviewer")
        async def review(task: TaskContext):
            plan = await task.pull_document()
            breakdown = await plan.fetch_file(
                "files/task-breakdown.json", task.workspace / "inputs"
            )
            assert (
                json.loads(breakdown.read_text(encoding="utf-8"))["requirement"]
                == plan.metadata["history"][0].model_dump()
            )
            await task.publish_result(
                subject="Plan review",
                content=f"# Review\n\nVerified {plan.ref['id']} scope.",
            )

        workers = [
            asyncio.create_task(worker.run())
            for worker in (planner, other_planner, reviewer)
        ]
        try:
            requirement = await manager.create_requirement(
                "Implement user authentication",
                "# Requirement\n\nDesign a sign-in flow.",
            )
            requirement_id = requirement.ref["id"]
            trace = requirement.metadata["trace_id"]
            plan_task = await manager.delegate(
                trace_id=trace,
                parent_task_id=requirement.metadata["task_id"],
                assigned_role="planner",
                subject="Plan authentication",
                inputs=[requirement.ref],
            )
            plan_task = await wait_task(manager, plan_task["task_id"])
            review_task = await manager.delegate(
                trace_id=trace,
                parent_task_id=plan_task["task_id"],
                assigned_agent="reviewer-1",
                subject="Review the plan",
                inputs=[plan_task["result"]],
            )
            review_task = await wait_task(manager, review_task["task_id"])
            lineage = await manager.lineage(review_task["result"])
            assert [(item["id"], item["revision"]) for item in lineage] == [
                tuple(plan_task["result"][key] for key in ("id", "revision")),
                (requirement.ref["id"], requirement.ref["revision"]),
            ]
            assert handled == [plan_task["task_id"]]
            updated = await manager.revise(
                requirement.ref, "# Requirement\n\nAdd OAuth2 sign-in."
            )
            assert (
                await manager.get_document(requirement.ref)
            ).body == requirement.body
            assert (
                await manager.request(
                    "GET", manager.prefix + "/documents/" + updated["id"] + "/current"
                )
                == updated
            )
            assert (
                await asyncio.wait_for(stale_event, 15)
            ).caused_by.model_dump() == updated
            for identity, result in (
                (plan_task["attempts"][0]["agent_id"], plan_task["result"]),
                ("reviewer-1", review_task["result"]),
            ):
                stale_items = (
                    await manager.request(
                        "GET", manager.prefix + "/staleness?agent=" + identity
                    )
                )["items"]
                assert any(
                    item["document_id"] == result["id"]
                    and item["caused_by_id"] == updated["id"]
                    for item in stale_items
                )
            return {
                "trace": trace,
                "requirement": requirement.ref,
                "plan": plan_task["result"],
                "review": review_task["result"],
                "updated_requirement": updated,
                "planner_executions": len(handled),
                "lineage": lineage,
            }
        finally:
            for task in workers:
                task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run_demo()), indent=2))
