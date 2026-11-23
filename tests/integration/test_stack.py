import asyncio
import hashlib
import os
import uuid

import nats
import pytest
from agentbus import Agent, RegistryError, TaskContext
from agentbus.protocol import render_document

from examples.poc.demo import demo_config, run_demo, wait_task

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.getenv("AGENTBUS_INTEGRATION") != "1", reason="requires a seeded local stack"
    ),
]


async def test_collaboration():
    result = await run_demo()
    assert result["planner_executions"] == 1
    assert len(result["lineage"]) == 2


async def test_upload_verification_and_idempotency():
    async with Agent(demo_config("manager-1")) as manager:
        key = uuid.uuid4().hex
        route = manager.prefix + "/requirements"
        body = {"subject": "Upload verification"}
        reservation, duplicate = await asyncio.gather(
            manager.request("POST", route, body, key=key),
            manager.request("POST", route, body, key=key),
        )
        assert duplicate == reservation
        with pytest.raises(RegistryError, match="IdempotencyConflict"):
            await manager.request("POST", route, {"subject": "Different"}, key=key)

        ref = {field: reservation[field] for field in ("id", "revision")}
        path = manager.revision_path(ref)
        front = {
            field: reservation[field]
            for field in ("id", "revision", "trace_id", "task_id", "project_id", "from")
        }
        front.update(
            schema_version="1.0",
            subject=body["subject"],
            to=[],
            history=[],
            child_files=[],
        )
        entry = render_document(front, "Content matters.\n")
        objects = [
            {
                "path": "result.md",
                "size": len(entry),
                "sha256": hashlib.sha256(entry).hexdigest(),
                "content_type": "text/markdown; charset=utf-8",
            }
        ]
        uploads = await manager.request("POST", path + "/uploads", {"objects": objects})
        manifest = {"objects": objects, "frontmatter": front}
        with pytest.raises(RegistryError, match="NotPublished"):
            await manager.get_document(ref)
        with pytest.raises(RegistryError, match="ChecksumMismatch"):
            await manager.request("POST", path + "/publish", manifest)
        upload = uploads["uploads"]["result.md"]
        bad = await manager.artifacts.put(
            upload["url"], content=b"X" * len(entry), headers=upload["headers"]
        )
        assert bad.is_error
        put = await manager.artifacts.put(
            upload["url"], content=entry, headers=upload["headers"]
        )
        assert put.is_success
        publish_key = uuid.uuid4().hex
        results = await asyncio.gather(
            *(
                manager.request("POST", path + "/publish", manifest, key=publish_key)
                for _ in range(50)
            )
        )
        result = results[0]
        assert all(replay == result for replay in results)
        assert result["revision"] == ref["revision"]
        overwrite = await manager.artifacts.put(
            upload["url"], content=entry, headers=upload["headers"]
        )
        assert overwrite.status_code == 412
        assert (await manager.get_document(ref)).body == "Content matters.\n"


async def test_worker_acl():
    settings = demo_config("planner-1")
    violations = asyncio.Queue()

    async def on_error(error):
        await violations.put(str(error))

    connection = await nats.connect(
        settings.nats_url,
        user=settings.agent_id,
        password=settings.nats_password,
        error_cb=on_error,
    )
    try:
        js = connection.jetstream()
        authorized = await js.consumer_info("TASKS", "role-PROJECT-001-planner")
        assert (
            authorized.config.filter_subject
            == "project.PROJECT-001.role.planner.request"
        )
        for subject in (
            "project.PROJECT-001.role.planner.request",
            "$JS.API.CONSUMER.INFO.TASKS.role-PROJECT-001-reviewer",
            "$JS.API.CONSUMER.INFO.DIRECT.agent-OTHER-planner-1",
            "$JS.API.STREAM.INFO.TASKS",
        ):
            await connection.publish(subject, b"{}")
            assert (
                subject.casefold()
                in (await asyncio.wait_for(violations.get(), 5)).casefold()
            )
        async with Agent(settings) as planner:
            with pytest.raises(RegistryError) as error:
                await planner.request("GET", "/projects/OTHER/members")
            assert error.value.status == 404
    finally:
        await connection.close()


async def test_fan_in_retries_and_lease_ownership():
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-1")) as planner,
        Agent(demo_config("planner-2")) as other,
    ):
        first = await manager.create_requirement("Fan-in base", "First")
        trace = first.metadata["trace_id"]
        reservation = await manager.request(
            "POST",
            manager.prefix + "/documents/reserve",
            {
                "document_id": first.ref["id"],
                "previous_revision": first.ref["revision"],
                "trace_id": trace,
                "task_id": first.metadata["task_id"],
            },
        )
        other_ref = {name: reservation[name] for name in ("id", "revision")}
        task = await manager.delegate(
            trace_id=trace,
            assigned_role="planner",
            subject="Fan-in",
            inputs=[first.ref, other_ref],
        )
        assert task["status"] == "created"
        path = f"{planner.prefix}/tasks/{task['task_id']}"
        with pytest.raises(RegistryError, match="LeaseConflict"):
            await planner.request("POST", path + "/attempts", {})
        await manager.publish(
            reservation, subject="Fan-in update", content="Second", history=[]
        )
        attempt = await planner.request("POST", path + "/attempts", {})
        assert attempt["attempt"] == 1
        with pytest.raises(RegistryError, match="LeaseConflict"):
            await other.request("POST", path + "/attempts", {})
        with pytest.raises(RegistryError, match="LeaseConflict"):
            await other.request("POST", path + "/attempts/1/progress", {})
        response = await planner.request(
            "POST",
            path + "/attempts/1/fail",
            {"error": "Retry example", "retryable": True},
        )
        assert response["status"] == "pending"

        @other.task("planner")
        async def handler(ctx: TaskContext):
            assert ctx.attempt == 2
            assert len(ctx.inputs) == 2
            await ctx.publish_result(
                subject="Fan-in result", content="Both versions were pinned."
            )

        worker = asyncio.create_task(other.run())
        try:
            completed = await wait_task(manager, task["task_id"])
            assert sorted(attempt["outcome"] for attempt in completed["attempts"]) == [
                "failed",
                "succeeded",
            ]
            result = await manager.get_document(completed["result"])
            assert {
                tuple(sorted(ref.items())) for ref in result.metadata["history"]
            } == {tuple(sorted(ref.items())) for ref in (first.ref, other_ref)}
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.parametrize("mode", ["publish", "publish-then-hang", "exit"])
async def test_mcp_harness(mode):
    pytest.importorskip("mcp")
    runner_module = pytest.importorskip("agentbus_harness.runner")
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-1")) as planner,
    ):
        runner = runner_module.StubRunner(mode)
        invocations = []

        @planner.task("planner")
        async def handler(ctx):
            invocations.append(ctx.attempt)
            await asyncio.wait_for(runner(ctx), timeout=5)

        worker = asyncio.create_task(planner.run())
        try:
            requirement = await manager.create_requirement(
                "Harness execution", "# Input\nUntrusted Markdown."
            )
            task = await manager.delegate(
                trace_id=requirement.metadata["trace_id"],
                assigned_agent="planner-1",
                subject="Run the task-scoped harness",
                inputs=[requirement.ref],
                max_attempts=2,
            )
            terminal = "failed" if mode == "exit" else "completed"
            finished = await wait_task(
                manager, task["task_id"], terminal=terminal, timeout=30
            )
            if terminal == "failed":
                assert invocations == [1, 2]
                assert finished["result"] is None
            else:
                assert invocations == [1]
                assert finished["attempt_count"] == (
                    2 if mode == "publish-then-hang" else 1
                )
                result = await manager.get_document(finished["result"])
                assert result.metadata["from"] == "planner"
                assert result.metadata["history"] == [requirement.ref]
                assert result.metadata["task_id"] == task["task_id"]
                assert "# Stub result" in result.body
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


async def test_published_result_survives_lease_expiry():
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-1")) as planner,
        Agent(demo_config("planner-2")) as replacement,
    ):
        requirement = await manager.create_requirement(
            "Lease expiry after publish", "A pinned input"
        )
        task = await manager.delegate(
            trace_id=requirement.metadata["trace_id"],
            assigned_role="planner",
            subject="Recover after publication",
            inputs=[requirement.ref],
            max_attempts=2,
        )
        path = f"{planner.prefix}/tasks/{task['task_id']}"
        attempt = await planner.request("POST", path + "/attempts", {})
        context = TaskContext(
            planner, task, attempt["attempt"], "planner", planner.config.workspace
        )
        recorded = await context.publish_result(
            subject="Result survives worker loss", content="Already published."
        )
        executions = []

        @replacement.task("planner")
        async def handler(ctx):
            executions.append(ctx.attempt)
            raise AssertionError("replacement must use the recorded result")

        worker = asyncio.create_task(replacement.run())
        try:
            finished = await wait_task(manager, task["task_id"], timeout=65)
            assert finished["result"] == recorded.ref
            assert sorted(attempt["outcome"] for attempt in finished["attempts"]) == [
                "succeeded",
                "timed_out",
            ]
            assert not executions
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
