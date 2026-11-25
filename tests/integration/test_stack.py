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
        authorized = await js.consumer_info(
            "TASKS", "role-11-PROJECT-001-7-default-7-planner-"
        )
        assert (
            authorized.config.filter_subject
            == "PROJECT-001.default.planner"
        )
        legacy = await js.consumer_info("TASKS", "role-PROJECT-001-planner")
        assert legacy.config.filter_subject == "project.PROJECT-001.role.planner.request"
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

        @planner.task("planner")
        async def handler(ctx: TaskContext):
            assert ctx.attempt == 2
            assert len(ctx.inputs) == 2
            await ctx.publish_result(
                subject="Fan-in result", content="Both versions were pinned."
            )

        worker = asyncio.create_task(planner.run())
        try:
            completed = await wait_task(manager, task["task_id"])
            assert sorted(attempt["outcome"] for attempt in completed["attempts"]) == [
                "failed",
                "succeeded",
            ]
            result = await manager.get_document(completed["result"])
            assert {
                tuple(sorted(ref.model_dump().items()))
                for ref in result.metadata["history"]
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
                assert [ref.model_dump() for ref in result.metadata["history"]] == [
                    requirement.ref
                ]
                assert result.metadata["task_id"] == task["task_id"]
                assert "# Stub result" in result.body
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


async def test_published_result_survives_lease_expiry():
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-1")) as planner,
        Agent(demo_config("planner-1")) as replacement,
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


async def test_recheck_parks_only_one_task():
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-1")) as planner,
        Agent(demo_config("planner-2")) as other,
    ):
        requirement = await manager.create_requirement("Recheck flow", "Pinned input")
        ids = {}
        second_running, finish_second = asyncio.Event(), asyncio.Event()
        invocations = []

        @planner.task("planner")
        async def handler(ctx: TaskContext):
            task_id = ctx.task["task_id"]
            if task_id not in ids.values():
                await ctx.publish_result(subject="Previous task", content="# Complete")
                return
            invocations.append(task_id)
            if ctx.task["subject"] == "Needs review":
                if ctx.attempt == 1:
                    await ctx.bind_session("review-session")
                    await ctx.request_recheck("unclear", "Which output is expected?")
                    return
                assert ctx.session_ref == "review-session"
                history = await ctx.communication_history()
                assert any("Use Markdown." in entry["markdown"] for entry in history)
            else:
                await ctx.transition("progress", {"activity": "implementing"})
                second_running.set()
                await finish_second.wait()
            await ctx.publish_result(subject="Finished", content="# Complete")

        for name in ("Needs review", "Other task"):
            task = await manager.delegate(
                trace_id=requirement.metadata["trace_id"],
                assigned_agent="planner-1",
                subject=name,
                inputs=[requirement.ref],
                max_attempts=1,
            )
            ids[name] = task["task_id"]
        worker = asyncio.create_task(planner.run())
        try:
            await asyncio.wait_for(second_running.wait(), timeout=20)
            first = ids["Needs review"]
            second = ids["Other task"]
            inbox = (await manager.recheck_inbox())["items"]
            question = next(
                item["envelope"]
                for item in inbox
                if item["envelope"]["task_id"] == first
            )
            status = (await manager.role_status("planner"))["workers"]
            tasks = next(
                item["tasks"] for item in status if item["worker_id"] == "planner-1"
            )
            tracked = {item["task_id"]: item for item in tasks}
            assert tracked[first]["status"] == "waiting_for_recheck"
            assert tracked[second]["activity"] == "implementing"
            with pytest.raises(RegistryError, match="Forbidden"):
                await other.reply_recheck(
                    first, question["message_id"], "Not authorized"
                )
            await manager.reply_recheck(first, question["message_id"], "Use Markdown.")
            with pytest.raises(RegistryError, match="RecheckClosed"):
                await manager.reply_recheck(first, question["message_id"], "Duplicate")
            assert invocations == [first, second]
            finish_second.set()
            completed = await wait_task(manager, first)
            assert completed["bound_worker_agent_id"] == "planner-1"
            assert completed["bound_worker_id"].startswith("worker-")
            assert all(
                attempt["worker_id"] == completed["bound_worker_id"]
                for attempt in completed["attempts"]
            )
            assert [
                a["outcome"]
                for a in sorted(completed["attempts"], key=lambda a: a["attempt"])
            ] == [
                "parked",
                "succeeded",
            ]
            history = await manager.request(
                "GET",
                f"{manager.prefix}/tasks/{first}/history?session_ref=review-session",
            )
            assert any(
                item["envelope"]["in_reply_to"] == question["message_id"]
                for item in history["items"]
                if item["envelope"]["type"] == "task.recheck.replied"
            )
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


async def test_recheck_keeps_binding_after_runner_replacement():
    async with (
        Agent(demo_config("manager-1")) as manager,
        Agent(demo_config("planner-1")) as original,
        Agent(demo_config("planner-1")) as replacement,
    ):
        requirement = await manager.create_requirement("Runner replacement", "Pinned")
        task = await manager.delegate(
            trace_id=requirement.metadata["trace_id"],
            assigned_role="planner",
            subject="Recover a parked task",
            inputs=[requirement.ref],
        )
        task_id = task["task_id"]
        path = f"{manager.prefix}/tasks/{task_id}"
        runner_path = f"{manager.prefix}/runner"
        original._runner_generation = (await original.request("POST", runner_path, {}))[
            "generation"
        ]
        attempt = await original.request("POST", f"{path}/attempts", {})
        attempt_path = f"{path}/attempts/{attempt['attempt']}"
        await original.request(
            "POST", attempt_path + "/session", {"session_ref": "old"}
        )
        message = await original.request(
            "POST",
            attempt_path + "/recheck",
            {"category": "risk", "question": "Review?"},
        )
        await original.request("POST", runner_path + "/release", {})
        replacement._runner_generation = (
            await replacement.request("POST", runner_path, {})
        )["generation"]
        try:
            assert (await replacement.request("GET", path))[
                "status"
            ] == "waiting_for_recheck"
            await manager.reply_recheck(task_id, message["message_id"], "Proceed")
            with pytest.raises(RegistryError, match="RunnerConflict"):
                await original.request("POST", f"{path}/attempts", {})
            resumed = await replacement.request("POST", f"{path}/attempts", {})
            assert resumed["session_ref"] == "old"
            resumed_path = f"{path}/attempts/{resumed['attempt']}"
            with pytest.raises(RegistryError, match="LeaseConflict"):
                await original.request("POST", resumed_path + "/progress", {})
            await replacement.request(
                "POST", resumed_path + "/session", {"session_ref": "new"}
            )
            history = await replacement.request(
                "GET", path + "/history?session_ref=old"
            )
            assert message["message_id"] in {
                item["message_id"] for item in history["items"]
            }
        finally:
            await manager.request("POST", path + "/cancel", {"reason": "Test cleanup"})
            await replacement.request("POST", runner_path + "/release", {})
