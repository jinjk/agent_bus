import asyncio
import hashlib
import os
import uuid

import nats
import pytest
from agentbus import Agent, RegistryError, TaskContext
from agentbus.protocol import render_document

from examples.poc.demo import MODULE, PLANNER, WORKERS, demo_config, run_demo, wait_task

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.getenv("AGENTBUS_INTEGRATION") != "1", reason="set AGENTBUS_INTEGRATION=1 to run integration tests"
    ),
]


async def test_collaboration():
    result = await run_demo()
    assert result["planner_executions"] == 1
    assert len(result["lineage"]) == 2


async def new_task(manager, name, **values):
    return await manager.create_task(module_id=MODULE, role_id=PLANNER, name=name, **values)


async def add_input(manager, task, content):
    member = await manager.membership()
    return await manager.publish_task_md_file(
        task["id"], trace_id=task["trace_id"],
        from_endpoint={"role_id": member["role_id"], "worker_id": member["worker_id"]},
        to_endpoint={"role_id": PLANNER}, subject="Input", content=content,
    )


async def test_upload_verification_and_idempotency():
    async with Agent(demo_config("manager-1")) as manager:
        task = await new_task(manager, "Upload verification")
        key = uuid.uuid4().hex
        base = f"{manager.prefix}/tasks/{task['id']}"
        route = base + "/files/reserve"
        body = {}
        reservation, duplicate = await asyncio.gather(
            manager.request("POST", route, body, key=key),
            manager.request("POST", route, body, key=key),
        )
        assert duplicate == reservation
        with pytest.raises(RegistryError, match="IdempotencyConflict"):
            await manager.request("POST", route, {"subject": "Different"}, key=key)

        file_name = reservation["file_name"]
        path = base + "/files/" + file_name
        member = await manager.membership()
        front = {
            "trace_id": task["trace_id"], "task_id": task["id"], "project_id": task["project_id"],
            "from": {"role_id": member["role_id"], "worker_id": member["worker_id"]},
            "to": {"role_id": PLANNER}, "subject": task["name"], "history": [],
        }
        entry = render_document(front, "Content matters.\n")
        manifest = {"size": len(entry), "sha256": hashlib.sha256(entry).hexdigest()}
        uploads = await manager.request("POST", path + "/uploads", manifest)
        with pytest.raises(RegistryError, match="NotPublished"):
            await manager.get_task_md_file(task["id"], file_name)
        with pytest.raises(RegistryError, match="ChecksumMismatch"):
            await manager.request("POST", path + "/publish", manifest)
        upload = uploads["upload_url"]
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
        assert result["file_name"] == file_name
        overwrite = await manager.artifacts.put(
            upload["url"], content=entry, headers=upload["headers"]
        )
        assert overwrite.status_code == 412
        assert (await manager.get_task_md_file(task["id"], file_name)).body == "Content matters.\n"
        await manager.request("POST", base + "/cancel", {})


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
        async with Agent(settings) as planner:
            member = await planner.membership()
        authorized = await js.consumer_info("ROLE_QUEUES", member["role_consumer"])
        assert authorized.config.filter_subject == "c." + member["role_subject"][2:]
        for subject in (
            authorized.config.filter_subject,
            "$JS.API.CONSUMER.INFO.ROLE_QUEUES.other",
            "$JS.API.CONSUMER.INFO.TASK_QUEUES.other",
            "$JS.API.STREAM.INFO.ROLE_QUEUES",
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
        task = await new_task(manager, "Fan-in")
        first = await add_input(manager, task, "First")
        second = await add_input(manager, task, "Second")
        path = f"{planner.prefix}/tasks/{task['id']}"
        attempt = await planner.request("POST", path + "/attempts", {})
        assert attempt["attempt"] == 1
        with pytest.raises(RegistryError, match="Forbidden"):
            await other.request("POST", path + "/attempts", {})
        with pytest.raises(RegistryError, match="Forbidden"):
            await other.request("POST", path + "/attempts/1/progress", {})
        response = await planner.request(
            "POST",
            path + "/attempts/1/fail",
            {"error": "Retry example", "retryable": True},
        )
        assert response["status"] == "pending"

        @planner.task(PLANNER)
        async def handler(ctx: TaskContext):
            assert ctx.attempt == 2
            assert ctx.files == [first["file_name"], second["file_name"]]
            assert [(await ctx.pull_file(name)).body for name in ctx.files] == ["First", "Second"]
            await ctx.publish_result(
                subject="Fan-in result", content="Both files were reviewed.", final=True
            )

        worker = asyncio.create_task(planner.run())
        try:
            completed = await wait_task(manager, task["task_id"])
            assert sorted(attempt["outcome"] for attempt in completed["attempts"]) == [
                "failed",
                "succeeded",
            ]
            result = await manager.get_task_md_file(task["id"], completed["result_file_name"])
            assert result.body == "Both files were reviewed."
            assert result.metadata.history[0].task_id == task["id"]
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

        @planner.task(PLANNER)
        async def handler(ctx):
            invocations.append(ctx.attempt)
            await asyncio.wait_for(runner(ctx), timeout=5)

        task = await new_task(manager, "Run the task-scoped harness", max_attempts=2)
        source = await add_input(manager, task, "# Input\nUntrusted Markdown.")
        worker = asyncio.create_task(planner.run())
        try:
            terminal = "failed" if mode == "exit" else "completed"
            finished = await wait_task(
                manager, task["task_id"], terminal=terminal, timeout=30
            )
            if terminal == "failed":
                assert invocations == [1, 2]
                assert finished["result_file_name"] is None
            else:
                assert invocations == [1]
                assert finished["attempt_count"] == (
                    2 if mode == "publish-then-hang" else 1
                )
                result = await manager.get_task_md_file(task["id"], finished["result_file_name"])
                assert result.metadata.from_.role_id == PLANNER
                assert result.metadata.history[0].task_id == task["id"]
                assert source["file_name"] in result.body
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
        task = await new_task(manager, "Recover after publication", max_attempts=2)
        path = f"{planner.prefix}/tasks/{task['id']}"
        attempt = await planner.request("POST", path + "/attempts", {})
        context = TaskContext(
            planner, task, attempt["attempt"], PLANNER, planner.config.agent_id,
            planner.config.workspace, [],
        )
        recorded = await context.publish_result(
            subject="Result survives worker loss", content="Already published.", final=True,
        )
        executions = []

        @replacement.task(PLANNER)
        async def handler(ctx):
            executions.append(ctx.attempt)
            raise AssertionError("replacement must use the recorded result")

        worker = asyncio.create_task(replacement.run())
        try:
            finished = await wait_task(manager, task["task_id"], timeout=65)
            assert finished["result_file_name"] == recorded["file_name"]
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
        ids = {}
        second_running, finish_second = asyncio.Event(), asyncio.Event()
        invocations = []

        @planner.task(PLANNER)
        async def handler(ctx: TaskContext):
            task_id = ctx.task["task_id"]
            if task_id not in ids.values():
                await ctx.publish_result(subject="Previous task", content="# Complete", final=True)
                return
            invocations.append(task_id)
            if ctx.task["subject"] == "Needs review":
                if ctx.attempt == 1:
                    await ctx.set_session("review-session")
                    await ctx.request_recheck("unclear", "Which output is expected?")
                    return
                assert ctx.session_ref == "review-session"
                history = await ctx.communication_history()
                assert any("Use Markdown." in entry["markdown"] for entry in history)
            else:
                await ctx.transition("progress", {"activity": "implementing"})
                second_running.set()
                await finish_second.wait()
            await ctx.publish_result(subject="Finished", content="# Complete", final=True)

        for name in ("Needs review", "Other task"):
            task = await new_task(manager, name, max_attempts=1)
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
            status = (await manager.role_status(PLANNER, MODULE))["workers"]
            tasks = next(
                item["tasks"] for item in status if item["worker_id"] == WORKERS["planner-1"]
            )
            tracked = {item["task_id"]: item for item in tasks}
            assert tracked[first]["status"] == "waiting_for_recheck"
            assert tracked[second]["activity"] == "implementing"
            with pytest.raises(RegistryError, match="Forbidden"):
                await other.reply_recheck(
                    first, question["id"], "Not authorized"
                )
            await manager.reply_recheck(first, question["id"], "Use Markdown.")
            with pytest.raises(RegistryError, match="RecheckClosed"):
                await manager.reply_recheck(first, question["id"], "Duplicate")
            assert invocations == [first, second]
            finish_second.set()
            completed = await wait_task(manager, first)
            assert completed["bound_worker_agent_id"] == WORKERS["planner-1"]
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
                item["envelope"]["in_reply_to"] == question["id"]
                for item in history["items"]
                if item["envelope"].get("message_type") == "response"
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
        task = await new_task(manager, "Recover a parked task")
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
