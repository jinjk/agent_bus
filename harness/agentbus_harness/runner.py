from __future__ import annotations

import asyncio
import os
import secrets
import signal
import socket
import sys
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
from typing import Any

import uvicorn
from agentbus import Agent, Config, PermanentError, RegistryError, TaskContext
from agentbus.protocol import MAX_ENTRY, validate_path
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from starlette.responses import Response


def workspace_file(base: Path, relative: str) -> Path:
    validate_path("files/" + relative)
    base = base.resolve()
    path = (base / relative).resolve()
    if not path.is_relative_to(base):
        raise ToolError("Path escapes the task workspace")
    return path


class EmbeddedServer(uvicorn.Server):
    def capture_signals(self):
        return nullcontext()


class TaskTools:
    def __init__(self, task: TaskContext):
        self.task = task
        self.root = task.doc_dir
        self.input_dir = task.input_dir
        self.failure: tuple[str, bool] | None = None
        self.parked = asyncio.Event()
        self.lock = asyncio.Lock()
        self.server = FastMCP("agentbus-task", stateless_http=True, json_response=True)
        for tool in (
            self.get_task,
            self.pull_document,
            self.publish_result,
            self.report_progress,
            self.request_recheck,
            self.communication_history,
            self.list_session_rechecks,
            self.reply_to_recheck,
            self.list_role_status,
            self.fail_task,
            self.lineage,
        ):
            self.server.add_tool(tool)

    def get_task(self) -> dict[str, Any]:
        """Read task details, exact inputs, deadline, and the assigned role skills."""
        return {
            key: self.task.task[key]
            for key in ("module_id", "subject", "description", "inputs", "deadline")
        } | {"skills": self.task.skills}

    def _input(self, doc_id: str, revision: str) -> dict[str, str]:
        ref = {"id": doc_id, "revision": revision}
        if ref not in self.task.inputs:
            raise ToolError("Document is outside the task input set")
        return ref

    async def pull_document(self, doc_id: str, revision: str) -> dict[str, Any]:
        """Read a pinned task input as inert text from the read-only input directory."""
        ref = self._input(doc_id, revision)
        try:
            document = await self.task.pull_document(ref)
        except RegistryError as exc:
            raise ToolError(exc.code) from None
        except Exception:
            raise ToolError("Unable to read the input") from None
        relative = f"../input/{doc_id}-{revision}.md"
        path = self.input_dir / f"{doc_id}-{revision}.md"
        if not path.is_file():
            raise ToolError("Input revision is not present in the task workspace")
        return {
            "path": relative,
            "frontmatter": document.metadata,
            "body": document.body,
        }

    async def publish_result(
        self, subject: str, content_path: str, recipients: list[str] | None = None
    ) -> dict[str, str]:
        """Publish a Markdown output from doc/; first result wins."""
        async with self.lock:
            state = await self.task.agent.request("GET", self.task.path)
            if state["result"] is not None:
                return state["result"]
            path = workspace_file(self.root, content_path)
            try:
                with path.open("rb") as handle:
                    content = handle.read(MAX_ENTRY + 1)
                if len(content) > MAX_ENTRY:
                    raise ToolError("Output exceeds 1 MiB")
                result = await self.task.publish_result(
                    subject=subject, content=content, recipients=recipients
                )
            except ToolError:
                raise
            except RegistryError as exc:
                raise ToolError(exc.code) from None
            except Exception:
                raise ToolError("Unable to read or publish the output") from None
            return result.ref

    async def report_progress(
        self, note: str, activity: str | None = None
    ) -> dict[str, bool]:
        """Save a bounded progress note for this attempt."""
        try:
            payload = {"note": note[:500]}
            if activity is not None:
                payload["activity"] = activity
            await self.task.transition("progress", payload)
        except RegistryError as exc:
            raise ToolError(exc.code) from None
        return {"recorded": True}

    async def request_recheck(self, category: str, question: str) -> dict[str, Any]:
        """Park this task and ask the original sender to review unclear or risky instructions."""
        try:
            result = await self.task.request_recheck(category, question)
        except RegistryError as exc:
            raise ToolError(exc.code) from None
        self.parked.set()
        return result

    async def communication_history(self) -> list[dict]:
        """Read this task's shared Markdown communication, not private memory."""
        return await self.task.communication_history()

    async def list_role_status(self, role: str) -> dict:
        """List workers and their reported task activity for a role."""
        return await self.task.agent.role_status(
            role, self.task.task.get("module_id", "default")
        )

    async def list_session_rechecks(self) -> dict:
        """Read pending questions addressed to this agent session."""
        return await self.task.session_rechecks()

    async def reply_to_recheck(self, message_id: str, answer: str) -> dict:
        """Reply to a question addressed to this agent session."""
        inbox = await self.task.session_rechecks()
        for item in inbox["items"] or []:
            event = item["envelope"]
            if event["message_id"] == message_id:
                return await self.task.agent.reply_recheck(
                    event["task_id"], message_id, answer
                )
        raise ToolError("Recheck is not pending for this session")

    def fail_task(self, reason: str, retryable: bool = True) -> dict[str, bool]:
        """Report failure for the worker to record when the harness exits."""
        self.failure = (reason[:500], retryable)
        return {"recorded": True}

    async def lineage(
        self, doc_id: str, revision: str, direction: str = "up"
    ) -> list[dict]:
        """Return lineage for a pinned task input."""
        try:
            return await self.task.agent.lineage(
                self._input(doc_id, revision), direction
            )
        except RegistryError as exc:
            raise ToolError(exc.code) from None

    @asynccontextmanager
    async def endpoint(self):
        self.root.mkdir(parents=True, exist_ok=True)
        app = self.server.streamable_http_app()
        token = secrets.token_urlsafe(32)
        expected = f"Bearer {token}".encode()
        active = True

        async def authenticated(scope, receive, send):
            if scope["type"] == "http":
                provided = dict(scope["headers"]).get(b"authorization", b"")
                if not active or not secrets.compare_digest(expected, provided):
                    await Response(status_code=401)(scope, receive, send)
                    return
            await app(scope, receive, send)

        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
            server = EmbeddedServer(
                uvicorn.Config(
                    authenticated,
                    log_level="warning",
                    ws="none",
                    timeout_graceful_shutdown=1,
                )
            )
            serving = asyncio.create_task(server.serve(sockets=[listener]))
            try:
                deadline = asyncio.get_running_loop().time() + 5
                while not server.started:
                    if serving.done():
                        serving.result()
                        raise RuntimeError("MCP listener failed to start")
                    if asyncio.get_running_loop().time() >= deadline:
                        raise RuntimeError("MCP listener did not become ready")
                    await asyncio.sleep(0.01)
                yield f"http://127.0.0.1:{port}/mcp", token
            finally:
                active = False
                server.should_exit = True
                await serving


class StubRunner:
    def __init__(self, mode: str = "publish"):
        if mode not in {"publish", "exit", "hang", "publish-then-hang"}:
            raise ValueError("unsupported stub behavior")
        self.mode = mode

    async def __call__(self, task: TaskContext) -> None:
        tools = TaskTools(task)
        async with tools.endpoint() as (url, token):
            env = {
                "AGENTBUS_TASK_MCP_URL": url,
                "AGENTBUS_TASK_TOKEN": token,
                "AGENTBUS_STUB_MODE": self.mode,
            }
            child = await asyncio.create_subprocess_exec(
                sys.executable,
                "-I",
                "-m",
                "agentbus_harness.stub",
                cwd=tools.root,
                env=env,
                start_new_session=True,
            )
            exited = asyncio.create_task(child.wait())
            parked = asyncio.create_task(tools.parked.wait())
            try:
                await asyncio.wait(
                    (exited, parked), return_when=asyncio.FIRST_COMPLETED
                )
            finally:
                parked.cancel()
                if child.returncode is None:
                    try:
                        os.killpg(child.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                await asyncio.gather(exited, parked, return_exceptions=True)
        if tools.failure is not None:
            reason, retryable = tools.failure
            raise (RuntimeError(reason) if retryable else PermanentError(reason))


async def run() -> None:
    async with Agent(Config.from_env()) as agent:
        member = await agent.membership()
        agent.task(member["role"])(StubRunner())
        await agent.run()


def main() -> None:
    asyncio.run(run())
