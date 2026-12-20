from __future__ import annotations

import asyncio
import logging
import uuid
from pathlib import Path
from typing import Any

import nats
from nats.errors import TimeoutError as NatsTimeout

from .client import Agent, Document, RegistryError
from .models_generated import AgentMsg, MessageWait
from .protocol import ProtocolError, contained_file, validate_agent_msg, validate_path_segment

log = logging.getLogger(__name__)


class PermanentError(Exception):
    pass


class TaskContext:
    def __init__(
        self,
        agent: Agent,
        task: dict[str, Any],
        attempt: int,
        role_id: str,
        worker_id: str,
        workspace_root: Path,
        skill_files: list[Path],
        message: AgentMsg | None = None,
    ):
        self.agent = agent
        self.task = task
        self.attempt = attempt
        self.role_id = role_id
        self.worker_id = worker_id
        self.message = message
        self.task_id: str = task.get("id") or task["task_id"]
        self.files: list[str] = list(
            (message.files if message and message.files else None)
            or task.get("files")
            or []
        )
        self.path = agent.prefix + "/tasks/" + self.task_id
        rel_ws = task.get("workspace_path") or self.task_id
        if task.get("workspace_path"):
            segments = rel_ws.split("/")
            if len(segments) != 4 or segments[-1] != self.task_id:
                raise PermanentError("invalid task workspace")
            for segment in segments:
                validate_path_segment(segment)
        self.workspace_root = workspace_root.resolve()
        self.workspace = (self.workspace_root / rel_ws).resolve()
        # Keep doc_dir and input_dir aliases pointing inside the task workspace for harness compatibility.
        self.doc_dir = self.workspace
        self.input_dir = self.workspace
        self.skills = [
            {"name": path.name, "content": path.read_text(encoding="utf-8")}
            for path in skill_files
        ]
        self.skill = "\n\n".join(skill["content"] for skill in self.skills)
        self.result: dict[str, Any] | None = None
        self.cancelled = False
        self.parked = False
        self.final_published = False
        self.finished = False
        self.responses: list[AgentMsg] = []
        self.session_ref: str | None = task.get("agent_session_id")

    async def prepare(self) -> None:
        if not self.workspace.is_relative_to(self.workspace_root):
            raise PermanentError("task workspace escapes configured directory")
        self.workspace.mkdir(parents=True, exist_ok=True)
        for file_name in self.files:
            document = await self.agent.get_task_md_file(self.task_id, file_name)
            dest = contained_file(self.workspace, file_name)
            if dest.exists() and dest.read_bytes() != document.raw:
                raise PermanentError(
                    f"task_md_file {file_name} already exists with different contents"
                )
            if not dest.exists():
                dest.write_bytes(document.raw)
            dest.chmod(0o444)

    async def pull_file(self, file_name: str | None = None) -> Document:
        target = file_name or self.files[0]
        return await self.agent.get_task_md_file(self.task_id, target)

    async def publish_result(
        self,
        *,
        subject: str,
        content: str | bytes,
        to_endpoint: dict[str, str] | None = None,
        history: list[dict[str, Any]] | None = None,
        final: bool = False,
        key: str | None = None,
    ) -> dict[str, Any]:
        target_to = to_endpoint or (
            self.message.from_.model_dump(by_alias=True, exclude_none=True)
            if self.message is not None
            else {"role_id": self.role_id}
        )
        msg_history = history
        if msg_history is None and self.message is not None:
            msg_history = [self.message.model_dump(by_alias=True, exclude_none=True)]
        published = await self.agent.publish_task_md_file(
            self.task_id,
            trace_id=self.task.get("trace_id")
            or (self.message.trace_id if self.message else "trace-default"),
            from_endpoint={"worker_id": self.worker_id, "role_id": self.role_id},
            to_endpoint=target_to,
            subject=subject,
            content=content,
            history=msg_history or [],
            final_attempt=self.attempt if final else None,
            key=key or f"{self.task_id}:{self.attempt}",
        )
        self.final_published = final
        self.result = published
        return published

    async def request(
        self, content: str, *, to: dict[str, str], timeout: int = 3600,
        reply_to: str | None = None, key: str | None = None,
    ) -> MessageWait:
        """Park this attempt. Return from the handler and read responses on re-entry."""
        msg = {"content": content, "to": to, "reply_to": reply_to or f"t-{self.task_id}"}
        return (await self.request_many([msg], timeout=timeout, key=key))[0]

    async def request_many(
        self, requests: list[dict[str, Any]], *, timeout: int = 3600, key: str | None = None,
    ) -> list[MessageWait]:
        result = await self.transition(
            "wait", {"requests": requests, "timeout": timeout}, key=key
        )
        self.parked = True
        return [MessageWait.model_validate(wait) for wait in result["waits"]]

    async def request_recheck(self, category: str, question: str) -> dict:
        result = await self.transition("recheck", {"category": category, "question": question})
        self.parked = True
        return result

    async def communication_history(self) -> list[dict]:
        return (await self.agent.request("GET", self.path + "/history"))["items"]

    async def session_rechecks(self) -> dict:
        if self.session_ref is None:
            return {"items": []}
        return await self.agent.recheck_inbox(self.session_ref)

    async def set_session(self, session_ref: str) -> None:
        await self.transition("session", {"session_ref": session_ref})
        self.session_ref = session_ref

    async def reply(
        self,
        content: str,
        *,
        files: list[str] | None = None,
        to_endpoint: dict[str, str] | None = None,
        action: str | None = None,
    ) -> dict[str, Any]:
        target_to = to_endpoint or (
            self.message.from_.model_dump(by_alias=True, exclude_none=True)
            if self.message is not None
            else {"role_id": self.role_id}
        )
        payload: dict[str, Any] = {
            "id": str(uuid.uuid4()),
            "task_id": self.task_id,
            "trace_id": self.task.get("trace_id")
            or (self.message.trace_id if self.message else "trace-default"),
            "reply_to": f"t-{self.task_id}",
            "from": {"worker_id": self.worker_id, "role_id": self.role_id},
            "to": target_to,
            "content": content,
        }
        if self.message is not None:
            payload["in_reply_to"] = self.message.id
            payload["message_type"] = "response"
        if files:
            payload["files"] = files
        if action:
            payload["action"] = action
        return await self.agent.send_task_message(self.task_id, payload)

    async def transition(
        self, action: str, body: dict[str, Any], *, key: str | None = None
    ) -> dict[str, Any]:
        result = await self.agent.request(
            "POST", f"{self.path}/attempts/{self.attempt}/{action}", body, key=key
        )
        if action in ("complete", "fail"):
            self.finished = True
        return result


class Worker:
    def __init__(self, agent: Agent):
        self.agent = agent

    async def run(self) -> None:
        agent = self.agent
        cfg = agent.config
        member = await agent.membership()
        role_id = member["role_id"]
        if member["worker_id"] != cfg.agent_id or (
            agent.handler is not None and agent.handler_role != role_id
        ):
            raise PermanentError(
                "configured worker identity or role does not match membership"
            )
        workspace_root = cfg.workspace or Path(".")
        module_id = member["module_id"]
        skill_files = self._skill_files(module_id, member.get("role_name", role_id))
        options = (
            {"user": cfg.agent_id, "password": cfg.nats_password}
            if cfg.nats_password
            else {}
        )
        connection = await nats.connect(cfg.nats_url, **options)
        heartbeat = None
        try:
            heartbeat = asyncio.create_task(self._heartbeat())
            js = connection.jetstream()
            sub = await js.pull_subscribe_bind(
                stream="ROLE_QUEUES", durable=member["role_consumer"]
            )
            while True:
                if heartbeat.done():
                    heartbeat.result()
                await self._poll_inbox(role_id, workspace_root, skill_files)
                try:
                    messages = await sub.fetch(1, timeout=1)
                except (NatsTimeout, asyncio.TimeoutError):
                    continue
                for raw_msg in messages:
                    await self._handle_delivery(
                        raw_msg, role_id, workspace_root, skill_files
                    )
        finally:
            if heartbeat is not None:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
            await connection.close()

    async def _poll_inbox(
        self, role_id: str, workspace_root: Path, skill_files: list[Path]
    ) -> None:
        inbox = await self.agent.inbox(*self.agent.events)
        for item in inbox["messages"]:
            msg = AgentMsg.model_validate(item)
            if msg.to.worker_id != self.agent.config.agent_id or msg.to.role_id != role_id:
                continue
            handler = self.agent.events.get(msg.message_type or "notification")
            if handler:
                await handler(msg)
                await self.agent.acknowledge(msg.id)
        for item in inbox["pending"]:
            msg = AgentMsg.model_validate(item)
            if msg.to.worker_id == self.agent.config.agent_id and msg.to.role_id == role_id:
                await self._execute(msg, role_id, workspace_root, skill_files)

    async def _handle_delivery(
        self,
        raw_msg: Any,
        role_id: str,
        workspace_root: Path,
        skill_files: list[Path],
    ) -> None:
        try:
            msg = validate_agent_msg(raw_msg.data)
        except ProtocolError:
            await raw_msg.term()
            return
        if msg.to.role_id != role_id:
            await raw_msg.term()
            return
        # Direct messages, including replies routed to a role, are delivered
        # through the addressed inbox. Only fresh dispatches claim attempts.
        if (
            msg.action == "close" or msg.to.worker_id or msg.in_reply_to
            or msg.message_type not in (None, "request")
        ):
            await raw_msg.ack()
            return
        await self._execute(msg, role_id, workspace_root, skill_files)
        await raw_msg.ack()

    async def _execute(
        self, msg: AgentMsg, role_id: str, workspace_root: Path, skill_files: list[Path],
    ) -> None:
        task = await self.agent.request(
            "GET", f"{self.agent.prefix}/tasks/{msg.task_id}"
        )
        if task.get("status") != "pending" or task.get("dispatch_message_id") not in (None, msg.id):
            return
        try:
            attempt_info = await self.agent.request(
                "POST",
                f"{self.agent.prefix}/tasks/{msg.task_id}/attempts",
                {"worker_id": self.agent.config.agent_id, "dispatch_message_id": msg.id},
            )
        except RegistryError as exc:
            if exc.code == "LeaseConflict":
                return
            raise
        ctx = TaskContext(
            self.agent,
            task,
            attempt_info["attempt"],
            role_id,
            self.agent.config.agent_id,
            workspace_root,
            skill_files,
            message=msg,
        )
        ctx.responses = [AgentMsg.model_validate(item) for item in attempt_info.get("responses", [])]
        if task.get("result_file_name"):
            # A previous attempt published its final result before losing its lease.
            await ctx.transition("complete", {})
            return
        try:
            await ctx.prepare()
            if self.agent.handler is not None:
                await self.agent.handler(ctx)
        except Exception as exc:
            if ctx.parked or ctx.finished:
                raise
            log.exception("Task handler failed for %s", msg.task_id)
            await ctx.transition("fail", {
                "error": type(exc).__name__, "retryable": not isinstance(exc, PermanentError),
            })
            return
        if ctx.final_published and not ctx.finished and not ctx.parked:
            await ctx.transition("complete", {})

    def _skill_files(self, module: str, role: str) -> list[Path]:
        templates = self.agent.config.templates_dir
        if templates is None:
            templates = Path(__file__).resolve().parents[3] / "templates"
        directories = (
            templates / "roles" / "default",
            templates / "roles" / role,
            templates / "modules" / module / "roles" / role,
        )
        files: list[Path] = []
        seen: set[Path] = set()
        for directory in directories:
            for path in sorted(directory.glob("*.md")):
                resolved = path.resolve()
                if path.is_file() and resolved not in seen:
                    files.append(path)
                    seen.add(resolved)
        if not files:
            raise PermanentError(
                f"no skill template found for module {module} role {role}"
            )
        return files

    async def _heartbeat(self) -> None:
        while True:
            try:
                await self.agent.request(
                    "POST", f"/agents/{self.agent.config.agent_id}/heartbeat", {}
                )
            except RegistryError:
                log.warning("Agent heartbeat failed")
            await asyncio.sleep(10)
