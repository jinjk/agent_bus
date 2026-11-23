from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from pathlib import Path
from typing import Any

import nats
from nats.errors import TimeoutError as NatsTimeout

from .client import Agent, Document, Ref, RegistryError
from .protocol import ProtocolError, validate_envelope

log = logging.getLogger(__name__)


class PermanentError(Exception):
    pass


class TaskContext:
    def __init__(
        self, agent: Agent, task: dict, attempt: int, role: str, workspace: Path
    ):
        self.agent, self.task, self.attempt, self.role = agent, task, attempt, role
        self.inputs: list[Ref] = task["inputs"]
        self.path = agent.prefix + "/tasks/" + task["task_id"]
        self.workspace = workspace / ".agentbus" / task["task_id"]
        self.result: Ref | None = None
        self.cancelled = False

    async def pull_document(self, ref: Ref | None = None) -> Document:
        return await self.agent.get_document(self.inputs[0] if ref is None else ref)

    async def publish_result(
        self,
        *,
        subject: str,
        content: str | bytes,
        history: list[Ref] | None = None,
        recipients: list[str] | None = None,
        files: dict[str, Path] | None = None,
        output_key: str = "result",
        doc_type: str | None = None,
        previous: Ref | None = None,
    ) -> Document:
        stable_key = f"{self.task['request_id']}:{output_key}:{self.attempt}"
        prefix = {
            "planner": "P",
            "reviewer": "V",
            "developer": "D",
            "architect": "A",
        }.get(self.role, "D")
        spec: dict[str, Any] = {
            "doc_type": doc_type or prefix,
            "trace_id": self.task["trace_id"],
            "task_id": self.task["task_id"],
            "output_key": output_key,
            "attempt": self.attempt,
        }
        if previous is not None:
            spec.update(
                document_id=previous["id"], previous_revision=previous["revision"]
            )
        reservation = await self.agent.request(
            "POST",
            self.agent.prefix + "/documents/reserve",
            spec,
            key=stable_key + ":reserve",
        )
        ref = {"id": reservation["id"], "revision": reservation["revision"]}
        if reservation["status"] != "published":
            ref = await self.agent.publish(
                reservation,
                subject=subject,
                content=content,
                history=self.inputs if history is None else history,
                recipients=recipients,
                files=files,
                key=stable_key,
            )
        return await self.agent.get_document(ref)

    async def complete(self, *, result: Ref) -> None:
        self.result = result

    async def transition(
        self, action: str, body: dict, *, key: str | None = None
    ) -> dict:
        return await self.agent.request(
            "POST", f"{self.path}/attempts/{self.attempt}/{action}", body, key=key
        )


class Worker:
    def __init__(self, agent: Agent):
        self.agent = agent

    async def run(self) -> None:
        agent = self.agent
        cfg = agent.config
        member = await agent.membership()
        role = member["role"]
        if member["agent_id"] != cfg.agent_id or (
            agent.handler is not None and agent.handler_role != role
        ):
            raise PermanentError(
                "configured worker identity or role does not match membership"
            )
        workspace = cfg.workspace or Path(member["local_directory"] or ".")
        options = (
            {"user": cfg.agent_id, "password": cfg.nats_password}
            if cfg.nats_password
            else {}
        )
        connection = await nats.connect(cfg.nats_url, **options)
        heartbeat = asyncio.create_task(self._heartbeat())
        try:
            js = connection.jetstream()
            subscriptions = [
                await js.pull_subscribe_bind(
                    stream="DIRECT", durable=member["direct_consumer"]
                )
            ]
            if agent.handler is not None:
                subscriptions.append(
                    await js.pull_subscribe_bind(
                        stream="TASKS", durable=member["role_consumer"]
                    )
                )
            while True:
                for subscription in subscriptions:
                    try:
                        messages = await subscription.fetch(1, timeout=1)
                    except (NatsTimeout, asyncio.TimeoutError):
                        continue
                    for message in messages:
                        try:
                            await self._process(message, role, workspace, member)
                        except asyncio.CancelledError:
                            await message.nak()
                            raise
                        except Exception:
                            log.warning(
                                "Task delivery could not be processed; requesting redelivery"
                            )
                            await message.nak(delay=2)
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
            await connection.close()

    async def _heartbeat(self) -> None:
        while True:
            try:
                await self.agent.request(
                    "POST", f"/agents/{self.agent.config.agent_id}/heartbeat", {}
                )
            except RegistryError:
                log.warning("Agent heartbeat failed")
            await asyncio.sleep(10)

    async def _process(
        self, message: Any, role: str, workspace: Path, member: dict
    ) -> None:
        try:
            event = validate_envelope(message.data)
        except ProtocolError:
            await message.term()
            return
        agent = self.agent
        target = event["to"]
        if (
            event["project_id"] != agent.config.project_id
            or target.get("role", role) != role
            or target.get("agent_id", agent.config.agent_id) != agent.config.agent_id
        ):
            await message.term()
            return
        if event["type"] != "inference.request":
            callback = agent.events.get(event["type"])
            if callback is not None:
                await callback(event)
            await message.ack()
            return
        if agent.handler is None:
            await message.nak(delay=5)
            return
        path = agent.prefix + "/tasks/" + event["task_id"]
        try:
            attempt = await agent.request(
                "POST", path + "/attempts", {"message_id": event["message_id"]}
            )
        except RegistryError as exc:
            if exc.status == 409:
                await message.ack()
                return
            if exc.status in (403, 404):
                await message.term()
                return
            raise
        task = await agent.request("GET", path)
        task["lease_seconds"] = (
            datetime.fromisoformat(attempt["lease_expires_at"])
            - datetime.fromisoformat(attempt["started_at"])
        ).total_seconds()
        context = TaskContext(agent, task, attempt["attempt"], role, workspace)
        try:
            result = task.get("result")
            if result is None:
                await self._run_handler(message, context, member)
                result = context.result or (await agent.request("GET", path)).get(
                    "result"
                )
            if result is None:
                raise RuntimeError("handler exited without a result")
            await context.transition(
                "complete",
                {"result": result},
                key=f"{task['request_id']}:{context.attempt}:complete",
            )
        except RegistryError as exc:
            if exc.status == 409:
                await message.ack()
                return
            if exc.status >= 500:
                raise
            await context.transition("fail", {"error": exc.code, "retryable": False})
        except Exception as exc:
            await context.transition(
                "fail",
                {
                    "error": type(exc).__name__,
                    "retryable": not isinstance(exc, PermanentError),
                },
            )
        await message.ack()

    async def _run_handler(
        self, message: Any, context: TaskContext, member: dict
    ) -> None:
        async def handler() -> None:
            await asyncio.wait_for(
                self.agent.handler(context),
                timeout=member["configuration"].get("task_timeout_s", 300),
            )

        async def renew() -> None:
            interval = max(0.5, min(5, context.task.get("lease_seconds", 15) / 3))
            while True:
                await asyncio.sleep(interval)
                try:
                    await context.transition("progress", {})
                except RegistryError as exc:
                    if exc.status == 409:
                        context.cancelled = True
                    raise
                await message.in_progress()

        work, lease = asyncio.create_task(handler()), asyncio.create_task(renew())
        try:
            await asyncio.wait((work, lease), return_when=asyncio.FIRST_COMPLETED)
            if lease.done():
                lease.result()
            work.result()
        finally:
            work.cancel()
            lease.cancel()
            await asyncio.gather(work, lease, return_exceptions=True)
