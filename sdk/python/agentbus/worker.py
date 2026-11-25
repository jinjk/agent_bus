from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import nats
from nats.errors import TimeoutError as NatsTimeout

from .client import Agent, Document, Ref, RegistryError
from .protocol import ProtocolError, TOKEN, validate_envelope

log = logging.getLogger(__name__)


class PermanentError(Exception):
    pass


class TaskContext:
    def __init__(
        self,
        agent: Agent,
        task: dict,
        attempt: int,
        role: str,
        worker_id: str,
        workspace: Path,
        skill_files: list[Path],
    ):
        self.agent, self.task, self.attempt, self.role = agent, task, attempt, role
        self.worker_id = worker_id
        self.inputs: list[Ref] = task["inputs"]
        self.path = agent.prefix + "/tasks/" + task["task_id"]
        self.workspace = workspace / task["task_id"]
        self.doc_dir = self.workspace / "doc"
        self.input_dir = self.workspace / "input"
        self.skills = [
            {"name": path.name, "content": path.read_text(encoding="utf-8")}
            for path in skill_files
        ]
        self.skill = "\n\n".join(skill["content"] for skill in self.skills)
        self.result: Ref | None = None
        self.cancelled = False
        self.parked = False
        self.session_ref: str | None = None

    async def prepare(self) -> None:
        workspace_root = self.workspace.parent.resolve()
        self.workspace.mkdir(parents=True, exist_ok=True)
        task_root = self.workspace.resolve()
        if not task_root.is_relative_to(workspace_root):
            raise PermanentError("task workspace escapes configured directory")
        self.doc_dir.mkdir(parents=True, exist_ok=True)
        self.input_dir.mkdir(parents=True, exist_ok=True)
        if not self.doc_dir.resolve().is_relative_to(task_root):
            raise PermanentError("doc directory escapes task workspace")
        base = self.input_dir.resolve()
        if not base.is_relative_to(task_root):
            raise PermanentError("input directory escapes task workspace")
        self.input_dir.chmod(0o755)
        try:
            for ref in self.inputs:
                if not TOKEN.fullmatch(ref["id"]) or not TOKEN.fullmatch(ref["revision"]):
                    raise PermanentError("input reference cannot be represented as a workspace filename")
                document = await self.agent.get_document(ref)
                path = (base / f"{ref['id']}-{ref['revision']}.md").resolve()
                if not path.is_relative_to(base):
                    raise PermanentError("input reference escapes task workspace")
                if path.exists() and path.read_bytes() != document.raw:
                    raise PermanentError("input revision already exists with different contents")
                if not path.exists():
                    path.write_bytes(document.raw)
                path.chmod(0o444)
        finally:
            self.input_dir.chmod(0o555)

    async def request_recheck(self, category: str, question: str) -> dict:
        result = await self.transition(
            "recheck", {"category": category, "question": question}
        )
        self.parked = True
        return result

    async def bind_session(self, session_ref: str) -> dict:
        bound = await self.transition("session", {"session_ref": session_ref})
        self.session_ref = bound["session_ref"]
        return bound

    async def session_rechecks(self) -> dict:
        if self.session_ref is None:
            return {"items": []}
        query = urlencode(
            {"session_ref": self.session_ref, "parent_task_id": self.task["task_id"]}
        )
        return await self.agent.request("GET", f"{self.agent.prefix}/rechecks?{query}")

    async def communication_history(self) -> list[dict]:
        items: list[dict] = []
        params = "?limit=100"
        while True:
            page = (await self.agent.request("GET", f"{self.path}/history{params}"))[
                "items"
            ]
            items.extend(page or [])
            if not page or len(page) < 100:
                return items
            params = f"?limit=100&after={page[-1]['message_id']}"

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
        module = member.get("module_id", "default")
        skill_files = self._skill_files(module, role)
        try:
            concurrency = int(member.get("max_concurrency", 1))
        except (TypeError, ValueError):
            raise PermanentError("membership has invalid max_concurrency") from None
        if not 1 <= concurrency <= 64:
            raise PermanentError("max_concurrency must be between 1 and 64")
        worker_ids = [
            "worker-"
            + hashlib.sha256(
                f"{cfg.project_id}/{cfg.agent_id}/{slot}".encode()
            ).hexdigest()[:24]
            for slot in range(concurrency)
        ]
        worker_locks = {worker_id: asyncio.Lock() for worker_id in worker_ids}
        options = (
            {"user": cfg.agent_id, "password": cfg.nats_password}
            if cfg.nats_password
            else {}
        )
        connection = await nats.connect(cfg.nats_url, **options)
        heartbeat = None
        try:
            if agent.handler is not None:
                registration = await agent.request("POST", agent.prefix + "/runner", {})
                agent._runner_generation = registration["generation"]
            heartbeat = asyncio.create_task(self._heartbeat())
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
                if module == "default" and member.get("legacy_role_consumer"):
                    subscriptions.append(
                        await js.pull_subscribe_bind(
                            stream="TASKS", durable=member["legacy_role_consumer"]
                        )
                    )
            active: set[asyncio.Task] = set()
            try:
                while True:
                    if heartbeat.done():
                        heartbeat.result()
                    completed = {task for task in active if task.done()}
                    for task in completed:
                        active.remove(task)
                        task.result()
                    if len(active) >= concurrency:
                        await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
                        continue
                    for subscription in subscriptions:
                        if len(active) >= concurrency:
                            break
                        try:
                            messages = await subscription.fetch(1, timeout=1)
                        except (NatsTimeout, asyncio.TimeoutError):
                            continue
                        for message in messages:
                            task = asyncio.create_task(
                                self._safe_process(
                                    message,
                                    role,
                                    module,
                                    workspace,
                                    member,
                                    worker_ids,
                                    worker_locks,
                                    skill_files,
                                )
                            )
                            active.add(task)
            finally:
                for task in active:
                    task.cancel()
                await asyncio.gather(*active, return_exceptions=True)
        finally:
            if heartbeat is not None:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
            if agent._runner_generation is not None:
                try:
                    await agent.request("POST", agent.prefix + "/runner/release", {})
                except RegistryError:
                    log.warning("Could not release runner lease; it will expire")
            agent._runner_generation = None
            await connection.close()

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
            raise PermanentError(f"no skill template found for module {module} role {role}")
        return files

    async def _heartbeat(self) -> None:
        while True:
            if self.agent._runner_generation is not None:
                try:
                    await self.agent.request("POST", self.agent.prefix + "/runner", {})
                except RegistryError as exc:
                    if exc.status < 500:
                        raise
                    log.warning("Runner lease renewal failed")
            try:
                await self.agent.request(
                    "POST", f"/agents/{self.agent.config.agent_id}/heartbeat", {}
                )
            except RegistryError:
                log.warning("Agent heartbeat failed")
            await asyncio.sleep(10)

    async def _safe_process(self, message: Any, *args: Any) -> None:
        try:
            await self._process(message, *args)
        except asyncio.CancelledError:
            await message.nak()
            raise
        except Exception:
            log.warning(
                "Task delivery could not be processed; requesting redelivery",
                exc_info=True,
            )
            await message.nak(delay=2)

    async def _process(
        self,
        message: Any,
        role: str,
        module: str,
        workspace: Path,
        member: dict,
        worker_ids: list[str],
        worker_locks: dict[str, asyncio.Lock],
        skill_files: list[Path],
    ) -> None:
        try:
            event = validate_envelope(message.data)
        except ProtocolError:
            await message.term()
            return
        agent = self.agent
        target = event.to
        if (
            event.project_id != agent.config.project_id
            or (
                event.type == "inference.request"
                and (event.get("module_id") or "default") != module
            )
            or target.get("role", role) != role
            or target.get("agent_id", agent.config.agent_id) != agent.config.agent_id
        ):
            await message.term()
            return
        if event.type != "inference.request":
            callback = agent.events.get(event.type)
            if callback is not None:
                await callback(event)
            await message.ack()
            return
        if agent.handler is None:
            await message.nak(delay=5)
            return
        path = agent.prefix + "/tasks/" + event.task_id
        task = await agent.request("GET", path)
        if task.get("bound_worker_agent_id") not in (None, "", agent.config.agent_id):
            await message.ack()
            return
        bound_worker = task.get("bound_worker_id")
        if bound_worker:
            worker_id = (
                agent.config.agent_id
                if bound_worker == agent.config.agent_id
                else bound_worker
            )
            lock = worker_locks.setdefault(worker_id, asyncio.Lock())
        else:
            worker_id = next(
                (candidate for candidate in worker_ids if not worker_locks[candidate].locked()),
                "",
            )
            if not worker_id:
                await message.nak(delay=2)
                return
            lock = worker_locks[worker_id]
        if lock.locked():
            await message.nak(delay=2)
            return
        await lock.acquire()
        context: TaskContext | None = None
        try:
            try:
                attempt = await agent.request(
                    "POST",
                    path + "/attempts",
                    {"message_id": event.message_id, "worker_id": worker_id},
                )
            except RegistryError as exc:
                if exc.code in ("WorkerBusy", "RunnerConflict"):
                    await message.nak(delay=2)
                    return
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
            context = TaskContext(
                agent, task, attempt["attempt"], role, worker_id, workspace, skill_files
            )
            await context.prepare()
            context.session_ref = attempt.get("session_ref")
            result = task.get("result")
            if result is None:
                await self._run_handler(message, context, member)
                state = await agent.request("GET", path)
                current = next(
                    (a for a in state["attempts"] if a["attempt"] == context.attempt),
                    None,
                )
                if context.parked or (current and current["outcome"] == "parked"):
                    await message.ack()
                    return
                result = context.result or state.get("result")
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
            if context is None:
                raise
            await context.transition("fail", {"error": exc.code, "retryable": False})
        except Exception as exc:
            if context is None:
                raise
            if not context.parked:
                await context.transition(
                    "fail",
                    {
                        "error": type(exc).__name__,
                        "retryable": not isinstance(exc, PermanentError),
                    },
                )
        finally:
            lock.release()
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
