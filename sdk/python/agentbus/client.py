from __future__ import annotations

import asyncio
import hashlib
import os
import uuid
from urllib.parse import urlencode
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from .models_generated import AgentMsg, TaskMdFields
from .protocol import MAX_ENTRY, parse_document, render_document


class RegistryError(Exception):
    def __init__(self, status: int, code: str, detail: str = "") -> None:
        super().__init__(f"{code}: {detail}")
        self.status, self.code = status, code


@dataclass(frozen=True)
class Config:
    token: str = field(repr=False)
    agent_id: str
    project_id: str
    registry_url: str = "http://localhost:8080"
    nats_url: str = "nats://localhost:4222"
    nats_password: str = field(default="", repr=False)
    workspace: Path | None = None
    templates_dir: Path | None = None

    @classmethod
    def from_env(cls) -> Config:
        return cls(
            token=os.environ["AGENTBUS_TOKEN"],
            agent_id=os.environ["AGENTBUS_AGENT_ID"],
            project_id=os.environ["AGENTBUS_PROJECT_ID"],
            registry_url=os.getenv("AGENTBUS_REGISTRY_URL", "http://localhost:8080"),
            nats_url=os.getenv("AGENTBUS_NATS_URL", "nats://localhost:4222"),
            nats_password=os.getenv("AGENTBUS_NATS_PASSWORD", ""),
            workspace=Path(os.environ["AGENTBUS_WORKSPACE"])
            if "AGENTBUS_WORKSPACE" in os.environ
            else None,
            templates_dir=Path(os.environ["AGENTBUS_TEMPLATES_DIR"])
            if "AGENTBUS_TEMPLATES_DIR" in os.environ
            else Path(__file__).resolve().parents[3] / "templates",
        )


@dataclass
class Document:
    file_name: str
    parent_dir: str
    metadata: TaskMdFields
    body: str
    raw: bytes = b""


class Agent:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.prefix = f"/projects/{config.project_id}"
        self.http = httpx.AsyncClient(
            base_url=config.registry_url.rstrip("/") + "/v1/",
            timeout=65,
            trust_env=False,
        )
        self.artifacts = httpx.AsyncClient(timeout=65, trust_env=False)
        self.handler = None
        self.handler_role = None
        self.events: dict[str, Callable[[AgentMsg], Awaitable[None]]] = {}
        self._runner_generation: str | None = None

    async def __aenter__(self) -> Agent:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.http.aclose()
        await self.artifacts.aclose()

    async def request(
        self,
        method: str,
        path: str,
        body: dict | None = None,
        *,
        key: str | None = None,
    ) -> dict:
        headers = {"Authorization": f"Bearer {self.config.token}"}
        if self._runner_generation is not None:
            headers["X-AgentBus-Runner"] = self._runner_generation
        if method != "GET":
            headers["Idempotency-Key"] = key or uuid.uuid4().hex
        for retry in range(3):
            try:
                response = await self.http.request(
                    method, path.lstrip("/"), json=body, headers=headers
                )
            except httpx.TransportError:
                if retry == 2:
                    raise RegistryError(503, "TransportUnavailable") from None
            else:
                if response.is_success:
                    return response.json()
                if response.status_code not in (429, 500, 502, 503, 504) or retry == 2:
                    try:
                        error = response.json()
                    except ValueError:
                        error = {}
                    raise RegistryError(
                        response.status_code,
                        error.get("code", "HTTPError"),
                        error.get("detail", ""),
                    )
            await asyncio.sleep(0.2 * (2**retry))
        raise AssertionError("unreachable")

    async def membership(self) -> dict:
        return await self.request("GET", self.prefix + "/members/me")

    async def recheck_inbox(self, session_ref: str | None = None) -> dict:
        query = "?" + urlencode({"session_ref": session_ref}) if session_ref else ""
        return await self.request("GET", self.prefix + "/rechecks" + query)

    async def reply_recheck(self, task_id: str, message_id: str, answer: str) -> dict:
        return await self.request(
            "POST", f"{self.prefix}/tasks/{task_id}/rechecks/{message_id}/reply",
            {"answer": answer},
        )

    async def role_status(self, role_id: str, module_id: str) -> dict:
        return await self.request(
            "GET", f"{self.prefix}/modules/{module_id}/roles/{role_id}/status"
        )

    async def download(self, url: str, checksum: str, size: int, limit: int) -> bytes:
        if size < 0 or size > limit:
            raise RegistryError(422, "InvalidSize")
        data = bytearray()
        async with self.artifacts.stream("GET", url) as response:
            if not response.is_success:
                raise RegistryError(response.status_code, "DownloadFailed")
            async for chunk in response.aiter_bytes(chunk_size=65536):
                if len(data) + len(chunk) > size:
                    raise RegistryError(422, "ChecksumMismatch")
                data.extend(chunk)
        if len(data) != size or hashlib.sha256(data).hexdigest() != checksum:
            raise RegistryError(422, "ChecksumMismatch")
        return bytes(data)

    async def get_task_md_file(self, task_id: str, file_name: str) -> Document:
        info = await self.request(
            "GET", f"{self.prefix}/tasks/{task_id}/files/{file_name}"
        )
        entry = await self.download(
            info["download_url"], info["checksum_sha256"], info["size_bytes"], MAX_ENTRY
        )
        metadata, body = parse_document(entry)
        if (metadata.task_id not in (None, task_id) or metadata.project_id != self.config.project_id
                or not file_name.startswith(task_id + "_") or not info["parent_dir"].endswith("/" + task_id)):
            raise RegistryError(422, "IdentityMismatch")
        return Document(
            file_name=file_name,
            parent_dir=info["parent_dir"],
            metadata=metadata,
            body=body.decode("utf-8"),
            raw=entry,
        )

    async def publish_task_md_file(
        self,
        task_id: str,
        *,
        trace_id: str,
        from_endpoint: dict[str, str],
        to_endpoint: dict[str, str],
        subject: str,
        content: str | bytes,
        history: list[dict[str, Any]] | None = None,
        final_attempt: int | None = None,
        key: str | None = None,
    ) -> dict[str, Any]:
        stable_key = key or uuid.uuid4().hex
        front = {
            "task_id": task_id,
            "trace_id": trace_id,
            "project_id": self.config.project_id,
            "from": from_endpoint,
            "to": to_endpoint,
            "subject": subject,
            "history": history or [],
        }
        entry = render_document(front, content)
        size = len(entry)
        sha = hashlib.sha256(entry).hexdigest()
        reservation = await self.request(
            "POST",
            f"{self.prefix}/tasks/{task_id}/files/reserve",
            {"size": size, "sha256": sha},
            key=stable_key + ":reserve",
        )
        file_name = reservation["file_name"]
        upload = reservation.get("upload_url")
        if upload is None:
            uploads = await self.request(
                "POST",
                f"{self.prefix}/tasks/{task_id}/files/{file_name}/uploads",
                {"size": size, "sha256": sha, "content_type": "text/markdown; charset=utf-8"},
                key=stable_key + ":uploads",
            )
            upload = uploads["upload_url"]
        for retry in range(3):
            try:
                response = await self.artifacts.put(
                    upload["url"], content=entry, headers=upload["headers"]
                )
            except httpx.TransportError:
                if retry == 2:
                    raise RegistryError(503, "UploadUnavailable") from None
            else:
                if response.is_success or response.status_code == 412:
                    break
                if response.status_code < 500 or retry == 2:
                    raise RegistryError(response.status_code, "UploadFailed", file_name)
            await asyncio.sleep(0.2 * (2**retry))
        manifest = {"size": size, "sha256": sha, "content_type": "text/markdown; charset=utf-8"}
        if final_attempt is not None:
            manifest["final_attempt"] = final_attempt
        return await self.request(
            "POST",
            f"{self.prefix}/tasks/{task_id}/files/{file_name}/publish",
            manifest,
            key=stable_key + ":publish",
        )

    async def send_task_message(
        self, task_id: str, msg: dict[str, Any] | AgentMsg, *, key: str | None = None
    ) -> dict[str, Any]:
        payload = (
            msg.model_dump(by_alias=True, exclude_none=True)
            if isinstance(msg, AgentMsg)
            else msg
        )
        return await self.request(
            "POST", f"{self.prefix}/tasks/{task_id}/messages", payload, key=key
        )

    async def inbox(self, *message_types: str) -> dict[str, Any]:
        """Unread messages and resumable tasks for this authenticated worker."""
        query = urlencode([("type", value) for value in message_types])
        return await self.request("GET", self.prefix + "/inbox" + ("?" + query if query else ""))

    async def acknowledge(self, message_id: str) -> None:
        await self.request("POST", f"{self.prefix}/inbox/{message_id}/ack", {})

    async def reply(
        self, message: AgentMsg, content: str, *, reply_to: str | None = None,
        files: list[str] | None = None, error: bool = False, key: str | None = None,
    ) -> dict[str, Any]:
        """The registry looks up the parent's stored route and verifies both endpoints."""
        payload = {
            "in_reply_to": message.id,
            "to": message.from_.model_dump(exclude_none=True),
            "message_type": "error" if error else "response",
            "content": content,
            "reply_to": reply_to or f"t-{message.task_id}",
        }
        if files:
            payload["files"] = files
        return await self.send_task_message(message.task_id, payload, key=key)

    async def close_task(
        self,
        task_id: str,
        *,
        trace_id: str,
        from_endpoint: dict[str, str],
        to_endpoint: dict[str, str],
        content: str = "Task completed",
        key: str | None = None,
    ) -> dict[str, Any]:
        return await self.send_task_message(
            task_id,
            {
                "id": str(uuid.uuid4()),
                "task_id": task_id,
                "trace_id": trace_id,
                "reply_to": f"t-{task_id}",
                "from": from_endpoint,
                "to": to_endpoint,
                "content": content,
                "action": "close",
            },
            key=key,
        )

    async def create_task(self, **spec: Any) -> dict[str, Any]:
        return await self.request("POST", self.prefix + "/tasks", spec)

    def task(self, role_id: str):
        def register(handler):
            if self.handler is not None:
                raise ValueError("a worker can bind only one task handler")
            self.handler, self.handler_role = handler, role_id
            return handler

        return register

    async def run(self) -> None:
        from .worker import Worker

        await Worker(self).run()
