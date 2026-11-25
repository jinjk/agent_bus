from __future__ import annotations

import asyncio
import hashlib
import mimetypes
import os
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from .models_generated import DocumentMetadata, EventEnvelope
from .protocol import (
    MAX_ENTRY,
    contained,
    parse_document,
    render_document,
    validate_path,
)

Ref = dict[str, str]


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
    metadata: DocumentMetadata
    body: str
    attachments: list[dict[str, Any]]
    agent: Agent
    raw: bytes = b""

    @property
    def ref(self) -> Ref:
        return {key: self.metadata[key] for key in ("id", "revision")}

    async def fetch_file(self, path: str, directory: Path) -> Path:
        dest = contained(directory, path)
        attachment = next(
            (item for item in self.attachments if item["path"] == path), None
        )
        if attachment is None:
            raise FileNotFoundError(path)
        data = await self.agent.download(
            attachment["download_url"],
            attachment["sha256"],
            attachment["size"],
            64 << 20,
        )
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        return dest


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
        self.events: dict[str, Callable[[EventEnvelope], Awaitable[None]]] = {}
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

    async def role_status(self, role: str, module_id: str = "default") -> dict:
        return await self.request(
            "GET", f"{self.prefix}/modules/{module_id}/roles/{role}/status"
        )

    async def recheck_inbox(self) -> dict:
        return await self.request("GET", f"{self.prefix}/rechecks")

    async def reply_recheck(
        self,
        task_id: str,
        message_id: str,
        answer: str,
        *,
        input_ref: Ref | None = None,
    ) -> dict:
        body: dict[str, Any] = {"answer": answer}
        if input_ref is not None:
            body["input"] = input_ref
        return await self.request(
            "POST", f"{self.prefix}/tasks/{task_id}/rechecks/{message_id}/reply", body
        )

    def revision_path(self, ref: Ref) -> str:
        return self.prefix + f"/documents/{ref['id']}/revisions/{ref['revision']}"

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

    async def get_document(self, ref: Ref) -> Document:
        info = await self.request("GET", self.revision_path(ref))
        entry = await self.download(
            info["download_url"], info["checksum_sha256"], info["size_bytes"], MAX_ENTRY
        )
        metadata, body = parse_document(entry)
        return Document(metadata, body.decode(), info["attachments"], self, entry)

    async def publish(
        self,
        reservation: dict,
        *,
        subject: str,
        content: str | bytes,
        history: list[Ref],
        recipients: list[str] | None = None,
        files: dict[str, Path] | None = None,
        key: str | None = None,
    ) -> Ref:
        stable_key = key or uuid.uuid4().hex
        front = {
            name: reservation[name]
            for name in ("id", "revision", "trace_id", "task_id", "project_id", "from")
        }
        if reservation.get("previous_revision"):
            front["previous_revision"] = reservation["previous_revision"]
        manifest, contents = [], {}
        for path, source in (files or {}).items():
            validate_path(path)
            with source.open("rb") as handle:
                data = handle.read((64 << 20) + 1)
            if (
                len(data) > 64 << 20
                or sum(map(len, contents.values())) + len(data) > 127 << 20
            ):
                raise RegistryError(422, "InvalidSize")
            contents[path] = data
            manifest.append(
                {
                    "path": path,
                    "size": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "content_type": mimetypes.guess_type(path)[0]
                    or "application/octet-stream",
                }
            )
        front.update(
            schema_version="1.0",
            subject=subject,
            to=recipients or [],
            history=history,
            child_files=manifest.copy(),
        )
        entry = render_document(front, content)
        contents["result.md"] = entry
        manifest.append(
            {
                "path": "result.md",
                "size": len(entry),
                "sha256": hashlib.sha256(entry).hexdigest(),
                "content_type": "text/markdown; charset=utf-8",
            }
        )
        route = self.revision_path(front)
        uploads = await self.request(
            "POST",
            route + "/uploads",
            {"objects": manifest},
            key=stable_key + ":uploads",
        )
        for path, data in contents.items():
            upload = uploads["uploads"][path]
            for retry in range(3):
                try:
                    response = await self.artifacts.put(
                        upload["url"], content=data, headers=upload["headers"]
                    )
                except httpx.TransportError:
                    if retry == 2:
                        raise RegistryError(503, "UploadUnavailable") from None
                else:
                    if response.is_success or response.status_code == 412:
                        break
                    if response.status_code < 500 or retry == 2:
                        raise RegistryError(response.status_code, "UploadFailed", path)
                await asyncio.sleep(0.2 * (2**retry))
        published = await self.request(
            "POST",
            route + "/publish",
            {"frontmatter": front, "objects": manifest},
            key=stable_key + ":publish",
        )
        return {name: published[name] for name in ("id", "revision")}

    async def create_requirement(
        self, subject: str, content: str, *, key: str | None = None
    ) -> Document:
        stable_key = key or uuid.uuid4().hex
        reservation = await self.request(
            "POST",
            self.prefix + "/requirements",
            {"subject": subject},
            key=stable_key + ":reserve",
        )
        ref = await self.publish(
            reservation, subject=subject, content=content, history=[], key=stable_key
        )
        return await self.get_document(ref)

    async def revise(
        self,
        ref: Ref,
        content: str,
        *,
        subject: str | None = None,
        task_id: str | None = None,
        history: list[Ref] | None = None,
        key: str | None = None,
    ) -> Ref:
        old = await self.get_document(ref)
        stable_key = key or uuid.uuid4().hex
        reservation = await self.request(
            "POST",
            self.prefix + "/documents/reserve",
            {
                "document_id": ref["id"],
                "previous_revision": ref["revision"],
                "trace_id": old.metadata["trace_id"],
                "task_id": task_id or old.metadata["task_id"],
            },
            key=stable_key + ":reserve",
        )
        return await self.publish(
            reservation,
            subject=subject or old.metadata["subject"],
            content=content,
            history=old.metadata["history"] if history is None else history,
            recipients=old.metadata["to"],
            key=stable_key,
        )

    async def delegate(self, **spec: Any) -> dict:
        return await self.request("POST", self.prefix + "/tasks", spec)

    async def lineage(self, ref: Ref, direction: str = "up") -> list[dict]:
        if direction not in ("up", "down"):
            raise ValueError("direction must be up or down")
        return (
            await self.request(
                "GET", self.revision_path(ref) + "/lineage?direction=" + direction
            )
        )["items"]

    def task(self, role: str):
        def register(handler):
            if self.handler is not None:
                raise ValueError("a worker can bind only one task handler")
            self.handler, self.handler_role = handler, role
            return handler

        return register

    def on(self, event_type: str):
        def register(handler):
            self.events[event_type] = handler
            return handler

        return register

    async def run(self) -> None:
        from .worker import Worker

        await Worker(self).run()
