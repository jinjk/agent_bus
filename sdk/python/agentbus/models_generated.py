"""Generated from doc/schema/entities.schema.json by schemas/generate.mjs; do not edit."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class StrictProtocolModel(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    def __getitem__(self, key: str) -> Any:
        return getattr(self, "from_" if key == "from" else key)

    def get(self, key: str, default: Any = None) -> Any:
        return getattr(self, "from_" if key == "from" else key, default)


class Endpoint(StrictProtocolModel):
    worker_id: str | None = None
    role_id: str


class RoleMessageQueue(StrictProtocolModel):
    subject: str
    project_id: str
    module_id: str
    role_id: str


class TaskMessageQueue(StrictProtocolModel):
    subject: str
    task_id: str
    status: Literal["active", "closed"]
    created_at: str | None = None
    closed_at: str | None = None


class AgentMsg(StrictProtocolModel):
    id: str
    task_id: str
    trace_id: str
    reply_to: str
    from_: Endpoint = Field(..., alias="from")
    to: Endpoint
    content: str
    action: Literal["close"] | None = None
    files: list[str] | None = None
    in_reply_to: str | None = None
    message_type: Literal["request", "response", "notification", "error"] | None = None
    created_at: str | None = None


class TaskMdFile(StrictProtocolModel):
    file_name: str
    parent_dir: str
    storage: Literal["minio"] = "minio"
    fields_in_md_file: TaskMdFields
    task_id: str
    size_bytes: int | None = None
    checksum_sha256: str | None = None
    published_at: str | None = None


class Project(StrictProtocolModel):
    id: str
    name: str
    creator: str
    description: str


class Module(StrictProtocolModel):
    id: str
    name: str
    creator: str
    description: str
    project_id: str


class Role(StrictProtocolModel):
    id: str
    name: str
    description: str


class Worker(StrictProtocolModel):
    id: str
    name: str
    role_id: str
    module_id: str
    project_id: str
    workspace_path: str


class Task(StrictProtocolModel):
    id: str
    name: str
    labels: dict[str, str] | None = None
    role_id: str
    worker_id: str | None = None
    workspace_path: str
    agent_session_id: str | None = None
    project_id: str
    module_id: str
    trace_id: str
    description: str | None = None
    status: Literal["pending", "running", "waiting", "completed", "failed", "cancelled"]
    created_at: str | None = None
    updated_at: str | None = None


class MessageDelivery(StrictProtocolModel):
    subject: str
    message: AgentMsg


class MessageWait(StrictProtocolModel):
    id: str
    task_id: str
    request_message_id: str
    worker_id: str | None = None
    agent_session_id: str | None = None
    expected_message_type: Literal["response"]
    expected_from: Endpoint | None = None
    status: Literal["waiting", "matched", "expired", "cancelled"]
    created_at: str
    expires_at: str | None = None
    response_message_id: str | None = None


class TaskMdFields(StrictProtocolModel):
    trace_id: str
    project_id: str
    from_: Endpoint = Field(..., alias="from")
    to: Endpoint
    subject: str
    history: list[AgentMsg]
    content: str
    task_id: str | None = None
    created_at: str | None = None


Endpoint.model_rebuild()
RoleMessageQueue.model_rebuild()
TaskMessageQueue.model_rebuild()
AgentMsg.model_rebuild()
TaskMdFile.model_rebuild()
Project.model_rebuild()
Module.model_rebuild()
Role.model_rebuild()
Worker.model_rebuild()
Task.model_rebuild()
MessageDelivery.model_rebuild()
MessageWait.model_rebuild()
TaskMdFields.model_rebuild()
