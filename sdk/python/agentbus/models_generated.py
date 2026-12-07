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
    role_id: str
    worker_id: str | None = None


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


class RoleMessageQueue(StrictProtocolModel):
    subject: str
    message: AgentMsg


class TaskMessageQueue(StrictProtocolModel):
    subject: str
    message: AgentMsg
    desc: str | None = None


class TaskMdFields(StrictProtocolModel):
    trace_id: str
    project_id: str
    from_: Endpoint = Field(..., alias="from")
    to: Endpoint
    subject: str
    history: list[AgentMsg]
    content: str


class TaskMdFile(StrictProtocolModel):
    file_name: str
    parent_dir: str
    storage: Literal["minio"] = "minio"
    fields_in_md_file: TaskMdFields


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
    role_id: str
    worker_id: str
    workspace_path: str
    labels: dict[str, str] | None = None
    agent_session_id: str | None = None
