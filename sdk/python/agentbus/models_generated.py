"""Generated from JSON Schema by schemas/generate.mjs; do not edit."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter


class ProtocolModel(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    def __getitem__(self, key: str) -> Any:
        return getattr(self, "from_" if key == "from" else key)

    def get(self, key: str, default: Any = None) -> Any:
        return getattr(self, "from_" if key == "from" else key, default)


class StrictProtocolModel(ProtocolModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Reference(StrictProtocolModel):
    id: str
    revision: str


class ChildFile(StrictProtocolModel):
    path: str
    content_type: str | None = None
    size: int | None = None
    sha256: str | None = None


class DocumentMetadata(ProtocolModel):
    schema_version: str = Field(...)
    id: str = Field(...)
    revision: str = Field(...)
    trace_id: str = Field(...)
    project_id: str = Field(...)
    task_id: str | None = Field(None)
    from_: str = Field(..., alias="from")
    to: list[str] = Field(...)
    subject: str = Field(...)
    history: list[Reference] = Field(...)
    previous_revision: str | None = Field(None)
    child_files: list[str | ChildFile] = Field(...)
    created_at: str | None = Field(None)


class AgentEndpoint(StrictProtocolModel):
    agent_id: str


class RoleEndpoint(StrictProtocolModel):
    role: str


class Sender(StrictProtocolModel):
    agent_id: str
    role: str


class InferenceRequestPayload(StrictProtocolModel):
    subject: str = Field(...)
    input_refs: list[Reference] = Field(...)

class InferenceCompletedPayload(StrictProtocolModel):
    result: Reference = Field(...)

class InferenceDependencyChangedPayload(StrictProtocolModel):
    stale: Reference = Field(...)
    caused_by: Reference = Field(...)
    path_length: int = Field(...)

class ResultPublishedPayload(StrictProtocolModel):
    document: Reference = Field(...)
    recipients: list[str] = Field(...)

class TaskAcceptedPayload(StrictProtocolModel):
    attempt: int = Field(...)
    agent_id: str = Field(...)

class TaskProgressPayload(StrictProtocolModel):
    attempt: int = Field(...)
    note: str | None = Field(None)
    percent: float | None = Field(None)

class TaskRecheckRequestedPayload(StrictProtocolModel):
    category: str = Field(...)
    question: str = Field(...)

class TaskRecheckRepliedPayload(StrictProtocolModel):
    answer: str = Field(...)

class TaskFailedPayload(StrictProtocolModel):
    attempt: int = Field(...)
    error: str = Field(...)
    retryable: bool = Field(...)
    final: bool = Field(...)

class TaskCancelPayload(StrictProtocolModel):
    reason: str = Field(...)

class EnvelopeBase(ProtocolModel):
    protocol_version: str = Field(...)
    message_id: str = Field(...)
    project_id: str = Field(...)
    module_id: str | None = Field(None)
    trace_id: str = Field(...)
    task_id: str = Field(...)
    from_: Sender = Field(..., alias="from")
    to: AgentEndpoint | RoleEndpoint = Field(...)
    document: Reference | None = Field(None)
    in_reply_to: str | None = Field(None)
    created_at: str = Field(...)
    deadline: str | None = Field(None)
    attempt: int | None = Field(None)
    delegation_depth: int | None = Field(None)
    max_attempts: int | None = Field(None)


class InferenceRequestEnvelope(EnvelopeBase):
    type: Literal["inference.request"]
    payload: InferenceRequestPayload

class InferenceCompletedEnvelope(EnvelopeBase):
    type: Literal["inference.completed"]
    payload: InferenceCompletedPayload

class InferenceDependencyChangedEnvelope(EnvelopeBase):
    type: Literal["inference.dependency.changed"]
    payload: InferenceDependencyChangedPayload

class ResultPublishedEnvelope(EnvelopeBase):
    type: Literal["result.published"]
    payload: ResultPublishedPayload

class TaskAcceptedEnvelope(EnvelopeBase):
    type: Literal["task.accepted"]
    payload: TaskAcceptedPayload

class TaskProgressEnvelope(EnvelopeBase):
    type: Literal["task.progress"]
    payload: TaskProgressPayload

class TaskRecheckRequestedEnvelope(EnvelopeBase):
    type: Literal["task.recheck.requested"]
    payload: TaskRecheckRequestedPayload

class TaskRecheckRepliedEnvelope(EnvelopeBase):
    type: Literal["task.recheck.replied"]
    payload: TaskRecheckRepliedPayload

class TaskFailedEnvelope(EnvelopeBase):
    type: Literal["task.failed"]
    payload: TaskFailedPayload

class TaskCancelEnvelope(EnvelopeBase):
    type: Literal["task.cancel"]
    payload: TaskCancelPayload

EventEnvelope = Annotated[
    InferenceRequestEnvelope
    | InferenceCompletedEnvelope
    | InferenceDependencyChangedEnvelope
    | ResultPublishedEnvelope
    | TaskAcceptedEnvelope
    | TaskProgressEnvelope
    | TaskRecheckRequestedEnvelope
    | TaskRecheckRepliedEnvelope
    | TaskFailedEnvelope
    | TaskCancelEnvelope,
    Field(discriminator="type"),
]

EVENT_ADAPTER = TypeAdapter(EventEnvelope)
