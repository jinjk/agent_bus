"""Strict, bounded parsing for entities.schema.json (agent_msg and task_md_file)."""

from __future__ import annotations

from datetime import datetime
import json
import re
import unicodedata
from importlib.resources import files
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from yaml.nodes import MappingNode, ScalarNode, SequenceNode
from yaml.tokens import AliasToken, AnchorToken, TagToken

from .models_generated import AgentMsg, TaskMdFields

MAX_ENTRY = 1 << 20
MAX_MESSAGE = 65536
MIN_FILE_SEQ = 1000000

_UUID = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
UUID_RE = re.compile(rf"^{_UUID}$")
PROJECT_ID_RE = re.compile(rf"^project-{_UUID}$")
MODULE_ID_RE = re.compile(rf"^module-{_UUID}$")
ROLE_ID_RE = re.compile(rf"^role-{_UUID}$")
WORKER_ID_RE = re.compile(rf"^worker-{_UUID}$")
TASK_ID_RE = re.compile(rf"^task-{_UUID}$")
TASK_MD_FILE_RE = re.compile(rf"^task-{_UUID}_[1-9][0-9]{{6,}}\.md$")
ROLE_QUEUE_SUBJECT_RE = re.compile(rf"^c-project-{_UUID}\.module-{_UUID}\.role-{_UUID}$")
TASK_QUEUE_SUBJECT_RE = re.compile(rf"^t-task-{_UUID}$")


class ProtocolError(ValueError):
    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        super().__init__(f"{code}: {detail}")


_root = files("agentbus").joinpath("schemas")
_entities_schema = json.loads(_root.joinpath("entities.schema.json").read_text())
_base_id = _entities_schema["$id"]
_registry = Registry().with_resource(_base_id, Resource.from_contents(_entities_schema))

_formats = FormatChecker()


@_formats.checks("date-time", raises=ValueError)
def _valid_timestamp(value: object) -> bool:
    if not isinstance(value, str):
        return True
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})", value):
        return False
    return datetime.fromisoformat(value.upper().replace("Z", "+00:00")).tzinfo is not None


validators = {
    "agent_msg": Draft202012Validator(
        {"$schema": "https://json-schema.org/draft/2020-12/schema", "$ref": f"{_base_id}#/$defs/agent_msg"},
        registry=_registry,
        format_checker=_formats,
    ),
    "task_md_file": Draft202012Validator(
        {"$schema": "https://json-schema.org/draft/2020-12/schema", "$ref": f"{_base_id}#/$defs/task_md_file"},
        registry=_registry,
        format_checker=_formats,
    ),
    "task_md_file_fields": Draft202012Validator(
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$ref": f"{_base_id}#/$defs/task_md_fields",
        },
        registry=_registry,
        format_checker=_formats,
    ),
}


def validate_path_segment(segment: str) -> str:
    if (
        not isinstance(segment, str)
        or segment in ("", ".", "..")
        or len(segment.encode()) > 255
        or unicodedata.normalize("NFC", segment) != segment
        or any(c in segment for c in "/\\\x00\r\n")
    ):
        raise ProtocolError("InvalidPathSegment", f"unsafe path segment: {segment!r}")
    return segment


def validate_task_md_file_name(file_name: str) -> str:
    if not isinstance(file_name, str) or not TASK_MD_FILE_RE.match(file_name):
        raise ProtocolError("InvalidDocument", f"invalid task_md_file name: {file_name!r}")
    return file_name


class StrictLoader(yaml.SafeLoader):
    pass


# YAML 1.2 scalar semantics: yes/no and timestamps remain strings.
StrictLoader.yaml_implicit_resolvers = {
    key: [
        (tag, regex)
        for tag, regex in values
        if tag not in ("tag:yaml.org,2002:bool", "tag:yaml.org,2002:timestamp")
    ]
    for key, values in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
StrictLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|false|True|False|TRUE|FALSE)$"),
    list("tTfF"),
)


def check_node(node: Any, depth: int = 0) -> None:
    if depth > 20:
        raise ProtocolError("UnsafeYAML", "depth limit")
    if isinstance(node, MappingNode):
        seen = set()
        for key, value in node.value:
            if (
                not isinstance(key, ScalarNode)
                or key.tag != "tag:yaml.org,2002:str"
                or key.value in seen
            ):
                raise ProtocolError("UnsafeYAML", "duplicate or non-string key")
            seen.add(key.value)
            check_node(value, depth + 1)
    elif isinstance(node, SequenceNode):
        for child in node.value:
            check_node(child, depth + 1)
    elif isinstance(node, ScalarNode):
        if node.tag.rsplit(":", 1)[-1] not in (
            "str",
            "int",
            "float",
            "bool",
            "null",
        ) or (not node.tag.endswith(":str") and len(node.value) > 128):
            raise ProtocolError("UnsafeYAML", "unsupported scalar")


def parse_document(data: bytes) -> tuple[TaskMdFields, bytes]:
    if len(data) > MAX_ENTRY or not data.startswith(b"---\n"):
        raise ProtocolError("InvalidDocument", "entry size or opening delimiter")
    end = data.find(b"\n---\n", 4)
    if end < 0 or end - 4 > 65536:
        raise ProtocolError("InvalidDocument", "front matter delimiter or size")
    try:
        data.decode("utf-8")
        header = data[4:end].decode("utf-8")
        if any(
            isinstance(token, (AliasToken, AnchorToken, TagToken))
            for token in yaml.scan(header)
        ):
            raise ProtocolError("UnsafeYAML", "aliases, anchors and tags are forbidden")
        node = yaml.compose(header, Loader=StrictLoader)
        if not isinstance(node, MappingNode):
            raise ProtocolError("UnsafeYAML", "expected mapping")
        check_node(node)
        metadata = yaml.load(header, Loader=StrictLoader)
    except (yaml.YAMLError, UnicodeError, RecursionError) as exc:
        raise ProtocolError("UnsafeYAML", "invalid YAML") from exc
    body = data[end + 5 :]
    if "content" in metadata:
        raise ProtocolError("InvalidDocument", "content belongs in the body")
    try:
        metadata["content"] = body.decode("utf-8")
        validators["task_md_file_fields"].validate(metadata)
        if "task_id" in metadata:
            previous = None
            for msg in metadata["history"]:
                if msg["task_id"] != metadata["task_id"]:
                    raise ValueError("unrelated history")
                if "created_at" in msg:
                    stamp = datetime.fromisoformat(msg["created_at"].upper().replace("Z", "+00:00"))
                    if previous and stamp < previous:
                        raise ValueError("unordered history")
                    previous = stamp
    except Exception as exc:
        raise ProtocolError("InvalidDocument", str(exc)) from exc
    return TaskMdFields.model_validate(metadata), body


def render_document(
    metadata: dict[str, Any] | TaskMdFields, body: str | bytes | None = None
) -> bytes:
    if isinstance(metadata, TaskMdFields):
        values = metadata.model_dump(by_alias=True, exclude_none=True)
    else:
        values = dict(metadata)
    raw_body = (
        body
        if body is not None
        else values.get("content", "")
    )
    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    front = {k: v for k, v in values.items() if k != "content"}
    # JSON values are valid YAML 1.2 and avoid accidental scalar conversions.
    header = "\n".join(
        f"{k}: {json.dumps(v, ensure_ascii=False, allow_nan=False, default=_model_json)}"
        for k, v in front.items()
    )
    data = b"---\n" + header.encode("utf-8") + b"\n---\n" + body_bytes
    parse_document(data)
    return data


def _model_json(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(by_alias=True, exclude_none=True)
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def validate_agent_msg(data: bytes) -> AgentMsg:
    if len(data) > MAX_MESSAGE:
        raise ProtocolError("InvalidMessage", "message exceeds 64 KiB")
    try:
        value = json.loads(data)
        validators["agent_msg"].validate(value)
        return AgentMsg.model_validate(value)
    except Exception as exc:
        raise ProtocolError("InvalidMessage", str(exc)) from exc


def contained_file(root: Path, file_name: str) -> Path:
    validate_task_md_file_name(file_name)
    base = root.resolve()
    dest = (base / file_name).resolve()
    if not dest.is_relative_to(base):
        raise ProtocolError("InvalidDocument", "path escapes workspace")
    return dest
