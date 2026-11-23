"""Strict, bounded parsing. Markdown bytes are returned without normalization."""

from __future__ import annotations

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

from .models_generated import EVENT_ADAPTER, DocumentMetadata, EventEnvelope

MAX_ENTRY = 1 << 20
TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")


class ProtocolError(ValueError):
    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        super().__init__(f"{code}: {detail}")


root = files("agentbus").joinpath("schemas")
resources = {}
for directory in (root, root.joinpath("events")):
    for path in directory.iterdir():
        if path.name.endswith(".json"):
            schema = json.loads(path.read_text())
            resources[schema["$id"]] = Resource.from_contents(schema)
registry = Registry().with_resources(resources.items())
validators = {
    name: Draft202012Validator(
        json.loads(root.joinpath(name).read_text()),
        registry=registry,
        format_checker=FormatChecker(),
    )
    for name in ("document.frontmatter.v1.json", "envelope.v1.json")
}


def validate_path(path: str) -> str:
    if (
        not isinstance(path, str)
        or not path.startswith("files/")
        or unicodedata.normalize("NFC", path) != path
        or any(c in path for c in "\\\x00\r\n")
        or any(p in ("", ".", "..") or len(p.encode()) > 255 for p in path.split("/"))
    ):
        raise ProtocolError("InvalidDocument", "unsafe attachment path")
    return path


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


def parse_document(data: bytes) -> tuple[DocumentMetadata, bytes]:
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
    try:
        validators["document.frontmatter.v1.json"].validate(metadata)
    except Exception as exc:
        raise ProtocolError("InvalidDocument", str(exc)) from exc
    seen = set()
    for entry in metadata["child_files"]:
        path = validate_path(entry if isinstance(entry, str) else entry["path"])
        if path in seen:
            raise ProtocolError("InvalidDocument", "duplicate attachment")
        seen.add(path)
    for ref in metadata["history"]:
        if (ref["id"], ref["revision"]) == (metadata["id"], metadata["revision"]):
            raise ProtocolError("InvalidDocument", "self reference")
    return DocumentMetadata.model_validate(metadata), data[end + 5 :]


def render_document(
    metadata: dict[str, Any] | DocumentMetadata, body: str | bytes
) -> bytes:
    values = (
        metadata.model_dump(by_alias=True, exclude_none=True)
        if isinstance(metadata, DocumentMetadata)
        else metadata
    )
    # JSON values are valid YAML 1.2 and avoid accidental scalar conversions.
    header = "\n".join(
        f"{k}: {json.dumps(v, ensure_ascii=False, allow_nan=False, default=_model_json)}"
        for k, v in values.items()
    )
    data = (
        b"---\n"
        + header.encode()
        + b"\n---\n"
        + (body.encode() if isinstance(body, str) else body)
    )
    parse_document(data)
    return data


def _model_json(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(by_alias=True, exclude_none=True)
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def validate_envelope(data: bytes) -> EventEnvelope:
    if len(data) > 65536:
        raise ProtocolError("InvalidEnvelope", "message exceeds 64 KiB")
    try:
        value = json.loads(data)
        validators["envelope.v1.json"].validate(value)
        return EVENT_ADAPTER.validate_python(value)
    except Exception as exc:
        raise ProtocolError("InvalidEnvelope", "invalid envelope") from exc


def contained(root: Path, path: str) -> Path:
    validate_path(path)
    base = root.resolve()
    dest = (base / path).resolve()
    if not dest.is_relative_to(base):
        raise ProtocolError("InvalidDocument", "path escapes workspace")
    return dest
