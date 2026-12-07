from pathlib import Path

import pytest
from agentbus.models_generated import AgentMsg, Endpoint, TaskMdFields
from agentbus.protocol import (
    ProtocolError,
    contained_file,
    parse_document,
    render_document,
    validate_agent_msg,
)

VECTORS = Path(__file__).resolve().parents[3] / "schemas" / "vectors"


@pytest.mark.parametrize(
    "path",
    sorted((*VECTORS.glob("*/*.md"), *VECTORS.glob("*/*.json"))),
    ids=lambda path: path.name,
)
def test_shared_vectors(path):
    parse = parse_document if path.suffix == ".md" else validate_agent_msg
    if path.parent.name == "invalid":
        with pytest.raises(ProtocolError) as error:
            parse(path.read_bytes())
        assert error.value.code == path.with_suffix(".expect").read_text().strip()
    elif path.suffix == ".md":
        _, body = parse(path.read_bytes())
        assert body.endswith(b"\r\n")
    else:
        parse(path.read_bytes())


def test_task_md_file_symlink_cannot_escape(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside = tmp_path / "outside.md"
    outside.write_text("secret")
    fname = "task-55555555-5555-4555-8555-555555555555_1000000.md"
    (workspace / fname).symlink_to(outside)
    with pytest.raises(ProtocolError, match="escapes workspace"):
        contained_file(workspace, fname)


def test_generated_models_preserve_typed_protocol_values():
    metadata, body = parse_document(
        (VECTORS / "valid" / "task_md_file_0.md").read_bytes()
    )
    msg = validate_agent_msg(
        (VECTORS / "valid" / "agent_msg_reply.json").read_bytes()
    )
    close_msg = validate_agent_msg(
        (VECTORS / "valid" / "agent_msg_close.json").read_bytes()
    )

    assert isinstance(metadata, TaskMdFields)
    assert isinstance(metadata.history[0], AgentMsg)
    assert isinstance(metadata.from_, Endpoint)
    assert metadata["project_id"] == "project-11111111-1111-4111-8111-111111111111"
    assert body.endswith(b"\r\n")
    round_trip, rendered_body = parse_document(render_document(metadata, body))
    assert round_trip.history[0] == metadata.history[0]
    assert rendered_body == body

    assert isinstance(msg, AgentMsg)
    assert msg.files == ["task-55555555-5555-4555-8555-555555555555_1000000.md"]
    assert msg.action is None
    assert close_msg.action == "close"
