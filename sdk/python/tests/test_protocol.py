from pathlib import Path

import pytest
from agentbus.models_generated import (
    DocumentMetadata,
    InferenceRequestEnvelope,
    Reference,
)
from agentbus.protocol import (
    ProtocolError,
    contained,
    parse_document,
    render_document,
    validate_envelope,
)

VECTORS = Path(__file__).resolve().parents[3] / "schemas" / "vectors"


@pytest.mark.parametrize(
    "path",
    sorted((*VECTORS.glob("*/*.md"), *VECTORS.glob("*/*.json"))),
    ids=lambda path: path.name,
)
def test_shared_vectors(path):
    parse = parse_document if path.suffix == ".md" else validate_envelope
    if path.parent.name == "invalid":
        with pytest.raises(ProtocolError) as error:
            parse(path.read_bytes())
        assert error.value.code == path.with_suffix(".expect").read_text().strip()
    elif path.suffix == ".md":
        _, body = parse(path.read_bytes())
        assert body.endswith(b"\r\n")
    else:
        parse(path.read_bytes())


def test_attachment_symlink_cannot_escape(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "files").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ProtocolError, match="escapes workspace"):
        contained(workspace, "files/outside")


def test_generated_models_preserve_typed_protocol_values():
    metadata, body = parse_document(
        (VECTORS / "valid" / "P1-R1.md").read_bytes()
    )
    envelope = validate_envelope(
        (VECTORS / "valid" / "request.json").read_bytes()
    )

    assert isinstance(metadata, DocumentMetadata)
    assert isinstance(metadata.history[0], Reference)
    assert metadata.history[0].id == "M1"
    assert metadata["project_id"] == "PROJECT-001"
    assert body.endswith(b"\r\n")
    round_trip, rendered_body = parse_document(render_document(metadata, body))
    assert round_trip.history[0] == metadata.history[0]
    assert rendered_body == body

    assert isinstance(envelope, InferenceRequestEnvelope)
    assert envelope.type == "inference.request"
    assert envelope.payload.input_refs[0].revision == "R1"
    assert envelope["message_id"] == envelope.message_id
