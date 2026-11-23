from pathlib import Path

import pytest
from agentbus.protocol import (
    ProtocolError,
    contained,
    parse_document,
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
