import uuid
from pathlib import Path

import pytest

from flex.modules.docpac.compile.init import (
    _deterministic_file_uuid,
    _make_file_uuid_resolver,
)


def test_auto_file_identity_is_deterministic_without_uuid_sidecar(tmp_path):
    doc = tmp_path / "context" / "current.md"
    doc.parent.mkdir()
    doc.write_text("# Current\n", encoding="utf-8")

    resolver, mode = _make_file_uuid_resolver("auto", needs_soma_identity=False)

    assert mode == "deterministic"
    assert resolver(str(doc)) == _deterministic_file_uuid(str(doc))
    uuid.UUID(resolver(str(doc)))


def test_file_identity_aliases_can_force_deterministic(tmp_path):
    doc = tmp_path / "context" / "current.md"
    doc.parent.mkdir()
    doc.write_text("# Current\n", encoding="utf-8")

    resolver, mode = _make_file_uuid_resolver("skip-soma", needs_soma_identity=True)

    assert mode == "deterministic"
    assert resolver(str(doc)) == _deterministic_file_uuid(str(doc))


def test_invalid_file_identity_mode_is_rejected():
    with pytest.raises(ValueError):
        _make_file_uuid_resolver("surprise", needs_soma_identity=False)
