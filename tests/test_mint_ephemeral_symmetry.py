"""Both SOMA-mint paths (index_file incremental + docpac batch init) exclude ephemeral
corpora (/tmp,/var/tmp,/dev) symmetrically, single-sourced from soma's
IDENTITY_APPLICABILITY — so fixture/test cells never pollute the shared ~/.soma."""
import sqlite3
import tempfile
from pathlib import Path

import pytest

import flex.modules.soma.lib.identity.file_identity.identity as _soma_fi
from flex.modules.docpac.compile.init import SCHEMA_DDL, _is_identity_excluded, make_source_id
from flex.modules.docpac.compile.worker import _mint_file_identity


@pytest.fixture(autouse=True)
def _isolate_soma(tmp_path):
    prev = _soma_fi._instance
    _soma_fi._instance = _soma_fi.FileIdentity(db_path=tmp_path / "soma-test.db")
    try:
        yield
    finally:
        _soma_fi._instance = prev


def test_exclusion_single_sourced_from_soma():
    assert _is_identity_excluded("/tmp/x.md")
    assert _is_identity_excluded("/var/tmp/y")
    assert _is_identity_excluded("/dev/z")
    assert not _is_identity_excluded("/home/someone/.cache/real/n.md")


def test_index_file_mint_skips_ephemeral():
    tf = Path(tempfile.mkdtemp()) / "x.md"; tf.write_text("y")  # under /tmp
    conn = sqlite3.connect(":memory:"); conn.executescript(SCHEMA_DDL)
    # index_file skips /tmp files, as batch init does
    assert _mint_file_identity(conn, make_source_id(str(tf)), str(tf)) is False
    made = conn.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='_edges_fs_identity'"
    ).fetchone()[0]
    assert made == 0  # no table, no ~/.soma pollution
