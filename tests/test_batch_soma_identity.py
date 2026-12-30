"""Batch docpac init SOMA-mints _edges_fs_identity.
Additive: _raw_sources.file_uuid stays deterministic (the hint, matching index_file);
the canonical identity edge is SOMA-minted, so a batch-init cell converges with an
index_file-built cell. Ephemeral corpora (soma exclude_paths) are skipped; the mint
never fails a compile.

HARNESS: every test AIRTIGHT-redirects the SOMA singleton to a temp DB (autouse
fixture) so minting NEVER touches the real ~/.soma authority. (Files must live outside
the /tmp exclude-list to actually mint, so they go under ~/.cache and are cleaned up;
only the SOMA *DB* redirect keeps prod clean.)
"""
import sqlite3
import tempfile
from pathlib import Path

import pytest

pytestmark = pytest.mark.usefixtures("_allow_ephemeral")


@pytest.fixture
def _allow_ephemeral(monkeypatch):
    # fixtures live under pytest's /tmp tmp_path, which the ephemeral rule excludes
    monkeypatch.setenv("SOMA_ALLOW_EPHEMERAL", "1")
    # These tests exercise SOMA minting; sd-store is the default provider.
    monkeypatch.setenv("FLEX_IDENTITY", "soma")

import flex.modules.soma.lib.identity.file_identity.identity as _soma_fi
from flex.modules.docpac.compile.init import (
    SCHEMA_DDL, _mint_batch_identity, make_source_id, _deterministic_file_uuid)


@pytest.fixture(autouse=True)
def _isolate_soma(tmp_path):
    """Redirect the SOMA file-identity singleton to a per-test temp DB so mints
    never pollute the real ~/.soma/file-identity.db."""
    prev = _soma_fi._instance
    _soma_fi._instance = _soma_fi.FileIdentity(db_path=tmp_path / "soma-test.db")
    try:
        yield
    finally:
        _soma_fi._instance = prev


class _E:
    def __init__(self, p): self.path = p


def _cell_with_source(path):
    conn = sqlite3.connect(":memory:"); conn.executescript(SCHEMA_DDL)
    conn.execute("INSERT INTO _raw_sources (source_id, source_path) VALUES (?,?)",
                 (make_source_id(str(path)), str(path)))
    return conn


def test_batch_mints_real_soma_edge():
    # File must be non-ephemeral (not under /tmp) to be minted → ~/.cache, cleaned up.
    d = Path.home() / ".cache" / "flex-bsi-test"; d.mkdir(parents=True, exist_ok=True)
    f = d / "n.md"; f.write_text("body")
    try:
        conn = _cell_with_source(f)
        assert _mint_batch_identity(conn, [_E(str(f))]) == 1
        row = conn.execute("SELECT source_id, file_uuid FROM _edges_fs_identity").fetchone()
        assert row and row[0] == make_source_id(str(f)) and row[1]
        assert row[1] != _deterministic_file_uuid(str(f))  # real SOMA, not the hash
    finally:
        f.unlink(missing_ok=True)


def test_directional_stability():
    d = Path.home() / ".cache" / "flex-bsi-test"; d.mkdir(parents=True, exist_ok=True)
    f = d / "s.md"; f.write_text("body")
    try:
        conn = _cell_with_source(f)
        _mint_batch_identity(conn, [_E(str(f))])
        u1 = conn.execute("SELECT file_uuid FROM _edges_fs_identity").fetchone()[0]
        _mint_batch_identity(conn, [_E(str(f))])  # re-run
        u2 = conn.execute("SELECT file_uuid FROM _edges_fs_identity").fetchone()[0]
        assert u1 == u2  # same path → same uuid
    finally:
        f.unlink(missing_ok=True)


def test_ephemeral_path_excluded():
    tf = Path(tempfile.mkdtemp()) / "x.md"; tf.write_text("y")  # under /tmp
    conn = _cell_with_source(tf)
    assert _mint_batch_identity(conn, [_E(str(tf))]) == 0  # soma exclude_paths


def test_only_inserted_sources_minted_and_never_raises():
    conn = sqlite3.connect(":memory:"); conn.executescript(SCHEMA_DDL)
    # entry never inserted into _raw_sources → skipped, no dangling edge, no raise.
    assert _mint_batch_identity(conn, [_E("/nonexistent/z.md")]) == 0
    tables = {r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    if "_edges_fs_identity" in tables:
        assert conn.execute("SELECT COUNT(*) FROM _edges_fs_identity").fetchone()[0] == 0
