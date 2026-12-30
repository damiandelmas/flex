"""content_hash reconciliation: docpac SCHEMA_DDL declares the _raw_sources column
index_file actually depends on,
so the two build paths produce an IDENTICAL _raw_sources schema -> their chunks/sources
views converge (byte-identical going forward) and the schema stops lying."""
import sqlite3
import tempfile
from pathlib import Path

from flex.modules.docpac.compile.init import SCHEMA_DDL
from flex.modules.docpac.compile.worker import index_file, _ensure_docpac_views


def _cols(conn):
    return [r[1] for r in conn.execute("PRAGMA table_info(_raw_sources)")]


def test_schema_declares_content_hash():
    conn = sqlite3.connect(":memory:"); conn.executescript(SCHEMA_DDL)
    assert "content_hash" in _cols(conn)
    assert _cols(conn)[-1] == "content_hash"  # appended at end, matching the ALTER position


def test_both_build_paths_have_identical_raw_sources():
    a = sqlite3.connect(":memory:"); a.executescript(SCHEMA_DDL)  # init-schema
    d = Path(tempfile.mkdtemp()); (d / "context.json").write_text('{"name":"ch"}')
    (d / "x.md").write_text("---\ndoc_type: plan\n---\n# T\n\nbody.\n")
    b = sqlite3.connect(":memory:"); b.executescript(SCHEMA_DDL)
    index_file(b, str(d / "x.md"), lambda t: (_ for _ in ()).throw(RuntimeError("off")),
               corpus_root=str(d))
    assert _cols(a) == _cols(b)                       # identical schema across paths
    assert _cols(b).count("content_hash") == 1        # ALTER did not double-add


def test_sources_view_carries_content_hash():
    conn = sqlite3.connect(":memory:"); conn.executescript(SCHEMA_DDL)
    _ensure_docpac_views(conn)
    sv = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='view' AND name='sources'").fetchone()[0]
    assert "content_hash" in sv
