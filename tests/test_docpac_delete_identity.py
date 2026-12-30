"""Docpac reconcile-delete must prune _edges_fs_identity, as the code path does:
docpac mints identity, so a vanished .md must not leave an orphan identity edge.
The re-insert path keeps it (the mint re-stamps idempotently, so a failed mint
loses nothing)."""
import sqlite3

from flex.modules.docpac.compile.init import SCHEMA_DDL
from flex.modules.docpac.compile.worker import _delete_source_rows, _FS_IDENTITY_DDL


def _cell():
    conn = sqlite3.connect(":memory:"); conn.executescript(SCHEMA_DDL)
    conn.execute(_FS_IDENTITY_DDL)
    conn.execute("INSERT INTO _raw_sources (source_id, source_path) VALUES ('s','/x.md')")
    conn.execute("INSERT INTO _edges_fs_identity (source_id, file_uuid) VALUES ('s','u')")
    conn.execute("INSERT INTO _raw_chunks (id, content) VALUES ('c','x')")
    conn.execute("INSERT INTO _edges_source (chunk_id, source_id, source_type, position) "
                 "VALUES ('c','s','md',0)")
    return conn


def test_reconcile_delete_prunes_identity_edge():
    conn = _cell()
    _delete_source_rows(conn, "s", drop_source=True)
    assert conn.execute("SELECT COUNT(*) FROM _edges_fs_identity WHERE source_id='s'").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM _raw_sources WHERE source_id='s'").fetchone()[0] == 0


def test_reinsert_path_keeps_identity_edge():
    conn = _cell()
    _delete_source_rows(conn, "s", drop_source=False)   # index_file re-insert path
    assert conn.execute("SELECT COUNT(*) FROM _edges_fs_identity WHERE source_id='s'").fetchone()[0] == 1


def test_older_cell_without_identity_table_does_not_raise():
    conn = sqlite3.connect(":memory:"); conn.executescript(SCHEMA_DDL)
    conn.execute("INSERT INTO _raw_sources (source_id, source_path) VALUES ('s','/y.md')")
    _delete_source_rows(conn, "s", drop_source=True)    # no _edges_fs_identity table → no raise
