"""The optional JSON payload shares the annotation's existing revision contract."""

import sqlite3

import pytest

from flex.modules.extension.ledger.install import ensure_schema


def ledger():
    conn = sqlite3.connect(":memory:")
    conn.execute("PRAGMA foreign_keys=ON")
    ensure_schema(conn)
    conn.execute(
        "INSERT INTO annotations(annotation_id,target_cell_id,target_chunk_id,note) "
        "VALUES ('a','cell','entry','unchanged note')"
    )
    conn.commit()
    return conn


def test_metadata_lifecycle():
    conn = ledger()
    payload = '{"schema":"test-v1","value":1}'
    assert conn.execute("SELECT metadata FROM annotations").fetchone() == (None,)
    conn.execute("UPDATE annotations SET metadata=?", (payload,))
    assert conn.execute(
        "SELECT metadata,current_revision FROM annotations"
    ).fetchone() == (payload, 2)
    # An unchanged payload is not another revision.
    conn.execute("UPDATE annotations SET metadata=?", (payload,))
    assert conn.execute("SELECT current_revision FROM annotations").fetchone() == (2,)
    # Existing note-only writers retain the payload.
    conn.execute("UPDATE annotations SET note='revised note'")
    conn.execute("UPDATE annotations SET metadata=NULL")
    conn.execute("DELETE FROM annotations")
    assert conn.execute(
        "SELECT revision,metadata,operation FROM annotation_history ORDER BY revision"
    ).fetchall() == [
        (1, None, "superseded"),
        (2, payload, "superseded"),
        (3, payload, "superseded"),
        (4, None, "removed"),
    ]
    assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    conn.close()


def test_metadata_insert_and_delete_preserve_payload():
    conn = ledger()
    payload = '{"schema":"test-v1"}'
    conn.execute(
        "INSERT INTO annotations(annotation_id,target_cell_id,target_chunk_id,note,metadata) "
        "VALUES ('b','cell','other-entry','other note',?)", (payload,)
    )
    conn.execute("DELETE FROM annotations WHERE annotation_id='b'")
    assert conn.execute(
        "SELECT metadata,operation FROM annotation_history WHERE annotation_id='b'"
    ).fetchone() == (payload, "removed")
    conn.close()


def test_invalid_metadata_is_atomic():
    conn = ledger()
    for statement in (
        "UPDATE annotations SET metadata='not json'",
        "INSERT INTO annotations(annotation_id,target_cell_id,target_chunk_id,note,metadata) "
        "VALUES ('bad','cell','bad-entry','bad note','not json')",
    ):
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(statement)
        assert conn.execute("SELECT count(*) FROM annotation_revisions").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM _raw_chunks").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM chunks_fts").fetchone() == (1,)
        assert conn.execute("SELECT metadata,current_revision FROM annotations").fetchone() == (None, 1)
    conn.close()


def test_metadata_only_edit_does_not_retokenize():
    conn = ledger()
    conn.executescript(
        "CREATE TABLE content_updates(n INTEGER);"
        "CREATE TRIGGER observe_content_update AFTER UPDATE OF content ON _raw_chunks "
        "BEGIN INSERT INTO content_updates VALUES (1); END;"
    )
    conn.execute('UPDATE annotations SET metadata=\'{"schema":"test-v1"}\'')
    assert conn.execute("SELECT count(*) FROM content_updates").fetchone() == (0,)
    assert conn.execute("SELECT count(*) FROM chunks_fts").fetchone() == (1,)
    conn.close()


def test_v5_upgrade_preserves_existing_rows_and_history():
    conn = ledger()
    conn.execute("UPDATE annotations SET note='revised note'")
    before = conn.execute("SELECT * FROM annotation_history ORDER BY revision").fetchall()
    # Reproduce v5's physical tables, preserving existing rows and revisions.
    for name in ("annotations_insert", "annotations_update", "annotations_delete"):
        conn.execute(f"DROP TRIGGER {name}")
    conn.execute("DROP VIEW annotation_history")
    conn.execute("DROP VIEW IF EXISTS ledger_notes")
    conn.execute("DROP VIEW IF EXISTS ledger_entries")
    conn.execute("DROP VIEW annotations")
    for table in ("_types_annotation", "annotation_revisions"):
        conn.execute(f"ALTER TABLE {table} DROP COLUMN metadata")
    conn.execute("UPDATE _meta SET value='5' WHERE key='ledger_schema_version'")
    conn.commit()
    assert ensure_schema(conn) is True
    assert ensure_schema(conn) is False
    assert conn.execute("SELECT * FROM annotation_history ORDER BY revision").fetchall() == before
    assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    conn.close()
