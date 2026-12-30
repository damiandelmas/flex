"""Message ranges extend the existing Ledger annotation contract."""
import sqlite3
import uuid

import pytest

from flex.modules.extension.ledger.install import ensure_schema
from flex.modules.extension.ledger.sql import ANNOTATION_NAMESPACE, annotation_id


def database():
    db = sqlite3.connect(":memory:")
    db.execute("PRAGMA foreign_keys=ON")
    ensure_schema(db)
    return db


def add(db, start, end=None, note="summary"):
    identity = annotation_id("cell", start, end)
    db.execute("INSERT INTO annotations(annotation_id,target_cell_id,target_chunk_id,target_end_chunk_id,note) VALUES(?,?,?,?,?)", (identity, "cell", start, end, note))
    return identity


def test_single_and_overlapping_ranges_coexist():
    db = database()
    ids = [add(db, "m2"), add(db, "m2", "m10"), add(db, "m2", "m50"), add(db, "m20", "m50")]
    assert len(set(ids)) == 4
    assert ids[0] == str(uuid.uuid5(ANNOTATION_NAMESPACE, "cell:m2"))
    for end in (None, "m10", "m50"):
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO annotations(annotation_id,target_cell_id,target_chunk_id,target_end_chunk_id,note) VALUES(?,?,?,?,?)", (str(uuid.uuid4()), "cell", "m2", end, "duplicate"))
    assert db.execute("SELECT COUNT(*) FROM annotations").fetchone()[0] == 4
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 4
    assert db.execute("SELECT COUNT(*) FROM chunks_fts").fetchone()[0] == 4


def test_range_revisions_and_deletion_preserve_endpoints():
    db = database()
    identity = add(db, "m2", "m10")
    db.execute("UPDATE annotations SET note='revised' WHERE annotation_id=?", (identity,))
    db.execute("UPDATE annotations SET metadata='{\"schema\":\"self-v1\"}' WHERE annotation_id=?", (identity,))
    db.execute("DELETE FROM annotations WHERE annotation_id=?", (identity,))
    assert db.execute("SELECT revision,target_chunk_id,target_end_chunk_id,operation FROM annotation_history ORDER BY revision").fetchall() == [(1,"m2","m10","superseded"),(2,"m2","m10","superseded"),(3,"m2","m10","removed")]
    assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_identity_only_updates_are_rejected():
    db = database()
    identity = add(db, "m2", "m10")
    for assignment in ["annotation_id='different'", "target_cell_id='different'", "target_chunk_id='m3'", "target_end_chunk_id='m11'"]:
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute(f"UPDATE annotations SET {assignment} WHERE annotation_id=?", (identity,))
    assert db.execute("SELECT current_revision FROM annotations").fetchone()[0] == 1


def test_empty_and_same_message_endpoints_are_rejected():
    db = database()
    for end in ("", "m2"):
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO annotations(annotation_id,target_cell_id,target_chunk_id,target_end_chunk_id,note) VALUES('bad','cell','m2',?,'bad')", (end,))
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 0


def test_v6_upgrade_preserves_all_existing_fields_and_is_idempotent():
    db = database()
    identity = add(db, "m2", note="original")
    db.execute("UPDATE annotations SET note='updated',metadata='{\"schema\":\"self-v1\"}' WHERE annotation_id=?", (identity,))
    before = db.execute("SELECT * FROM annotation_history ORDER BY revision").fetchall()
    for name in ["annotations_insert", "annotations_update", "annotations_delete"]:
        db.execute(f"DROP TRIGGER {name}")
    db.execute("DROP VIEW annotation_history")
    db.execute("DROP VIEW IF EXISTS ledger_notes")
    db.execute("DROP VIEW IF EXISTS ledger_entries")
    db.execute("DROP VIEW annotations")
    db.executescript("CREATE TABLE old_edges(chunk_id TEXT PRIMARY KEY REFERENCES _raw_chunks(id),target_cell_id TEXT NOT NULL,target_chunk_id TEXT NOT NULL,UNIQUE(target_cell_id,target_chunk_id)); INSERT INTO old_edges SELECT chunk_id,target_cell_id,target_chunk_id FROM _edges_annotation_target; DROP TABLE _edges_annotation_target; ALTER TABLE old_edges RENAME TO _edges_annotation_target;")
    db.execute("ALTER TABLE annotation_revisions DROP COLUMN target_end_chunk_id")
    db.execute("UPDATE _meta SET value='6' WHERE key='ledger_schema_version'")
    db.commit()
    assert ensure_schema(db) is True
    assert ensure_schema(db) is False
    assert db.execute("SELECT * FROM annotation_history ORDER BY revision").fetchall() == before
    assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    assert db.execute("PRAGMA foreign_key_check").fetchall() == []
    add(db, "m2", "m10")


def test_unregistered_target_cell_is_refused():
    db = sqlite3.connect(":memory:")
    ensure_schema(db)
    with pytest.raises(sqlite3.IntegrityError, match="not a registered database id"):
        db.execute("INSERT INTO annotations(target_cell_id,target_chunk_id,note) VALUES('ce1l','m1','typed id')")
    db.execute("INSERT INTO annotations(target_cell_id,target_chunk_id,note) VALUES('cell','m1','copied id')")
    assert db.execute("SELECT count(*) FROM annotations").fetchone()[0] == 1


def test_entries_read_as_an_index_with_descriptions():
    db = database()
    db.execute("INSERT INTO annotations(target_cell_id,target_chunk_id,note) VALUES('cell','m1','A landmark note of two sentences. It is its own description.')")
    db.execute("INSERT INTO annotations(target_cell_id,target_chunk_id,target_end_chunk_id,note) VALUES('cell','m2','m5',?)",
               ("Overview: The short overview.\n\nThe full account follows here.",))
    db.execute("INSERT INTO annotations(target_cell_id,target_chunk_id,target_end_chunk_id,note) VALUES('cell','m6','m9',?)",
               ("## Overview\nA section overview.\n\n## Account\nDetail.",))
    db.execute("INSERT INTO annotations(target_cell_id,target_chunk_id,target_end_chunk_id,note) VALUES('cell','m10','m12',?)",
               ("No overview here, first paragraph.\n\nSecond paragraph.",))
    rows = dict(db.execute("SELECT target_chunk_id, kind || '|' || description FROM ledger_entries").fetchall())
    assert rows == {
        "m1": "landmark|A landmark note of two sentences. It is its own description.",
        "m2": "summary|The short overview.",
        "m6": "summary|A section overview.",
        "m10": "summary|No overview here, first paragraph.",
    }
