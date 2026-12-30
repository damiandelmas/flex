"""reembed_sources' legacy-dimension cleanup must never wipe a live column.

The width is measured, not read from metadata: a cell with no 'embedding_dim'
key would fall back to a module constant, so "null the wrong-dimension rows"
would match every row. The sweep would then re-embed and the next enrichment
null them again, without end.
"""
import sqlite3

import pytest

import flex.modules.claude_code.manage.rebuild_all as ra


def _cell(tmp_path, dim_meta, vec_bytes=3072, n=100):
    db = sqlite3.connect(str(tmp_path / "c.db"))
    db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, embedding BLOB, "
               "message_count INTEGER DEFAULT 10)")
    db.execute("CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, embedding BLOB)")
    db.execute("CREATE TABLE _edges_source (chunk_id TEXT, source_id TEXT)")
    db.execute("CREATE TABLE _types_message (chunk_id TEXT, type TEXT)")
    if dim_meta is not None:
        db.execute("INSERT INTO _meta (key,value) VALUES ('embedding_dim',?)", (str(dim_meta),))
    for i in range(n):
        db.execute("INSERT INTO _raw_chunks (id, embedding) VALUES (?,?)",
                   (f"c{i}", b"\x00" * vec_bytes))
    db.commit()
    return db


def _live(db):
    return db.execute(
        "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NOT NULL").fetchone()[0]


def test_absent_embedding_dim_must_not_wipe_the_column(tmp_path, capsys):
    """No 'embedding_dim' in _meta => the target width is UNKNOWN. A destructive
    migration that cannot establish its target must do nothing, not fall back to
    a module constant that has no bearing on what this cell stores."""
    db = _cell(tmp_path, dim_meta=None, vec_bytes=3072)
    assert _live(db) == 100
    ra.reembed_sources(db)
    assert _live(db) == 100, (
        "cleanup wiped a live column with no embedding_dim to compare against")
    assert "Skipping legacy-dim cleanup" in capsys.readouterr().out


def test_cleanup_refuses_when_it_would_wipe_most_of_the_column(tmp_path, capsys):
    """embedding_dim says 128 but the cell stores 768d. A legacy cleanup is meant
    to catch a residue; matching ~everything means the PREMISE is wrong. Refuse
    loudly rather than deleting the cell's vectors."""
    db = _cell(tmp_path, dim_meta=128, vec_bytes=3072)   # 3072 != 128*4
    ra.reembed_sources(db)
    assert _live(db) == 100, "a cleanup matching 100% of the column must refuse"
    assert "REFUSING legacy-dim cleanup" in capsys.readouterr().out


def test_genuine_legacy_residue_is_still_cleaned(tmp_path):
    """The guard must not disable the feature: a real minority of wrong-width
    vectors (legacy 384d MiniLM among 768d fp32) is still nulled."""
    db = _cell(tmp_path, dim_meta=768, vec_bytes=3072, n=100)
    for i in range(10):                                   # 10% legacy residue
        db.execute("UPDATE _raw_chunks SET embedding=? WHERE id=?", (b"\x00" * 1536, f"c{i}"))
    db.commit()
    ra.reembed_sources(db)
    assert _live(db) == 90, "genuine wrong-width residue must still be nulled"
    assert db.execute(
        "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL").fetchone()[0] == 10
