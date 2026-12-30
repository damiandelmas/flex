"""
Regression tests for flex/manage/dedupe_edges.py and flex/compile/edges_schema.py.

Covers edge-table uniqueness:
  - a zero-dupe cell must still come out of dedupe with the unique index in
    place (a cell with no *current* duplicates is not "safe without one" —
    it's one re-ingest away from duplicating again)
  - the _edges_delegations fork-fact guard must actually protect the
    original table on drift (pre-commit check + real rollback), not just
    log a problem after the swap is already committed
  - the rebuilt _edges_source keeps its source_type DEFAULT clause
  - NULL-safe delegations dedupe is lossless for fork rows
"""

import os
import sqlite3
import tempfile

import pytest

from flex.manage.dedupe_edges import dedupe_cell, dedupe_edges_delegations


@pytest.fixture
def tmp_db():
    path = tempfile.mktemp(suffix=".db")
    yield path
    if os.path.exists(path):
        os.remove(path)


def test_zero_dupe_cell_still_gets_indexed_and_protected(tmp_db):
    """A cell with zero current duplicates must still leave dedupe_cell()
    with the unique index installed — otherwise it's certified 'ok' while
    actually unprotected, and the next re-ingest starts duplicating."""
    conn = sqlite3.connect(tmp_db)
    conn.executescript("""
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            source_type TEXT DEFAULT 'x',
            position INTEGER
        );
        CREATE INDEX idx_es_chunk ON _edges_source(chunk_id);
        CREATE INDEX idx_es_source ON _edges_source(source_id);
    """)
    conn.execute("INSERT INTO _edges_source VALUES ('c1','s1','x',0)")
    conn.execute("INSERT INTO _edges_source VALUES ('c2','s1','x',1)")
    conn.commit()
    conn.close()

    from pathlib import Path
    result = dedupe_cell("zero_dupe_test", Path(tmp_db))
    assert result["_edges_source"]["status"] == "indexed"

    conn = sqlite3.connect(tmp_db)
    has_index = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_es_unique'"
    ).fetchone()
    assert has_index, "zero-dupe cell must still get the unique index"

    before = conn.execute("SELECT COUNT(*) FROM _edges_source").fetchone()[0]
    conn.execute("INSERT OR IGNORE INTO _edges_source VALUES ('c1','s1','x',0)")
    after = conn.execute("SELECT COUNT(*) FROM _edges_source").fetchone()[0]
    assert before == after, "duplicate insert must be ignored once indexed"
    conn.close()


def test_default_source_type_preserved_through_rebuild(tmp_db):
    """The rebuilt (dupe-removal) path must keep the source_type DEFAULT
    clause, not just the row values — future inserts that omit source_type
    still need the right default."""
    conn = sqlite3.connect(tmp_db)
    conn.executescript("""
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            source_type TEXT DEFAULT 'claude-ai',
            position INTEGER
        );
        CREATE INDEX idx_es_chunk ON _edges_source(chunk_id);
        CREATE INDEX idx_es_source ON _edges_source(source_id);
    """)
    conn.execute("INSERT INTO _edges_source VALUES ('c1','s1','claude-ai',0)")
    conn.execute("INSERT INTO _edges_source VALUES ('c1','s1','claude-ai',0)")  # dupe
    conn.commit()
    conn.close()

    from pathlib import Path
    result = dedupe_cell("default_preserve_test", Path(tmp_db))
    assert result["_edges_source"]["status"] == "deduped"

    conn = sqlite3.connect(tmp_db)
    sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='_edges_source'"
    ).fetchone()[0]
    assert "DEFAULT 'claude-ai'" in sql

    conn.execute("INSERT INTO _edges_source (chunk_id, source_id, position) VALUES ('c2','s2',0)")
    value = conn.execute("SELECT source_type FROM _edges_source WHERE chunk_id='c2'").fetchone()[0]
    assert value == "claude-ai"
    conn.close()


def test_fork_fact_drift_rolls_back_and_protects_original(tmp_db, monkeypatch):
    """The fork-fact count is checked on the staged clean table BEFORE
    swap/commit. Simulate a drift (via a Connection subclass that lies
    about the staged count) and confirm the original table is untouched
    and no half-built staging table leaks."""

    class FakeDriftConnection(sqlite3.Connection):
        def execute(self, sql, *a, **kw):
            if "_edges_delegations_new WHERE chunk_id IS NULL" in sql:
                class FakeCursor:
                    def fetchone(self_inner):
                        return (9999,)
                return FakeCursor()
            return super().execute(sql, *a, **kw)

    conn = sqlite3.connect(tmp_db)
    conn.executescript("""
        CREATE TABLE _edges_delegations (
            id INTEGER PRIMARY KEY, chunk_id TEXT, child_session_id TEXT,
            agent_type TEXT, created_at INTEGER, parent_source_id TEXT
        );
    """)
    conn.execute(
        "INSERT INTO _edges_delegations (chunk_id, child_session_id, agent_type, created_at, parent_source_id) "
        "VALUES (NULL,'child1','fork',100,'parent1')"
    )
    conn.execute(
        "INSERT INTO _edges_delegations (chunk_id, child_session_id, agent_type, created_at, parent_source_id) "
        "VALUES (NULL,'child1','fork',100,'parent1')"
    )
    conn.commit()
    conn.close()

    conn = sqlite3.connect(tmp_db, factory=FakeDriftConnection)
    before_rows = conn.execute("SELECT * FROM _edges_delegations ORDER BY id").fetchall()

    result = dedupe_edges_delegations(conn)
    assert result["status"] == "error"
    assert "fork-fact" in result["reason"]

    after_rows = conn.execute("SELECT * FROM _edges_delegations ORDER BY id").fetchall()
    assert before_rows == after_rows, "original table must be untouched after rollback"

    leaked = conn.execute(
        "SELECT name FROM sqlite_master WHERE name='_edges_delegations_new'"
    ).fetchone()
    assert leaked is None, "staging table must not survive a rolled-back transaction"
    conn.close()


def test_null_safe_delegations_dedupe_preserves_fork_facts(tmp_db):
    """Real (non-adversarial) dedupe of duplicated NULL-chunk_id fork rows:
    row count collapses, but every distinct (parent, child) fork fact
    survives — dedup is lossless."""
    conn = sqlite3.connect(tmp_db)
    conn.executescript("""
        CREATE TABLE _edges_delegations (
            id INTEGER PRIMARY KEY, chunk_id TEXT, child_session_id TEXT,
            agent_type TEXT, created_at INTEGER, parent_source_id TEXT
        );
    """)
    # 3 exact duplicates of the same fork fact + 1 distinct fork fact
    for _ in range(3):
        conn.execute(
            "INSERT INTO _edges_delegations (chunk_id, child_session_id, agent_type, created_at, parent_source_id) "
            "VALUES (NULL,'child1','fork',100,'parent1')"
        )
    conn.execute(
        "INSERT INTO _edges_delegations (chunk_id, child_session_id, agent_type, created_at, parent_source_id) "
        "VALUES (NULL,'child2','fork',200,'parent1')"
    )
    conn.commit()

    result = dedupe_edges_delegations(conn)
    assert result["status"] == "deduped"
    assert result["after"] == 2
    assert result["fork_facts"] == 2

    remaining = conn.execute("SELECT COUNT(*) FROM _edges_delegations").fetchone()[0]
    assert remaining == 2

    # NULL-safe index must now reject a re-duplicate insert
    conn.execute(
        "INSERT OR IGNORE INTO _edges_delegations (chunk_id, child_session_id, agent_type, created_at, parent_source_id) "
        "VALUES (NULL,'child1','fork',100,'parent1')"
    )
    assert conn.execute("SELECT COUNT(*) FROM _edges_delegations").fetchone()[0] == 2
    conn.close()
