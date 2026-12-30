"""The daily job works things out first and stores them after, so a new message
never waits while git runs or a session is summed up."""
import sqlite3

import numpy as np
import pytest

from flex.modules.claude_code.manage import enrich_repo_project as project
from flex.modules.claude_code.manage import enrich_summary as summary
from flex.modules.claude_code.manage import rebuild_all


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, project TEXT, git_root TEXT, primary_cwd TEXT, message_count INT);
        CREATE TABLE _edges_source (chunk_id TEXT, source_id TEXT, position INT);
        CREATE TABLE _edges_tool_ops (chunk_id TEXT, tool_name TEXT, target_file TEXT);
        CREATE TABLE _edges_repo_identity (chunk_id TEXT, repo_root TEXT);
        CREATE TABLE _edges_delegations (chunk_id TEXT, child_session_id TEXT, parent_source_id TEXT);
        CREATE TABLE _enrich_repo_identity (repo_root TEXT, repo_path TEXT, project TEXT, git_remote TEXT);
        CREATE TABLE _ops (id INTEGER PRIMARY KEY, operation TEXT, target TEXT, sql TEXT, params TEXT, rows_affected INT, source TEXT, timestamp INT);
        INSERT INTO _raw_sources VALUES ('hash', 'old', NULL, NULL, 9), ('folder', NULL, NULL, '/repo/a', 9), ('nogit', NULL, NULL, '/plain/x', 2),
            ('files', NULL, NULL, NULL, 9), ('renamed', 'dir', '/repo/named', '/repo/named', 9), ('agent', NULL, NULL, NULL, 9);
        INSERT INTO _enrich_repo_identity VALUES ('r1', '/repo/one', 'one', ''), ('r2', '/repo/two', 'two', ''), ('r3', '/repo/named', 'named', '');
        INSERT INTO _edges_source VALUES ('h1', 'hash', 1), ('h2', 'hash', 2), ('h3', 'hash', 3), ('f1', 'files', 1);
        INSERT INTO _edges_repo_identity VALUES ('h1', 'r1'), ('h2', 'r2'), ('h3', 'r2');
        INSERT INTO _edges_tool_ops VALUES ('f1', 'Edit', '/repo/b/x.py');
        INSERT INTO _edges_delegations VALUES ('folder_3', 'agent', 'folder');
    """)
    return conn


def test_projects_are_found_with_no_lock_held(db, monkeypatch):
    asked = []

    def root(path):
        assert not db.in_transaction, "git ran while the write lock was held"
        asked.append(path)
        return "/repo/" + path.split("/")[2] if path.startswith("/repo/") else None

    monkeypatch.setattr(project, "_git_root_from_path", root)
    steps = [lambda: project.backfill_from_soma_hash(db), lambda: project.backfill_from_primary_cwd(db, {"/repo/a": "A"}),
             lambda: project.backfill_from_target_files(db, {"/repo/b": "B"}), lambda: project.upgrade_from_git_root(db),
             lambda: project.backfill_from_delegations(db)]
    assert [s() for s in steps] == [1, 2, 1, 1, 1]
    assert asked and not db.in_transaction
    got = {r[0]: (r[1], r[2]) for r in db.execute("SELECT source_id, project, git_root FROM _raw_sources")}
    assert got["hash"] == ("two", "/repo/two") and got["folder"] == ("A", "/repo/a") and got["files"] == ("B", "/repo/b")
    assert got["renamed"] == ("named", "/repo/named") and got["agent"] == ("A", "/repo/a") and got["nogit"][1] is None
    assert [s() for s in steps] == [0, 0, 0, 0, 0]


def test_a_session_is_summed_up_with_no_lock_held(db, monkeypatch):
    chunk = {"content": "x", "embedding": np.ones(4), "tool_name": None, "target_file": None, "id": "c", "message_number": 1}
    monkeypatch.setattr(summary, "session_filter_sql", lambda: "SELECT source_id FROM _raw_sources")
    monkeypatch.setattr(summary, "COMMIT_INTERVAL", 2)
    monkeypatch.setattr(summary, "_session_batches", lambda conn, ids, page_rows: [ids[:3], ids[3:]])
    monkeypatch.setattr(summary, "_fetch_session_chunks", lambda conn, batch: {s: [chunk] for s in batch})

    def made(chunks):
        assert not db.in_transaction, "a summary was made while the write lock was held"
        return "said"

    monkeypatch.setattr(summary, "build_short_fingerprint", made)
    assert summary.run(db) == 6
    assert db.execute("SELECT count(*) FROM _enrich_session_summary WHERE fingerprint_index = 'said'").fetchone()[0] == 6


def test_loading_sessions_leaves_no_transaction_open():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""CREATE TABLE _edges_source (chunk_id TEXT, source_id TEXT, position INT);
        CREATE TABLE _raw_chunks (id TEXT, content TEXT, embedding BLOB); CREATE TABLE _edges_tool_ops (chunk_id TEXT, tool_name TEXT, target_file TEXT);
        INSERT INTO _edges_source VALUES ('c', 's', 1); INSERT INTO _raw_chunks VALUES ('c', 'x', zeroblob(16));""")
    for batch in summary._session_batches(conn, ["s", "t"]):
        assert not conn.in_transaction
        assert list(summary._fetch_session_chunks(conn, batch)) == ["s"]
        assert not conn.in_transaction


def test_short_sessions_are_marked_by_what_changed(db):
    db.execute("CREATE TABLE _types_source_warmup (source_id TEXT PRIMARY KEY, is_warmup_only INTEGER DEFAULT 0)")
    db.executemany("INSERT INTO _types_source_warmup VALUES (?, ?)", [("hash", 1), ("nogit", 0)])
    rebuild_all.rebuild_warmup_types(db)
    assert [tuple(r) for r in db.execute("SELECT * FROM _types_source_warmup")] == [("nogit", 1)]


def test_marking_sessions_visible_writes_only_what_changed(tmp_path, monkeypatch, set_setting):
    from flex.modules.claude_code import source_visibility as seen

    monkeypatch.setenv("HOME", str(tmp_path))
    conn = sqlite3.connect(":memory:")
    conn.executescript("""CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, primary_cwd TEXT); CREATE TABLE _meta (key TEXT, value TEXT);
        INSERT INTO _raw_sources VALUES ('a', '/work'), ('b', '/hidden/x');""")
    assert seen.refresh_source_visibility(conn) == 2
    conn.commit()
    before = conn.total_changes
    assert seen.refresh_source_visibility(conn) == 2
    assert conn.total_changes == before and not conn.in_transaction
    set_setting("exclude_session_roots", ["/hidden"])
    seen.refresh_source_visibility(conn)
    assert dict(conn.execute("SELECT source_id, visible FROM _coding_agent_source_visibility")) == {"a": 1, "b": 0}
