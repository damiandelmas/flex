import json
import sqlite3
from pathlib import Path

import numpy as np
import pytest

from flex.modules.claude_code.source_visibility import (
    VISIBILITY_TABLE,
    refresh_source_visibility,
    source_visibility_is_current,
)
from flex.modules.claude_code.compile.worker import ensure_source_exists
from flex.views import regenerate_views
from tests.through_flexsql import ask


ROOT = Path(__file__).resolve().parents[1]
VIEWS_DIR = ROOT / "flex" / "modules" / "claude_code" / "stock" / "views"


def _blob(values):
    vec = np.zeros(128, dtype=np.float32)
    vec[: len(values)] = values
    return vec.tobytes()


@pytest.fixture(autouse=True)
def _keepers_are_hidden(tmp_path, set_setting):
    set_setting("exclude_session_roots", [str(tmp_path / "keeper-hidden")])


def _db(tmp_path):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE _raw_chunks (
            id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
        );
        CREATE TABLE _raw_sources (
            source_id TEXT PRIMARY KEY, source TEXT, project TEXT, title TEXT,
            summary TEXT, file_date TEXT, start_time INTEGER, end_time INTEGER,
            duration_minutes INTEGER, message_count INTEGER, episode_count INTEGER,
            primary_cwd TEXT, model TEXT, embedding BLOB, git_root TEXT,
            fork_count INTEGER DEFAULT 0
        );
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL, source_id TEXT NOT NULL,
            source_type TEXT DEFAULT 'codex', position INTEGER
        );
        CREATE TABLE _edges_tool_ops (
            chunk_id TEXT PRIMARY KEY, tool_name TEXT, target_file TEXT,
            success INTEGER, cwd TEXT, git_branch TEXT
        );
        CREATE TABLE _types_message (
            chunk_id TEXT PRIMARY KEY, type TEXT, role TEXT, chunk_number INTEGER,
            parent_uuid TEXT, is_sidechain INTEGER, entry_uuid TEXT,
            branch_id INTEGER DEFAULT 0
        );
        CREATE TABLE _enrich_chunk_rollup (
            chunk_id TEXT PRIMARY KEY, file_uuids TEXT, child_session_id TEXT,
            agent_type TEXT, type TEXT, ext TEXT
        );
        CREATE TABLE _types_file_body (
            chunk_id TEXT PRIMARY KEY, target_file TEXT NOT NULL,
            title TEXT, position INTEGER
        );
        CREATE TABLE _enrich_observations (
            chunk_id TEXT PRIMARY KEY, session_id TEXT, position INTEGER,
            timestamp INTEGER, tool_name TEXT, target_file TEXT,
            normalized_path TEXT, path_basename TEXT, operation_type TEXT,
            file_uuid TEXT
        );
        CREATE TABLE _enrich_repo_identity (
            repo_root TEXT PRIMARY KEY, repo_path TEXT, project TEXT, git_remote TEXT
        );
        CREATE TABLE _types_source_warmup (
            source_id TEXT PRIMARY KEY, is_warmup_only INTEGER DEFAULT 0
        );
        CREATE TABLE _enrich_session_summary (
            source_id TEXT PRIMARY KEY, fingerprint_index TEXT
        );
        CREATE TABLE _enrich_source_graph (
            source_id TEXT PRIMARY KEY, centrality REAL,
            is_hub INTEGER DEFAULT 0, is_bridge INTEGER DEFAULT 0,
            community_id INTEGER, community_label TEXT
        );
        CREATE TABLE _edges_repo_identity (chunk_id TEXT, repo_root TEXT);
        CREATE TABLE _edges_soft_ops (
            id INTEGER PRIMARY KEY, chunk_id TEXT, file_path TEXT,
            file_uuid TEXT, inferred_op TEXT, confidence TEXT
        );
        CREATE TABLE _raw_content (
            hash TEXT PRIMARY KEY, content TEXT NOT NULL, tool_name TEXT,
            byte_length INTEGER, first_seen INTEGER
        );
        CREATE TABLE _edges_raw_content (
            chunk_id TEXT NOT NULL, content_hash TEXT NOT NULL,
            ordinal INTEGER, role TEXT,
            PRIMARY KEY (chunk_id, content_hash)
        );
        CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE _types_codex_source (
            session_id TEXT PRIMARY KEY, source_kind TEXT, codex_home TEXT,
            sessions_dir TEXT, state_db TEXT, rollout_path TEXT
        );
        CREATE VIRTUAL TABLE chunks_fts USING fts5(
            content, content='_raw_chunks', content_rowid='rowid'
        );
        """
    )
    visible_root = tmp_path / "visible"
    hidden_root = tmp_path / "keeper-hidden"
    visible_root.mkdir()
    hidden_root.mkdir()
    for source_id, root, title in (
        ("visible-session", visible_root, "visible title"),
        ("hidden-session", hidden_root, "hidden title"),
    ):
        conn.execute(
            "INSERT INTO _raw_sources "
            "(source_id, source, project, title, start_time, end_time, "
            "duration_minutes, message_count, episode_count, primary_cwd, git_root) "
            "VALUES (?, ?, 'proj', ?, 1800000000, 1800000060, 1, 1, 1, ?, ?)",
            (source_id, f"codex:{source_id}", title, str(root), str(root)),
        )
        conn.execute(
            "INSERT INTO _types_codex_source "
            "(session_id, source_kind, codex_home, sessions_dir, rollout_path) "
            "VALUES (?, 'rollout', ?, ?, ?)",
            (
                source_id,
                str(tmp_path / "provider-home"),
                str(tmp_path / "provider-home" / "sessions"),
                str(tmp_path / "provider-home" / "sessions" / f"{source_id}.jsonl"),
            ),
        )

    rows = [
        ("visible-chunk", "ordinary visible needle", _blob([0.0, 1.0]), "visible-session"),
        ("hidden-chunk", "strong hidden needle", _blob([1.0, 0.0]), "hidden-session"),
    ]
    for pos, (chunk_id, content, embedding, source_id) in enumerate(rows, 1):
        conn.execute(
            "INSERT INTO _raw_chunks VALUES (?, ?, ?, ?)",
            (chunk_id, content, embedding, 1800000000 + pos),
        )
        conn.execute(
            "INSERT INTO _edges_source VALUES (?, ?, 'codex', ?)",
            (chunk_id, source_id, pos),
        )
        conn.execute(
            "INSERT INTO _types_message VALUES (?, 'assistant', 'assistant', ?, NULL, 0, NULL, 0)",
            (chunk_id, pos),
        )
        conn.execute(
            "INSERT INTO _enrich_chunk_rollup VALUES (?, NULL, NULL, NULL, 'assistant', NULL)",
            (chunk_id,),
        )
    conn.execute("INSERT INTO chunks_fts(chunks_fts) VALUES('rebuild')")
    refresh_source_visibility(conn)
    return conn


def test_source_visibility_backfill_records_reason_basis_generation(tmp_path):
    conn = _db(tmp_path)
    row = conn.execute(
        f"SELECT visible, reason, basis, generation FROM {VISIBILITY_TABLE} "
        "WHERE source_id='hidden-session'"
    ).fetchone()
    assert row["visible"] == 0
    assert "excluded session root" in row["reason"]
    assert row["basis"] == "config:excluded_session_roots"
    assert row["generation"] > 0


def test_bare_keyword_hides_strong_hidden_fts_but_raw_tables_recover(tmp_path):
    conn = _db(tmp_path)
    assert ask(conn, "SELECT id FROM keyword('hidden needle') k ORDER BY score DESC") == [{"id": "visible-chunk"}]

    raw = conn.execute(
        "SELECT c.id FROM chunks_fts f JOIN _raw_chunks c ON f.rowid=c.rowid "
        "WHERE chunks_fts MATCH 'hidden'"
    ).fetchall()
    assert [row[0] for row in raw] == ["hidden-chunk"]


def test_chunk_with_visible_and_hidden_source_edges_is_hidden(tmp_path):
    conn = _db(tmp_path)
    conn.execute(
        "INSERT INTO _edges_source VALUES "
        "('hidden-chunk', 'visible-session', 'codex', 9)"
    )
    assert ask(conn, "SELECT id FROM keyword('hidden') k") == []


def test_vec_ops_hides_strong_hidden_vector_and_intersects_scope(tmp_path):
    conn = _db(tmp_path)

    assert ask(conn, "SELECT id FROM vec_ops('centroid:visible-chunk pool:5') v") == [{"id": "visible-chunk"}]
    assert ask(conn, "SELECT id FROM vec_ops('centroid:visible-chunk pool:5', "
                     "'SELECT id FROM _raw_chunks WHERE id = ''hidden-chunk''') v") == []


def test_a_visibility_change_is_seen_by_the_next_query(tmp_path, set_setting):
    conn = _db(tmp_path)
    set_setting("exclude_session_roots", [])
    refresh_source_visibility(conn)
    assert {r["id"] for r in ask(conn, "SELECT id FROM vec_ops('centroid:visible-chunk pool:5') v")} == {"visible-chunk", "hidden-chunk"}


def test_stock_views_acp_and_repository_evidence_exclude_hidden_sources(tmp_path):
    conn = _db(tmp_path)
    conn.execute(
        """INSERT INTO _enrich_observations
           (chunk_id, session_id, position, timestamp, normalized_path,
            path_basename, operation_type)
           VALUES ('hidden-chunk','hidden-session',2,1800000002,
                   '/repo/secret.py','secret.py','read')"""
    )
    conn.execute(
        """INSERT INTO _enrich_observations
           (chunk_id, session_id, position, timestamp, normalized_path,
            path_basename, operation_type)
           VALUES ('visible-chunk','visible-session',1,1800000001,
                   '/repo/public.py','public.py','read')"""
    )
    for view in ("messages", "chunks", "sessions", "session_repository_evidence"):
        conn.executescript((VIEWS_DIR / f"{view}.sql").read_text())
    regenerate_views(conn, {"generated_chunks": "chunk", "generated_sources": "source"})

    assert conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM chunks").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM session_repository_evidence WHERE session_id='hidden-session'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM generated_chunks WHERE source_id='hidden-session'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM generated_sources WHERE source_id='hidden-session'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM acp_events WHERE source_id='hidden-session'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM acp_sessions WHERE source_id='hidden-session'"
    ).fetchone()[0] == 0


def test_new_source_is_fail_closed_until_visibility_refresh(tmp_path):
    conn = _db(tmp_path)
    for view in ("messages", "chunks", "sessions"):
        conn.executescript((VIEWS_DIR / f"{view}.sql").read_text())

    conn.execute(
        """INSERT INTO _raw_sources
           (source_id, source, project, title, message_count, episode_count,
            primary_cwd)
           VALUES ('unclassified', 'codex:unclassified', 'proj', 'new', 1, 1,
                   '/tmp/ordinary')"""
    )
    conn.execute(
        "INSERT INTO _raw_chunks VALUES ('unclassified-chunk','new source',NULL,1800000010)"
    )
    conn.execute(
        "INSERT INTO _edges_source VALUES ('unclassified-chunk','unclassified','codex',1)"
    )
    conn.execute(
        "INSERT INTO _types_message VALUES "
        "('unclassified-chunk','assistant','assistant',1,NULL,0,NULL,0)"
    )
    conn.execute(
        "INSERT INTO _enrich_chunk_rollup VALUES "
        "('unclassified-chunk',NULL,NULL,NULL,'assistant',NULL)"
    )

    assert not source_visibility_is_current(conn)
    assert conn.execute(
        "SELECT COUNT(*) FROM sessions WHERE session_id='unclassified'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM messages WHERE session_id='unclassified'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM chunks WHERE session_id='unclassified'"
    ).fetchone()[0] == 0

    refresh_source_visibility(conn)
    assert source_visibility_is_current(conn)
    assert conn.execute(
        "SELECT COUNT(*) FROM sessions WHERE session_id='unclassified'"
    ).fetchone()[0] == 1


def test_ingest_classifies_new_keeper_source_atomically(tmp_path):
    conn = _db(tmp_path)
    hidden_root = tmp_path / "keeper-hidden" / "new-run"
    hidden_root.mkdir()

    ensure_source_exists(conn, "fresh-keeper", cwd=str(hidden_root), title="worker")

    row = conn.execute(
        f"SELECT visible, basis FROM {VISIBILITY_TABLE} WHERE source_id='fresh-keeper'"
    ).fetchone()
    assert tuple(row) == (0, "config:excluded_session_roots")
