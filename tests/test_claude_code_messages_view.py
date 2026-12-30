import hashlib
import sqlite3
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
VIEWS_DIR = ROOT / "flex" / "modules" / "claude_code" / "stock" / "views"


def _db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE _raw_chunks (
            id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
        );
        CREATE TABLE _raw_sources (
            source_id TEXT PRIMARY KEY, source TEXT, project TEXT, title TEXT,
            message_count INTEGER
        );
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL, source_id TEXT NOT NULL,
            source_type TEXT DEFAULT 'claude-code', position INTEGER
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
        CREATE TABLE _raw_content (
            hash TEXT PRIMARY KEY, content TEXT NOT NULL, tool_name TEXT,
            byte_length INTEGER, first_seen INTEGER
        );
        CREATE TABLE _edges_raw_content (
            chunk_id TEXT NOT NULL, content_hash TEXT NOT NULL,
            ordinal INTEGER, role TEXT,
            PRIMARY KEY (chunk_id, content_hash)
        );
        CREATE TABLE _types_file_body (
            chunk_id TEXT PRIMARY KEY, target_file TEXT NOT NULL,
            title TEXT, position INTEGER
        );
        CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE _coding_agent_source_visibility (
            source_id TEXT PRIMARY KEY,
            visible INTEGER NOT NULL DEFAULT 1,
            reason TEXT,
            basis TEXT NOT NULL,
            generation INTEGER NOT NULL DEFAULT 0,
            updated_at INTEGER NOT NULL DEFAULT (strftime('%s','now'))
        );
        """
    )
    return conn


def _add_message(conn, chunk_id):
    conn.execute(
        "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?,?,NULL,?)",
        (chunk_id, f"chunk {chunk_id}", 1800000000),
    )
    conn.execute(
        "INSERT OR IGNORE INTO _raw_sources (source_id, source, project, title, message_count) "
        "VALUES ('s1', 'claude_code:s1', 'proj', 'title', 1)"
    )
    conn.execute(
        "INSERT OR IGNORE INTO _coding_agent_source_visibility "
        "(source_id, visible, basis) VALUES ('s1', 1, 'test')"
    )
    conn.execute(
        "INSERT INTO _edges_source (chunk_id, source_id, position) VALUES (?, 's1', 1)",
        (chunk_id,),
    )
    conn.execute(
        "INSERT INTO _types_message (chunk_id, type, role, chunk_number) "
        "VALUES (?, 'tool_call', 'assistant', 1)",
        (chunk_id,),
    )


def _add_content(conn, chunk_id, content, ordinal, role, tool_name="Read"):
    h = hashlib.sha256(content.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO _raw_content "
        "(hash, content, tool_name, byte_length, first_seen) VALUES (?,?,?,?,?)",
        (h, content, tool_name, len(content), 1800000000),
    )
    conn.execute(
        "INSERT INTO _edges_raw_content (chunk_id, content_hash, ordinal, role) "
        "VALUES (?,?,?,?)",
        (chunk_id, h, ordinal, role),
    )


def test_messages_file_body_prefers_output_without_hiding_legacy_null_role():
    conn = _db()
    _add_message(conn, "s1_1")
    _add_content(conn, "s1_1", '{"file_path": "/tmp/a.py"}', 0, "input")
    _add_content(conn, "s1_1", "backup body", 1, "backup", "_file_backup")
    _add_content(conn, "s1_1", "legacy body", 2, None)
    _add_content(conn, "s1_1", "stdout body", 3, "output")
    _add_content(conn, "s1_1", '{"exit_code": 0}', 4, "status", "Read_end")

    conn.executescript((VIEWS_DIR / "messages.sql").read_text())

    row = conn.execute(
        "SELECT file_body, tool_input, exit_status FROM messages WHERE id='s1_1'"
    ).fetchone()
    assert dict(row) == {
        "file_body": "stdout body",
        "tool_input": '{"file_path": "/tmp/a.py"}',
        "exit_status": '{"exit_code": 0}',
    }


def test_messages_file_body_falls_back_to_legacy_null_before_backup():
    conn = _db()
    _add_message(conn, "s1_2")
    _add_content(conn, "s1_2", "backup body", 1, "backup", "_file_backup")
    _add_content(conn, "s1_2", "legacy body", 2, None)

    conn.executescript((VIEWS_DIR / "messages.sql").read_text())

    assert conn.execute(
        "SELECT file_body FROM messages WHERE id='s1_2'"
    ).fetchone()[0] == "legacy body"


def test_messages_view_uses_stable_content_hash_tiebreaks():
    conn = _db()
    _add_message(conn, "s1_3")
    candidates = {
        "file_body": ["output b", "output a"],
        "tool_input": ['{"b": 2}', '{"a": 1}'],
        "exit_status": ['{"code": 2}', '{"code": 1}'],
    }
    for content in candidates["file_body"]:
        _add_content(conn, "s1_3", content, 7, "output")
    for content in candidates["tool_input"]:
        _add_content(conn, "s1_3", content, 1, "input")
    for content in candidates["exit_status"]:
        _add_content(conn, "s1_3", content, 9, "status", "Bash_end")

    conn.executescript((VIEWS_DIR / "messages.sql").read_text())

    row = conn.execute(
        "SELECT file_body, tool_input, exit_status FROM messages WHERE id='s1_3'"
    ).fetchone()
    assert dict(row) == {
        key: min(values, key=lambda text: hashlib.sha256(text.encode("utf-8")).hexdigest())
        for key, values in candidates.items()
    }


def test_a_backup_alone_is_no_output_and_an_unknown_body_is():
    conn = _db()
    _add_message(conn, "s1_4")
    _add_content(conn, "s1_4", "backup only body", 1, "backup", "_file_backup")
    _add_message(conn, "s1_5")
    _add_content(conn, "s1_5", "unknown role body", 1, "unexpected")

    conn.executescript((VIEWS_DIR / "messages.sql").read_text())

    rows = {
        row["id"]: row["file_body"]
        for row in conn.execute(
            "SELECT id, file_body FROM messages WHERE id IN ('s1_4', 's1_5')"
        )
    }
    assert rows == {
        "s1_4": None,
        "s1_5": "unknown role body",
    }


def test_stock_files_and_messages_views_reinstall_together():
    from flex.views import install_views

    conn = _db()
    install_views(conn, VIEWS_DIR)

    installed = {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='view'")
    }
    assert {"files", "messages"} <= installed
    stored = {
        row["name"]: row["sql"]
        for row in conn.execute("SELECT name, sql FROM _views WHERE name IN ('files','messages')")
    }
    assert stored["files"] == (VIEWS_DIR / "files.sql").read_text()
    assert stored["messages"] == (VIEWS_DIR / "messages.sql").read_text()
