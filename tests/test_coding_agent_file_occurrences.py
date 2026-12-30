import sqlite3
from pathlib import Path

from tests.through_flexsql import run_preset


def _db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE _coding_agent_source_visibility (source_id TEXT PRIMARY KEY, visible INTEGER);
        INSERT INTO _coding_agent_source_visibility VALUES ('session-1', 1);
        CREATE TABLE _presets (
            name TEXT PRIMARY KEY,
            description TEXT,
            params TEXT DEFAULT '',
            sql TEXT
        );
        CREATE TABLE messages (
            id TEXT PRIMARY KEY,
            content TEXT,
            timestamp INTEGER,
            created_at TEXT,
            session_id TEXT,
            position INTEGER,
            tool_name TEXT,
            target_file TEXT,
            success INTEGER,
            cwd TEXT,
            type TEXT,
            file_body TEXT
        );
        CREATE TABLE _enrich_observations (
            chunk_id TEXT PRIMARY KEY,
            session_id TEXT,
            position INTEGER,
            timestamp INTEGER,
            tool_name TEXT,
            target_file TEXT,
            normalized_path TEXT,
            path_basename TEXT,
            file_uuid TEXT,
            operation_type TEXT,
            cwd TEXT,
            message_type TEXT
        );
        CREATE TABLE _edges_soft_ops (
            id INTEGER PRIMARY KEY,
            chunk_id TEXT,
            file_path TEXT,
            file_uuid TEXT,
            inferred_op TEXT,
            confidence TEXT
        );
        """
    )
    root = Path(__file__).resolve().parents[1]
    from flex.retrieve.presets import install_presets

    install_presets(
        conn, root / "flex" / "modules" / "claude_code" / "stock" / "presets"
    )
    return conn


def _message(conn, chunk_id, position, tool_name, target_file=None):
    conn.execute(
        """
        INSERT INTO messages
        (id,content,timestamp,created_at,session_id,position,tool_name,
         target_file,success,cwd,type,file_body)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            chunk_id,
            "Bash: sed -n '1p' docs/one.md && tail -1 docs/two.md",
            100 + position,
            "2026-07-27 12:00:00",
            "session-1",
            position,
            tool_name,
            target_file,
            1,
            "/repo",
            "tool_call",
            "command output",
        ),
    )


def test_both_soft_paths_from_one_chunk_are_independently_queryable():
    from flex.retrieve.presets import PresetLoader

    conn = _db()
    _message(conn, "session-1_1", 1, "exec")
    # The one-row enrichment projection historically retained only the first
    # path. Both occurrence edges must remain queryable through the presets.
    conn.execute(
        "INSERT INTO _enrich_observations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "session-1_1", "session-1", 1, 101, "exec", None,
            "/repo/docs/one.md", "one.md", None,
            "observation", "/repo", "tool_call",
        ),
    )
    conn.executemany(
        """
        INSERT INTO _edges_soft_ops
        (chunk_id,file_path,file_uuid,inferred_op,confidence)
        VALUES (?,?,?,?,?)
        """,
        [
            ("session-1_1", "/repo/docs/one.md", None, "read", "high"),
            ("session-1_1", "/repo/docs/two.md", None, "read", "high"),
        ],
    )

    loader = PresetLoader(conn)
    first = run_preset(conn, "observed-file", {"path": "one.md"})
    second = run_preset(conn, "observed-file", {"path": "two.md"})

    assert len(first) == len(second) == 1
    assert first[0]["id"] == second[0]["id"] == "session-1_1"
    assert first[0]["normalized_path"] == "/repo/docs/one.md"
    assert second[0]["normalized_path"] == "/repo/docs/two.md"
    for row in (first[0], second[0]):
        assert row["target_file"] is None
        assert row["evidence_basis"] == "soft_op"
        assert row["confidence"] == "high"
        assert row["inferred_op"] == "read"

    history = run_preset(conn, "file-history", {"path": "two.md"})
    blocks = {block["query"]: block["results"] for block in history}
    assert blocks["summary"][0]["observations"] == 1
    assert blocks["summary"][0]["stdout_observations"] == 1
    assert blocks["timeline"][0]["normalized_path"] == "/repo/docs/two.md"
    assert blocks["timeline"][0]["evidence_basis"] == "soft_op"


def test_direct_target_and_file_identity_remain_visible_without_soft_duplicates():
    from flex.retrieve.presets import PresetLoader

    conn = _db()
    _message(conn, "session-1_2", 2, "Read", "/repo/direct.md")
    conn.execute(
        "INSERT INTO _enrich_observations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "session-1_2", "session-1", 2, 102, "Read", "/repo/direct.md",
            "/repo/direct.md", "direct.md", "file-direct", "read", "/repo",
            "tool_call",
        ),
    )
    # Even if a detector reports the same path, captured evidence wins and the
    # preset returns one direct occurrence rather than a second inferred row.
    conn.execute(
        """
        INSERT INTO _edges_soft_ops
        (chunk_id,file_path,file_uuid,inferred_op,confidence)
        VALUES (?,?,?,?,?)
        """,
        ("session-1_2", "/repo/direct.md", None, "read", "medium"),
    )

    _message(conn, "session-1_3", 3, None)
    conn.execute(
        "INSERT INTO _enrich_observations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "session-1_3", "session-1", 3, 103, None, None, None, None,
            "file-identity-only", "observation", "/repo", "tool_call",
        ),
    )

    loader = PresetLoader(conn)
    direct = run_preset(conn, "observed-file", {"path": "direct.md"})
    identity = run_preset(
        conn, "observed-file", {"path": "file-identity-only"}
    )

    assert len(direct) == 1
    assert direct[0]["evidence_basis"] == "direct_target"
    assert direct[0]["confidence"] == "captured"
    assert direct[0]["inferred_op"] is None
    assert direct[0]["target_file"] == "/repo/direct.md"
    assert len(identity) == 1
    assert identity[0]["evidence_basis"] == "file_identity"
    assert identity[0]["file_uuid"] == "file-identity-only"

    history = run_preset(conn, "file-history", {"path": "direct.md"})
    blocks = {block["query"]: block["results"] for block in history}
    assert blocks["summary"][0]["observations"] == 1
    assert blocks["summary"][0]["reads"] == 1
    assert len(blocks["timeline"]) == 1
    assert blocks["timeline"][0]["evidence_basis"] == "direct_target"
