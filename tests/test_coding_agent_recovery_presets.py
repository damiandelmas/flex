import sqlite3
from pathlib import Path

from tests.through_flexsql import run_preset


def _db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE _coding_agent_source_visibility (source_id TEXT PRIMARY KEY, visible INTEGER);
        INSERT INTO _coding_agent_source_visibility VALUES ('s2', 1);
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
            chunk_id TEXT PRIMARY KEY, session_id TEXT, position INTEGER,
            timestamp INTEGER, tool_name TEXT, target_file TEXT,
            normalized_path TEXT, path_basename TEXT, file_uuid TEXT,
            operation_type TEXT, cwd TEXT, message_type TEXT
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
    return conn


def _install(conn):
    from flex.retrieve.presets import install_presets

    root = Path(__file__).resolve().parents[1]
    install_presets(conn, root / "flex" / "modules" / "claude_code" / "stock" / "presets")


def test_full_climbs_from_clipped_output_to_sibling_tool_body():
    from flex.retrieve.presets import PresetLoader

    conn = _db()
    _install(conn)
    conn.execute(
        """
        INSERT INTO messages
        (id, content, timestamp, created_at, session_id, position, tool_name, target_file, success, cwd, type, file_body)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "s1_75",
            "Bash: sed -n '1,260p' /tmp/example.md",
            100,
            "2026-05-21 10:00:00",
            "s1",
            75,
            "Bash",
            None,
            1,
            "/repo",
            "tool_call",
            "Chunk ID: d57404\nWall time: 0.0\nOutput:\n# Full Body\n\nThis is the complete text.",
        ),
    )
    conn.execute(
        """
        INSERT INTO messages
        (id, content, timestamp, created_at, session_id, position, tool_name, target_file, success, cwd, type, file_body)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "s1_79",
            "Chunk ID: d57404\nWall time: 0.0\nOriginal token count: 100\nOutput:\n# Full Body",
            101,
            "2026-05-21 10:00:01",
            "s1",
            79,
            None,
            None,
            1,
            "/repo",
            "tool_call",
            None,
        ),
    )

    rows = run_preset(conn, "full", {"id": "s1_79"})

    assert rows[0]["resolved_id"] == "s1_75"
    assert rows[0]["source_column"] == "messages.file_body:sibling_chunk_marker"
    assert rows[0]["full_available"] == 1
    assert rows[0]["stripped_wrapper"] == 1
    assert rows[0]["body"].startswith("# Full Body")
    assert "complete text" in rows[0]["body"]


def test_observed_file_finds_bash_stdout_observation_without_target_file():
    from flex.retrieve.presets import PresetLoader

    conn = _db()
    _install(conn)
    conn.execute(
        """
        INSERT INTO messages
        (id, content, timestamp, created_at, session_id, position, tool_name, target_file, success, cwd, type, file_body)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "s2_10",
            "Bash: sed -n '1,120p' /tmp/observed.md",
            200,
            "2026-05-21 11:00:00",
            "s2",
            10,
            "Bash",
            None,
            1,
            "/repo",
            "tool_call",
            '{"command":"sed -n \'1,120p\' /tmp/observed.md","output":"# Observed\\nbody"}',
        ),
    )
    conn.execute(
        "INSERT INTO _enrich_observations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        ("s2_10", "s2", 10, 200, "Bash", None, "/tmp/observed.md",
         "observed.md", None, "stdout_observation", "/repo", "tool_call"),
    )

    rows = run_preset(conn, "observed-file", {"path": "observed.md"})

    assert len(rows) == 1
    assert rows[0]["observation_type"] == "stdout_observation"
    assert rows[0]["target_file"] is None
    assert rows[0]["full_body_available"] == 1
    assert rows[0]["fetch_full"] == "@full id=s2_10"


def test_file_history_combines_mutations_and_stdout_observations():
    from flex.retrieve.presets import PresetLoader

    conn = _db()
    _install(conn)
    conn.executemany(
        """
        INSERT INTO messages
        (id, content, timestamp, created_at, session_id, position, tool_name, target_file, success, cwd, type, file_body)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "s3_1",
                "Write /repo/a.md",
                100,
                "2026-05-21 09:00:00",
                "s3",
                1,
                "Write",
                "/repo/a.md",
                1,
                "/repo",
                "tool_call",
                "# A\nfirst",
            ),
            (
                "s3_2",
                "Bash: sed -n '1,80p' /repo/a.md",
                200,
                "2026-05-21 10:00:00",
                "s3",
                2,
                "Bash",
                None,
                1,
                "/repo",
                "tool_call",
                "Chunk ID: abc123\nOutput:\n# A\nfirst",
            ),
        ],
    )
    conn.executemany(
        "INSERT INTO _enrich_observations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        [
            ("s3_1", "s3", 1, 100, "Write", "/repo/a.md", "/repo/a.md",
             "a.md", None, "mutation", "/repo", "tool_call"),
            ("s3_2", "s3", 2, 200, "Bash", None, "/repo/a.md",
             "a.md", None, "stdout_observation", "/repo", "tool_call"),
        ],
    )

    result = run_preset(conn, "file-history", {"path": "a.md"})
    blocks = {row["query"]: row["results"] for row in result}

    assert blocks["summary"][0]["observations"] == 2
    assert blocks["summary"][0]["mutations"] == 1
    assert blocks["summary"][0]["stdout_observations"] == 1
    assert [row["observation_type"] for row in blocks["timeline"]] == [
        "mutation",
        "stdout_observation",
    ]


def test_message_index_lists_exact_turns_with_default_and_explicit_char_openings():
    from flex.retrieve.presets import PresetLoader

    conn = _db()
    _install(conn)
    conn.executemany(
        """
        INSERT INTO messages
        (id, content, timestamp, created_at, session_id, position, tool_name, target_file, success, cwd, type, file_body)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "s4_1", "Please explore this system carefully today", 100,
                "2026-05-21 09:00:00", "s4", 1, None, None, 1, "/repo",
                "user_prompt", None,
            ),
            (
                "s4_2", "I see three likely architectural seams", 101,
                "2026-05-21 09:01:00", "s4", 2, None, None, 1, "/repo",
                "assistant", None,
            ),
            (
                "s4_3", "Read /repo/file.md", 102,
                "2026-05-21 09:02:00", "s4", 3, "Read", "/repo/file.md", 1,
                "/repo", "tool_call", "body",
            ),
            (
                "other_1", "Not part of this session", 103,
                "2026-05-21 09:03:00", "other", 1, None, None, 1, "/repo",
                "user_prompt", None,
            ),
        ],
    )

    rows = run_preset(conn, "message-index", {"session": "s4"})

    assert [row["message_number"] for row in rows] == [1, 2]
    assert [row["role"] for row in rows] == ["user", "assistant"]
    assert [row["message_id"] for row in rows] == ["s4_1", "s4_2"]
    assert rows[0]["opening"] == "Please explore this system carefully today"
    assert rows[1]["opening"] == "I see three likely architectural seams"

    explicit = run_preset(conn, "message-index", {
        "session": "s4",
        "chars": 11,
    })
    assert [row["opening"] for row in explicit] == [
        "Please expl",
        "I see three",
    ]
