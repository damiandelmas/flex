import json
import sqlite3
from pathlib import Path

from flex.modules.extension.ledger.install import ensure_presets, ensure_schema

from tests.through_flexsql import run_preset


SID = "019f-test-session"
TARGET_CELL_ID = "cell-codex-test"


def _ledger_cell(path):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    conn.commit()
    return conn


def test_annotation_is_first_class_content_with_target_edge(tmp_path):
    ledger_path = tmp_path / "ledger.db"
    conn = _ledger_cell(ledger_path)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"_raw_chunks", "_types_annotation", "_edges_annotation_target", "_presets"} <= tables
    assert "_edges_ledger" not in tables


def test_fresh_schema_supports_keyword_and_fts_sync(tmp_path):
    from tests.through_flexsql import ask

    conn = _ledger_cell(tmp_path / "ledger.db")
    conn.execute(
        "INSERT INTO _raw_chunks(id, content, timestamp) VALUES (?, ?, ?)",
        ("a1", "mounted extension boundary", 100),
    )
    conn.commit()

    assert ask(conn, "SELECT k.id FROM keyword('mounted extension') k") == [{"id": "a1"}]

    conn.execute(
        "UPDATE _raw_chunks SET content = ? WHERE id = ?",
        ("sovereign commentary plane", "a1"),
    )
    conn.commit()
    assert ask(conn, "SELECT k.id FROM keyword('sovereign') k") == [{"id": "a1"}]
    assert ask(conn, "SELECT k.id FROM keyword('mounted') k") == []

    conn.execute("DELETE FROM _raw_chunks WHERE id = 'a1'")
    conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM chunks_fts").fetchone()[0] == 0


def test_legacy_schema_migrates_additively_and_rebuilds_fts(tmp_path):
    path = tmp_path / "legacy.db"
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO _meta VALUES ('schema', 'ledger.v1');
        CREATE TABLE _raw_chunks (
            id TEXT PRIMARY KEY, content TEXT NOT NULL,
            embedding BLOB, timestamp INTEGER NOT NULL
        );
        CREATE TABLE _presets (
            name TEXT PRIMARY KEY, description TEXT, params TEXT DEFAULT '',
            sql TEXT, source TEXT DEFAULT 'stock'
        );
        CREATE TABLE _types_annotation (
            chunk_id TEXT PRIMARY KEY, wing TEXT, hall TEXT NOT NULL,
            room TEXT, weight INTEGER NOT NULL, updated_at INTEGER NOT NULL
        );
        CREATE TABLE _edges_annotation_target (
            chunk_id TEXT PRIMARY KEY, target_cell_id TEXT NOT NULL,
            target_chunk_id TEXT NOT NULL,
            UNIQUE(target_cell_id, target_chunk_id)
        );
        CREATE VIEW annotations AS
        SELECT c.id annotation_id, c.content note, e.target_cell_id,
               e.target_chunk_id, t.wing, t.hall, t.room, t.weight,
               c.timestamp created_at, t.updated_at
        FROM _raw_chunks c
        JOIN _types_annotation t ON t.chunk_id=c.id
        JOIN _edges_annotation_target e ON e.chunk_id=c.id;
        INSERT INTO _raw_chunks VALUES ('legacy-a', 'legacy mounted extension', NULL, 10);
        INSERT INTO _types_annotation VALUES
            ('legacy-a', 'flex', 'discoveries', 'ledger', 5, 10);
        INSERT INTO _edges_annotation_target VALUES
            ('legacy-a', 'cell-1', 'session_10');
        """
    )
    conn.commit()

    assert ensure_schema(conn) is True
    assert ensure_schema(conn) is False
    row = conn.execute(
        "SELECT note, author_provider, current_revision FROM annotations"
    ).fetchone()
    assert tuple(row) == ("legacy mounted extension", None, 1)
    assert conn.execute("SELECT COUNT(*) FROM chunks_fts").fetchone()[0] == 1
    assert conn.execute(
        "SELECT value FROM _meta WHERE key='ledger_schema_version'"
    ).fetchone()[0] == "9"


def test_partial_v2_migrates_to_complete_v6(tmp_path):
    path = tmp_path / "partial-v2.db"
    conn = _ledger_cell(path)
    conn.execute(
        "UPDATE _meta SET value='2' WHERE key='ledger_schema_version'"
    )
    conn.execute("DROP VIEW annotation_history")
    conn.commit()

    assert ensure_schema(conn) is True
    assert conn.execute(
        "SELECT value FROM _meta WHERE key='ledger_schema_version'"
    ).fetchone()[0] == "9"
    assert conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='view' "
        "AND name='annotation_history'"
    ).fetchone() is not None


def test_annotations_accept_explicit_identity_without_connection_functions(tmp_path):
    path = tmp_path / "ledger.db"
    conn = _ledger_cell(path)
    conn.close()

    plain = sqlite3.connect(path)
    plain.execute(
        """
        INSERT INTO annotations(
            annotation_id,note,target_cell_id,target_chunk_id,
            hall,room,weight,author_provider,author_session_id,author_source
        ) VALUES (?,?,?,?,?,?,?,?,?,?)
        """,
        (
            "annotation-explicit",
            "written through an ordinary SQLite connection",
            TARGET_CELL_ID,
            f"{SID}_plain",
            "events",
            "flexsql",
            5,
            "pi",
            SID,
            f"pi:{SID}",
        ),
    )
    plain.commit()
    row = plain.execute(
        "SELECT annotation_id,author_provider FROM annotations"
    ).fetchone()
    assert row == ("annotation-explicit", "pi")


def test_sql_placement_only_edit_does_not_retokenize(tmp_path):
    from flex.modules.extension.ledger.sql import execute_mutation, register_functions

    ledger = _ledger_cell(tmp_path / "ledger.db")
    register_functions(
        ledger,
        author_provider="codex",
        author_session_id=SID,
        author_source="test-request",
    )
    execute_mutation(ledger, f"""
        INSERT INTO annotations(
            annotation_id, note, target_cell_id, target_chunk_id,
            hall, room, weight, author_provider, author_session_id, author_source
        ) VALUES (
            ledger_annotation_id('{TARGET_CELL_ID}', '{SID}_12'),
            'stable text', '{TARGET_CELL_ID}', '{SID}_12',
            'discoveries', 'first', 3,
            ledger_author_provider(), ledger_author_session_id(),
            ledger_author_source()
        )
    """)
    ledger.executescript(
        """
        CREATE TABLE content_updates (n INTEGER);
        CREATE TRIGGER observe_content_update
        AFTER UPDATE OF content ON _raw_chunks BEGIN
            INSERT INTO content_updates VALUES (1);
        END;
        """
    )
    ledger.commit()
    execute_mutation(ledger, f"""
        UPDATE annotations
           SET room='second',
               author_provider=ledger_author_provider(),
               author_session_id=ledger_author_session_id(),
               author_source=ledger_author_source()
         WHERE target_cell_id='{TARGET_CELL_ID}'
           AND target_chunk_id='{SID}_12'
    """)
    assert ledger.execute("SELECT COUNT(*) FROM content_updates").fetchone()[0] == 0
    assert ledger.execute("SELECT COUNT(*) FROM chunks_fts").fetchone()[0] == 1


def test_writable_annotations_sql_preserves_revisions_and_fts(tmp_path):
    from flex.modules.extension.ledger.sql import (
        annotation_id,
        execute_mutation,
        register_functions,
    )

    conn = _ledger_cell(tmp_path / "ledger.db")
    register_functions(
        conn,
        author_provider="codex",
        author_session_id=SID,
        author_source="test-request",
    )
    expected_id = annotation_id(TARGET_CELL_ID, f"{SID}_12")

    added = json.loads(execute_mutation(conn, f"""
        INSERT INTO annotations(
            annotation_id, note, target_cell_id, target_chunk_id,
            wing, hall, room, weight,
            author_provider, author_session_id, author_source
        ) VALUES (
            ledger_annotation_id('{TARGET_CELL_ID}', '{SID}_12'),
            'first SQL note', '{TARGET_CELL_ID}', '{SID}_12',
            'flex', 'discoveries', 'sql-contract', 4,
            ledger_author_provider(), ledger_author_session_id(),
            ledger_author_source()
        ) RETURNING annotation_id
    """))
    assert added["results"] == [{"annotation_id": expected_id}]
    current = conn.execute("SELECT * FROM annotations").fetchone()
    assert current["note"] == "first SQL note"
    assert current["author_session_id"] == SID
    assert current["current_revision"] == 1
    assert conn.execute("SELECT COUNT(*) FROM chunks_fts").fetchone()[0] == 1

    revised = json.loads(execute_mutation(conn, f"""
        UPDATE annotations
           SET note='revised SQL note', hall='events', weight=5,
               author_provider=ledger_author_provider(),
               author_session_id=ledger_author_session_id(),
               author_source=ledger_author_source()
         WHERE target_cell_id='{TARGET_CELL_ID}'
           AND target_chunk_id='{SID}_12'
        RETURNING annotation_id
    """))
    assert revised["results"] == [{"annotation_id": expected_id}]
    current = conn.execute("SELECT * FROM annotations").fetchone()
    assert current["note"] == "revised SQL note"
    assert current["current_revision"] == 2
    prior = conn.execute(
        "SELECT revision, note, operation FROM annotation_revisions"
    ).fetchone()
    assert tuple(prior) == (1, "first SQL note", "superseded")

    removed = json.loads(execute_mutation(conn, f"""
        DELETE FROM annotations
         WHERE target_cell_id='{TARGET_CELL_ID}'
           AND target_chunk_id='{SID}_12'
        RETURNING annotation_id
    """))
    assert removed["results"] == [{"annotation_id": expected_id}]
    assert conn.execute("SELECT COUNT(*) FROM annotations").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM chunks_fts").fetchone()[0] == 0
    history = conn.execute(
        "SELECT revision, note, operation FROM annotation_revisions "
        "ORDER BY revision"
    ).fetchall()
    assert [tuple(row) for row in history] == [
        (1, "first SQL note", "superseded"),
        (2, "revised SQL note", "removed"),
    ]


def test_ledger_preset_opening_never_rewrites_its_legacy_table(tmp_path):
    conn = _ledger_cell(tmp_path / "ledger.db")
    conn.executemany(
        "INSERT INTO _presets(name,description,params,sql) VALUES (?, '', '', 'SELECT 1')",
        [(name,) for name in (
            "daily-recap", "rooms", "tunnels", "wake-up", "wings", "custom",
        )],
    )
    before = {
        row[0] for row in conn.execute("SELECT name FROM _presets")
    }
    assert ensure_presets(conn) is True
    after = {row[0] for row in conn.execute("SELECT name FROM _presets")}
    assert before <= after
    assert "orient" in after
    assert ensure_presets(conn) is False


def test_orient_is_composable_sql_over_ledger_relations(tmp_path):
    from flex.retrieve.presets import PresetLoader, install_presets

    ledger_path = tmp_path / "ledger.db"
    conn = _ledger_cell(ledger_path)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS _ops ("
        "id INTEGER PRIMARY KEY, "
        "timestamp INTEGER DEFAULT (strftime('%s','now')), "
        "operation TEXT, target TEXT, sql TEXT, params TEXT, "
        "rows_affected INTEGER, source TEXT)"
    )
    conn.executemany(
        "INSERT INTO _raw_chunks(id, content, timestamp) VALUES (?, ?, ?)",
        [("a1", "first observation", 100), ("a2", "second observation", 200)],
    )
    conn.executemany(
        "INSERT INTO _types_annotation "
        "(chunk_id, wing, hall, room, weight, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [
            ("a1", "flex", "discoveries", "ledger", 5, 100),
            ("a2", None, "events", None, 3, 200),
        ],
    )
    conn.executemany(
        "INSERT INTO _edges_annotation_target "
        "(chunk_id, target_cell_id, target_chunk_id) VALUES (?, ?, ?)",
        [("a1", "cell-1", "s1_10"), ("a2", "cell-2", "s2_20")],
    )
    conn.execute(
        "INSERT INTO _ops(timestamp, operation) VALUES (?, ?)",
        (200, "ledger_added"),
    )
    presets = (
        Path(__file__).resolve().parents[1]
        / "flex" / "modules" / "extension" / "ledger" / "stock" / "presets"
    )
    install_presets(conn, presets)
    # The orient lists the query files of the folder named by _meta.presets_dir, read with
    # flexSQL's fileio functions, which the flexsql binary has built in.
    conn.enable_load_extension(True)
    conn.load_extension(str(Path(__file__).resolve().parents[1] / "flexsql" / "extensions" / "fileio"))
    files = tmp_path / "presets"
    files.mkdir()
    (files / "one.sql").write_text(
        "-- @name: one-query\n-- @abstract: One sentence.\n-- @overview: A short paragraph.\n"
        "-- @cell: ledger\n-- @params: sid (required)\nSELECT 1;\n")
    (files / "other.sql").write_text("-- @name: other-cell\n-- @cell: claude_code\nSELECT 1;\n")
    conn.execute("INSERT OR REPLACE INTO _meta(key, value) VALUES ('presets_dir', ?)", (str(files),))

    result = run_preset(conn, "orient")
    blocks = {block["query"]: block["results"] for block in result}

    assert list(blocks) == [
        "about", "capabilities", "shape", "target_cells", "last_14_days",
        "query_contract", "mutation_contract", "presets", "searches",
    ]
    assert all("note" not in row for rows in blocks.values() for row in rows)
    assert all(
        "target_chunk_id" not in row
        for rows in blocks.values() for row in rows
    )
    assert any(
        row["capability"] == "semantic" and row["status"] == "unavailable"
        for row in blocks["capabilities"]
    )
    assert any(
        "FROM ledger_entries" in row["sql"] and "message_ts" in row["sql"]
        for row in blocks["query_contract"]
    )
    assert not any("updated_at" in row["sql"] and "ORDER BY" in row["sql"]
                   for row in blocks["query_contract"])
    assert {row["operation"] for row in blocks["mutation_contract"]} == {
        "add", "revise", "remove",
    }
    assert blocks["shape"][0]["landmarks"] + blocks["shape"][0]["summaries"] == 2
    assert blocks["shape"][0]["target_cells"] == 2
    assert {row["cell_id"] for row in blocks["target_cells"]} == {
        "cell-1", "cell-2",
    }
    assert "orient" in {row["name"] for row in blocks["presets"]}
    listed = {row["name"]: row for row in blocks["presets"]}
    assert "other-cell" not in listed
    assert listed["one-query"]["description"] == "One sentence."
    assert listed["one-query"]["overview"] == "A short paragraph."
    assert listed["one-query"]["source"].endswith("one.sql")
