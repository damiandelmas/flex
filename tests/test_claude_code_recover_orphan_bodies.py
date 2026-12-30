import hashlib
import sqlite3

import flex.modules.claude_code.manage.recover_orphan_bodies as recovery
from flex.modules.claude_code.manage.recover_orphan_bodies import recover


def _db(path=":memory:"):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS _raw_chunks (
            id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
        );
        CREATE TABLE IF NOT EXISTS _raw_sources (
            source_id TEXT PRIMARY KEY, source TEXT, project TEXT, title TEXT
        );
        CREATE TABLE IF NOT EXISTS _edges_source (
            chunk_id TEXT NOT NULL, source_id TEXT NOT NULL,
            source_type TEXT DEFAULT 'message', position INTEGER,
            PRIMARY KEY (chunk_id, source_id)
        );
        CREATE TABLE IF NOT EXISTS _types_message (
            chunk_id TEXT PRIMARY KEY, type TEXT, role TEXT, chunk_number INTEGER
        );
        CREATE TABLE IF NOT EXISTS _raw_content (
            hash TEXT PRIMARY KEY, content TEXT NOT NULL,
            tool_name TEXT, byte_length INTEGER, first_seen INTEGER
        );
        CREATE TABLE IF NOT EXISTS _edges_raw_content (
            chunk_id TEXT NOT NULL, content_hash TEXT NOT NULL,
            ordinal INTEGER, role TEXT,
            PRIMARY KEY (chunk_id, content_hash)
        );
        """
    )
    return conn


def _content(conn, chunk_id, content, tool_name, first_seen):
    h = hashlib.sha256(content.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO _raw_content "
        "(hash, content, tool_name, byte_length, first_seen) VALUES (?,?,?,?,?)",
        (h, content, tool_name, len(content), first_seen),
    )
    conn.execute(
        "INSERT INTO _edges_raw_content (chunk_id, content_hash, ordinal, role) "
        "VALUES (?,?,0,'output')",
        (chunk_id, h),
    )


def test_recovery_is_additive_idempotent_and_logs_actual_inserted_rows():
    conn = _db()
    conn.execute(
        "INSERT INTO _raw_sources (source_id, source, project, title) "
        "VALUES ('session-ok', 'claude_code:session-ok', 'project', 'Known')"
    )
    conn.execute(
        "INSERT INTO _raw_chunks (id, content, embedding, timestamp) "
        "VALUES ('existing_1', 'do not touch', X'00', 111)"
    )
    conn.execute(
        "INSERT INTO _edges_source (chunk_id, source_id, position) "
        "VALUES ('existing_1', 'session-ok', 1)"
    )
    conn.execute(
        "INSERT INTO _types_message (chunk_id, type, role, chunk_number) "
        "VALUES ('existing_1', 'assistant', 'assistant', 1)"
    )
    _content(conn, "session-ok_7", "stdout body", "Read", 777)
    _content(conn, "missing-source_9", "missing source body", "Bash", None)
    _content(conn, "malformed", "bad id body", "Read", 999)

    before = {
        "raw_content": conn.execute("SELECT COUNT(*) FROM _raw_content").fetchone()[0],
        "raw_edges": conn.execute("SELECT COUNT(*) FROM _edges_raw_content").fetchone()[0],
        "existing": dict(conn.execute(
            "SELECT content, timestamp FROM _raw_chunks WHERE id='existing_1'"
        ).fetchone()),
    }

    result = recover(conn)

    assert result == {
        "orphans": 3,
        "chunks_synthesized": 2,
        "edges_synthesized": 2,
        "types_synthesized": 2,
        "bad_format": 1,
        "sessions": 2,
        "sessions_missing_source": 1,
    }
    assert conn.execute("SELECT COUNT(*) FROM _raw_content").fetchone()[0] == before["raw_content"]
    assert conn.execute("SELECT COUNT(*) FROM _edges_raw_content").fetchone()[0] == before["raw_edges"]
    assert dict(conn.execute(
        "SELECT content, timestamp FROM _raw_chunks WHERE id='existing_1'"
    ).fetchone()) == before["existing"]
    assert conn.execute(
        "SELECT timestamp FROM _raw_chunks WHERE id='missing-source_9'"
    ).fetchone()[0] is None
    assert conn.execute(
        "SELECT source_id FROM _edges_source WHERE chunk_id='missing-source_9'"
    ).fetchone()[0] == "missing-source"
    assert conn.execute(
        "SELECT COUNT(*) FROM _raw_sources WHERE source_id='missing-source'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM _raw_chunks WHERE id='malformed'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT rows_affected FROM _ops WHERE operation='recover_orphan_bodies'"
    ).fetchone()[0] == 6

    second = recover(conn)
    assert second["orphans"] == 1
    assert second["chunks_synthesized"] == 0
    assert second["edges_synthesized"] == 0
    assert second["types_synthesized"] == 0
    assert second["bad_format"] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM _ops WHERE operation='recover_orphan_bodies'"
    ).fetchone()[0] == 1


def test_limited_recovery_selects_and_materializes_only_the_requested_chunk_ids(monkeypatch):
    conn = _db()
    for number in range(1, 5):
        _content(conn, f"session_{number}", f"body {number}", "Read", number)

    signatures = []
    original_signature = recovery._signature_for
    monkeypatch.setattr(
        recovery, "_signature_for",
        lambda tools: signatures.append(tools.copy()) or original_signature(tools),
    )
    statements = []
    conn.set_trace_callback(statements.append)

    result = recover(conn, dry_run=True, limit=2)

    assert result == {
        "orphans": 2,
        "to_insert": 2,
        "bad_format": 0,
        "sessions": 1,
        "sessions_missing_source": 1,
    }
    assert signatures == [{"Read"}, {"Read"}]
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 0
    selection = next(statement for statement in statements if "orphan_ids" in statement)
    assert "GROUP BY erc.chunk_id" in selection
    assert "ORDER BY erc.chunk_id" in selection
    assert "LIMIT 2" in selection


def test_limited_recovery_converges_across_reopened_connections_without_skips_or_duplicates(tmp_path):
    db_path = tmp_path / "recovery.sqlite"
    conn = _db(db_path)
    # Deliberately insert out of order: recovery order must be chunk_id order.
    for chunk_id in ("session_30", "session_10", "session_50", "session_20", "session_40"):
        _content(conn, chunk_id, f"body {chunk_id}", "Bash", int(chunk_id.rsplit("_", 1)[1]))
    conn.commit()
    conn.close()

    receipts = []
    for expected_ids, expected_count in (
        (["session_10", "session_20"], 2),
        (["session_30", "session_40"], 2),
        (["session_50"], 1),
    ):
        conn = _db(db_path)
        before_ids = {
            row[0] for row in conn.execute("SELECT id FROM _raw_chunks")
        }
        receipt = recover(conn, limit=2)
        receipts.append(receipt)
        after_ids = [row[0] for row in conn.execute(
            "SELECT id FROM _raw_chunks ORDER BY id"
        )]
        assert sorted(set(after_ids) - before_ids) == expected_ids
        assert receipt == {
            "orphans": expected_count,
            "chunks_synthesized": expected_count,
            "edges_synthesized": expected_count,
            "types_synthesized": expected_count,
            "bad_format": 0,
            "sessions": 1,
            "sessions_missing_source": 1,
        }
        conn.close()

    conn = _db(db_path)
    final = recover(conn, limit=2)
    assert final == {
        "orphans": 0,
        "chunks_synthesized": 0,
        "edges_synthesized": 0,
        "types_synthesized": 0,
        "bad_format": 0,
        "sessions": 0,
        "sessions_missing_source": 0,
    }
    assert [row[0] for row in conn.execute("SELECT id FROM _raw_chunks ORDER BY id")] == [
        "session_10", "session_20", "session_30", "session_40", "session_50"
    ]
    assert conn.execute("SELECT COUNT(*) FROM _edges_source").fetchone()[0] == 5
    assert conn.execute("SELECT COUNT(*) FROM _types_message").fetchone()[0] == 5
    assert len(receipts) == 3
