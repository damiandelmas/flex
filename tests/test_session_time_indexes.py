"""The session schema indexes time reads on new cells, and never builds the
covering chunk index on a populated one."""
import sqlite3

from flex.modules.claude_code.compile.worker import _ensure_core_tables


def _indexes(conn):
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}


def test_new_cell_gets_time_indexes(tmp_path):
    conn = sqlite3.connect(tmp_path / "cell.db")
    _ensure_core_tables(conn)
    names = _indexes(conn)
    assert {"idx_raw_sources_start_time", "idx_raw_sources_end_time",
            "idx_raw_chunks_timestamp_id"} <= names


def test_time_window_is_read_from_the_covering_index(tmp_path):
    conn = sqlite3.connect(tmp_path / "cell.db")
    _ensure_core_tables(conn)
    plan = " ".join(r[3] for r in conn.execute(
        "EXPLAIN QUERY PLAN SELECT id FROM _raw_chunks WHERE timestamp BETWEEN 1 AND 2"))
    assert "COVERING INDEX" in plan


def test_populated_cell_does_not_build_covering_index(tmp_path):
    conn = sqlite3.connect(tmp_path / "cell.db")
    conn.execute("CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER)")
    conn.execute("INSERT INTO _raw_chunks VALUES ('s_1', 'x', NULL, 1)")
    conn.commit()
    _ensure_core_tables(conn)
    names = _indexes(conn)
    assert "idx_raw_chunks_timestamp_id" not in names
    assert {"idx_raw_sources_start_time", "idx_raw_sources_end_time"} <= names
