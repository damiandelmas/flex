import sqlite3
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
VIEWS_DIR = ROOT / "flex" / "modules" / "claude_code" / "stock" / "views"


def test_recent_activity_predicate_through_messages_uses_raw_chunks_timestamp_index():
    import flex.modules.claude_code.compile.worker as w

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    w._ensure_core_tables(conn)
    w._ensure_content_tables(conn)
    conn.executescript((VIEWS_DIR / "messages.sql").read_text())

    indexes = {
        row[1]
        for row in conn.execute("PRAGMA index_list('_raw_chunks')")
    }
    assert "idx_raw_chunks_timestamp" in indexes

    plan = "\n".join(
        row["detail"]
        for row in conn.execute(
            "EXPLAIN QUERY PLAN "
            "SELECT id FROM messages "
            "WHERE timestamp >= ? ORDER BY timestamp DESC LIMIT 5",
            (1800000000,),
        )
    )
    assert "idx_raw_chunks_timestamp" in plan
