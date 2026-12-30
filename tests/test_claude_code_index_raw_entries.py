import sqlite3

from flex.modules.claude_code.manage import index_raw_entries


def test_build_creates_the_index_the_views_use(tmp_path):
    db = tmp_path / "cell.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE _raw_entries (
            source_id TEXT NOT NULL, line_number INTEGER NOT NULL, entry_type TEXT,
            entry_uuid TEXT, parent_uuid TEXT, timestamp INTEGER, content TEXT NOT NULL,
            PRIMARY KEY (source_id, line_number));
        INSERT INTO _raw_entries VALUES ('s', 1, 'system', NULL, NULL, NULL, '{"subtype":"compact_boundary"}');
        INSERT INTO _raw_entries VALUES ('s', 2, '_unparsed', NULL, NULL, NULL, '');
        """
    )
    conn.close()
    assert index_raw_entries.build(str(db)) >= 0
    conn = sqlite3.connect(db)
    from flex.views import install_views
    from flex.modules.claude_code.compile.worker import _NATIVE_VIEW_DIR
    conn.execute("CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY)")
    conn.execute("CREATE TABLE _coding_agent_source_visibility (source_id TEXT PRIMARY KEY, visible INTEGER)")
    conn.execute("INSERT INTO _coding_agent_source_visibility VALUES ('s', 1)")
    install_views(conn, _NATIVE_VIEW_DIR, prepare_provider_state=False, record_operation=False)
    plan = " ".join(r[3] for r in conn.execute("EXPLAIN QUERY PLAN SELECT count(*) FROM compactions"))
    assert "idx_raw_entries_kind" in plan
    assert conn.execute("SELECT count(*) FROM compactions").fetchone()[0] == 1
    index_raw_entries.build(str(db))  # a second run is a no-op
