"""transcript and tool_uses present a session in Claude Code's own terms."""
import sqlite3
from pathlib import Path

from flex.modules.claude_code.manage import speaker

VIEWS = Path(__file__).resolve().parents[1] / "flex/modules/claude_code/stock/native-views"


def _db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, timestamp INTEGER);
        CREATE TABLE _edges_source (chunk_id TEXT, source_id TEXT, position INTEGER);
        CREATE TABLE _types_message (chunk_id TEXT, type TEXT, parent_uuid TEXT, is_sidechain INTEGER, entry_uuid TEXT, branch_id INTEGER DEFAULT 0);
        CREATE TABLE _raw_session_files (path TEXT, name TEXT, content_hash TEXT);
        CREATE TABLE _edges_tool_ops (chunk_id TEXT, tool_name TEXT, target_file TEXT, success INTEGER, cwd TEXT, git_branch TEXT);
        CREATE TABLE _edges_raw_content (chunk_id TEXT, content_hash TEXT, ordinal INTEGER, role TEXT);
        CREATE TABLE _raw_content (hash TEXT, content TEXT, tool_name TEXT);
        CREATE TABLE _coding_agent_source_visibility (source_id TEXT PRIMARY KEY, visible INTEGER);
        CREATE TABLE _meta (key TEXT, value TEXT);
        CREATE TABLE _types_repeat (source_id TEXT, line_number INTEGER, kind TEXT, original TEXT, PRIMARY KEY (source_id, line_number));
        CREATE TABLE _raw_entries (source_id TEXT, line_number INTEGER, content TEXT, PRIMARY KEY (source_id, line_number));
        INSERT INTO _raw_entries VALUES ('s', 1, '{"type":"user","origin":{"kind":"human"}}'),
            ('s', 3, '{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_1"}]}}');
        INSERT INTO _coding_agent_source_visibility VALUES ('s', 1), ('hidden', 0);
        INSERT INTO _raw_chunks VALUES ('s_1','fix it',10), ('s_2','why',11), ('s_3','Edit /a.py',12), ('s_4','done',13),
            ('s_5','Bash false',14), ('s_6','Bash sleep',15), ('s_3:fb:0','def a',12), ('hidden_1','secret',10);
        INSERT INTO _edges_source VALUES ('s_1','s',1), ('s_2','s',2), ('s_3','s',3), ('s_4','s',4), ('s_5','s',5), ('s_6','s',6),
            ('s_3:fb:0','s',0), ('hidden_1','hidden',1);
        INSERT INTO _types_message (chunk_id, type, parent_uuid, is_sidechain, entry_uuid) VALUES ('s_1','user_prompt',NULL,0,'u1'), ('s_2','thinking','u1',0,'u2'),
            ('s_3','tool_call','u2',0,'u3'), ('s_4','assistant','u3',0,'u4'), ('s_5','tool_call','u4',0,'u5'),
            ('s_6','tool_call','u5',0,'u6'), ('hidden_1','user_prompt',NULL,0,'h1');
        INSERT INTO _edges_tool_ops VALUES ('s_3','Edit','/a.py',1,'/w','dev'), ('s_5','Bash',NULL,0,'/w','dev'), ('s_6','Bash',NULL,NULL,'/w','dev');
        INSERT INTO _raw_content (hash, content) VALUES ('i','{"file_path":"/a.py"}'), ('o','updated'), ('r','{"filePath":"/a.py"}');
        INSERT INTO _edges_raw_content VALUES ('s_3','i',0,'input'), ('s_3','o',1,'output'), ('s_3','r',2,'status');
    """)
    speaker.fill(conn)
    for name in ("transcript", "tool_uses"):
        conn.executescript((VIEWS / f"{name}.sql").read_text())
    return conn


def test_transcript_is_the_session_in_order_in_claude_codes_terms():
    rows = _db().execute("SELECT line, uuid, parentUuid, type, content_type, name FROM transcript ORDER BY line").fetchall()
    assert [tuple(r) for r in rows] == [
        (1, "u1", None, "user", "text", None),
        (2, "u2", "u1", "assistant", "thinking", None),
        (3, "u3", "u2", "assistant", "tool_use", "Edit"),
        (4, "u4", "u3", "assistant", "text", None),
        (5, "u5", "u4", "assistant", "tool_use", "Bash"),
        (6, "u6", "u5", "assistant", "tool_use", "Bash"),
    ]


def test_a_replaced_path_and_a_message_typed_mid_turn_are_told_apart():
    conn = _db()
    conn.execute("UPDATE _types_message SET branch_id = 1 WHERE chunk_id = 's_4'")
    assert [r["id"] for r in conn.execute("SELECT id FROM transcript WHERE branch_id <> 0")] == ["s_4"]
    conn.execute("UPDATE _raw_entries SET content = ? WHERE line_number = 1",
                 ('{"type":"attachment","attachment":{"type":"queued_command","origin":{"kind":"peer"}}}',))
    assert speaker.mark(conn, "s", [1]) == 1
    assert conn.execute("SELECT origin FROM transcript WHERE id = 's_1'").fetchone()[0] == "peer"


def test_hidden_sessions_and_file_sections_are_not_in_it():
    ids = {r["id"] for r in _db().execute("SELECT id FROM transcript UNION SELECT id FROM tool_uses")}
    assert ids == {"s_1", "s_2", "s_3", "s_4", "s_5", "s_6"}


def test_a_tool_use_carries_its_input_and_both_forms_of_its_result():
    r = _db().execute("SELECT * FROM tool_uses WHERE id = 's_3'").fetchone()
    assert (r["name"], r["input"], r["file_path"]) == ("Edit", '{"file_path":"/a.py"}', "/a.py")
    assert (r["tool_result"], r["toolUseResult"]) == ("updated", '{"filePath":"/a.py"}')
    assert (r["cwd"], r["gitBranch"], r["is_error"]) == ("/w", "dev", 0)


def test_is_error_says_failed_and_unknown_apart():
    got = dict(_db().execute("SELECT id, is_error FROM tool_uses").fetchall())
    assert got == {"s_3": 0, "s_5": 1, "s_6": None}


def test_a_line_kept_whole_says_who_a_user_line_came_from_and_names_the_call():
    conn = _db()
    assert dict(conn.execute("SELECT id, origin FROM transcript WHERE type = 'user'").fetchall()) == {"s_1": "human"}
    assert dict(conn.execute("SELECT id, tool_use_id FROM tool_uses").fetchall()) == {
        "s_3": "toolu_1", "s_5": None, "s_6": None}


def _indexed():
    conn = _db()
    conn.executescript("""
        CREATE INDEX i_time ON _raw_chunks(timestamp, id);
        CREATE UNIQUE INDEX i_edge ON _edges_source(chunk_id, source_id);
        CREATE UNIQUE INDEX i_type ON _types_message(chunk_id);
        CREATE UNIQUE INDEX i_ops ON _edges_tool_ops(chunk_id);
    """)
    return conn


def _tests_type_first(conn):
    plan = [r["detail"] for r in conn.execute("EXPLAIN QUERY PLAN SELECT id FROM transcript WHERE type = 'user' AND timestamp >= 5")]
    first = lambda name: next(i for i, step in enumerate(plan) if step.startswith(f"SEARCH {name} "))
    return first("t") < first("ves")


def test_a_time_range_tests_the_type_before_the_hidden_session():
    conn = _indexed()
    assert _tests_type_first(conn)
    sql = (VIEWS / "transcript.sql").read_text()
    before = sql.replace("ves.chunk_id = t.chunk_id", "ves.chunk_id = r.id")
    assert before != sql
    old = _indexed()  # a new connection: an EXPLAIN kept from the first is not planned again
    old.executescript(before)
    assert not _tests_type_first(old)  # as it was: every row of the range, whatever its type


def test_an_excluded_path_is_left_out_and_a_row_without_a_path_is_kept():
    conn = _db()
    conn.execute("INSERT INTO _meta VALUES ('exclude_paths', '[\"/a.py\"]')")
    assert {r["id"] for r in conn.execute("SELECT id FROM transcript")} == {"s_1", "s_2", "s_4", "s_5", "s_6"}


def test_a_message_that_is_also_in_a_hidden_session_is_left_out():
    conn = _db()
    conn.execute("INSERT INTO _edges_source VALUES ('s_1', 'hidden', 9)")
    assert "s_1" not in {r["id"] for r in conn.execute("SELECT id FROM transcript")}
