"""What a line says reaches the views: words put in mid-work, thinking, short inputs, results of any kind."""
import json
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import test_session_lane as lane
from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.manage import repair_lines
from test_stored_rows import SID, _back, _load, _use

quiet = lane.quiet
PICTURE = {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBOR"}}
FOUND = {"type": "tool_reference", "tool_name": "mcp__x__y"}


def _put_in(uuid, text, kind, **more):
    return lane._dump({"type": "attachment", "uuid": uuid, "parentUuid": "u1", "timestamp": "2026-12-22T08:00:00Z",
                       "attachment": {"type": "queued_command", "prompt": text, "isMeta": True, "origin": {"kind": kind}, **more}})


LINES = [
    lane._line("user", "u1", "go"),
    lane._line("assistant", "u2", [{"type": "thinking", "thinking": "hm"}]),
    lane._line("assistant", "u3", [_use("StructuredOutput", "t1", n=4)]),
    lane._line("user", "u4", [_back("t1", "")]),
    lane._line("assistant", "u5", [_use("ListAgents", "t2"), _use("ToolSearch", "t3", query="x"), _use("Read", "t4", file_path="/p/a.png")]),
    lane._line("user", "u6", [_back("t2", '{"agents": []}'), _back("t3", [FOUND]), _back("t4", [{"type": "text", "text": "seen"}, PICTURE])]),
    _put_in("u7", "stop that", "coordinator"),
    _put_in("u8", "my report", "peer", commandMode="prompt"),
    _put_in("u9", "a task ended", "task-notification", commandMode="task-notification"),
    _put_in("u10", "from the parent", "unclassified"),
]


def _calls(conn):
    return conn.execute("SELECT name, input, tool_result FROM tool_uses ORDER BY line, id").fetchall()


def _said(conn):
    return conn.execute("SELECT line, type, content_type, origin, isMeta, content, branch_id FROM transcript WHERE content_type <> 'tool_use' ORDER BY line").fetchall()


CALLS = [("StructuredOutput", '{"n": 4}', ""), ("ListAgents", "{}", '{"agents": []}'), ("ToolSearch", '{"query": "x"}', json.dumps(FOUND)),
         ("Read", '{"file_path": "/p/a.png"}', 'seen\n{"type": "image", "source": {"type": "base64", "media_type": "image/png"}}')]
SAID = [(1, "user", "text", None, None, "go", 0), (2, "assistant", "thinking", None, None, "hm", 0),
        (7, "user", "text", "coordinator", None, "stop that", 0), (8, "user", "text", "peer", None, "my report", 0)]


@pytest.mark.parametrize("apart", [False, True])
def test_the_views_give_what_was_sent(quiet, apart):  # noqa: F811
    conn = _load(quiet / "a", LINES, one_at_a_time=apart)
    assert _calls(conn) == CALLS and _said(conn) == SAID


def test_the_repair_gives_old_sessions_the_same_and_does_nothing_twice(quiet):  # noqa: F811
    conn = _load(quiet / "a", LINES)
    for n in (2, 7, 8):
        for table, column in (("_raw_chunks", "id"), ("_types_message", "chunk_id"), ("_edges_source", "chunk_id"), ("_edges_raw_content", "chunk_id")):
            conn.execute(f"DELETE FROM {table} WHERE {column} = ?", (f"{SID}_{n}",))
    conn.execute("DELETE FROM _edges_raw_content WHERE role = 'input' AND content_hash IN (SELECT hash FROM _raw_content WHERE length(content) < 10)")
    conn.execute("DELETE FROM _edges_raw_content WHERE role = 'output' AND content_hash IN (SELECT hash FROM _raw_content WHERE content LIKE '%tool_reference%' OR content = '')")
    assert _calls(conn) != CALLS and _said(conn) != SAID
    dry = {name: part(conn, dry_run=True) for name, part in repair_lines.PARTS.items()}
    assert dry["said"]["rows"] == 2 and dry["thinking"]["rows"] == 1 and dry["inputs"]["calls"] == 2 and dry["results"]["calls"] == 2
    for part in repair_lines.PARTS.values():
        part(conn)
    assert _calls(conn) == CALLS and _said(conn) == SAID
    before = list(conn.iterdump())
    for part in repair_lines.PARTS.values():
        part(conn)
    assert list(conn.iterdump()) == before


def test_a_backup_is_never_a_result(quiet):  # noqa: F811
    conn = _load(quiet / "a", LINES)
    w._store_content_raw(conn, f"{SID}_3", '{"messageId": "u3"}', "_file_snapshot", 1)
    assert _calls(conn) == CALLS
    conn.execute("DELETE FROM _edges_raw_content WHERE chunk_id = ? AND role = 'output'", (f"{SID}_3",))
    assert _calls(conn)[0] == ("StructuredOutput", '{"n": 4}', None)


def test_a_line_that_begins_to_grow_while_it_is_read_is_left(quiet, monkeypatch):  # noqa: F811
    conn = _load(quiet / "a", LINES[:1])
    path = quiet / "a" / f"{SID}.jsonl"
    os.utime(path, (time.time() - 600,) * 2)
    real = w._byte_after

    def then_someone_writes(*args):
        with open(path, "a") as f:
            f.write(LINES[1][:40])
        return real(*args)
    monkeypatch.setattr(w, "_byte_after", then_someone_writes)
    w.sync_session_messages(SID, conn, skip_embed=True, path=path)
    assert not conn.execute("SELECT 1 FROM _raw_entries WHERE entry_type = '_unparsed'").fetchone()


def test_a_line_kept_half_is_read_again_from_its_file(quiet):  # noqa: F811
    conn = _load(quiet / "a", LINES)
    whole = conn.execute("SELECT content FROM _raw_entries WHERE line_number = 6").fetchone()[0]
    conn.execute("UPDATE _raw_entries SET content = ?, entry_type = '_unparsed', entry_uuid = NULL WHERE line_number = 6", (whole[:60],))
    conn.execute("DELETE FROM _edges_raw_content WHERE role = 'output' AND chunk_id LIKE '%\\_5%' ESCAPE '\\'")
    assert _calls(conn) != CALLS
    conn.execute("INSERT INTO _raw_entries VALUES (?, 99, '_unparsed', NULL, NULL, NULL, 'damaged in the file')", (SID,))
    assert repair_lines.half(conn) == {"lines": 1, "results": 3}
    assert _calls(conn) == CALLS
    assert conn.execute("SELECT content, entry_type, entry_uuid FROM _raw_entries WHERE line_number = 6").fetchone() == (whole, "user", "u6")
    assert repair_lines.half(conn) == {"lines": 0, "results": 0}


@pytest.mark.parametrize("identity", [False, True])
def test_a_half_line_and_its_results_are_written_together(quiet, monkeypatch, identity):  # noqa: F811
    if identity:        # as on a computer that has it: reading a session again makes none
        monkeypatch.setattr(w, "soma_enrich", lambda *a, **k: {"file_uuid": "f"})
        monkeypatch.setattr(w, "soma_insert_edges", lambda *a, **k: (_ for _ in ()).throw(AssertionError("identity made again")))
    conn = _load(quiet / "a", LINES) if not identity else None
    if identity:
        with monkeypatch.context() as m:
            m.setattr(w, "soma_enrich", None)
            m.setattr(w, "soma_insert_edges", None)
            conn = _load(quiet / "a", LINES)
    whole = conn.execute("SELECT content FROM _raw_entries WHERE line_number = 6").fetchone()[0]
    conn.execute("UPDATE _raw_entries SET content = ?, entry_type = '_unparsed' WHERE line_number = 6", (whole[:60],))
    conn.execute("DELETE FROM _edges_raw_content WHERE role = 'output' AND chunk_id LIKE '%\\_5%' ESCAPE '\\'")
    with monkeypatch.context() as m:
        m.setattr(repair_lines, "_bodies", lambda *a: (_ for _ in ()).throw(RuntimeError("stopped")))
        with pytest.raises(RuntimeError):
            repair_lines.half(conn)
    assert repair_lines.half(conn) == {"lines": 1, "results": 3} and _calls(conn) == CALLS


def test_a_stop_before_the_branches_are_numbered_leaves_no_row(quiet, monkeypatch):  # noqa: F811
    lines = [lane._line("user", "p1", "first"), lane._line("user", "p2", "wrong turn", parentUuid="p1"),
             lane._line("assistant", "a2", [{"type": "thinking", "thinking": "hm"}], parentUuid="p2"),
             _put_in("q2", "a report", "peer").replace('"u1"', '"a2"'),
             lane._line("user", "p3", "right turn", parentUuid="p1"), lane._line("assistant", "a3", [{"type": "text", "text": "yes"}], parentUuid="p3")]
    conn = _load(quiet / "a", lines)
    right = _said(conn)
    assert [r[-1] for r in right] == [0, 1, 1, 1, 0, 0]
    for n in (3, 4):
        for table, column in (("_raw_chunks", "id"), ("_types_message", "chunk_id"), ("_edges_source", "chunk_id")):
            conn.execute(f"DELETE FROM {table} WHERE {column} = ?", (f"{SID}_{n}",))
    real = w.number_branches

    def stopped(*a, dry_run=False, **k):
        if not dry_run:
            raise RuntimeError("stopped")
        return real(*a, dry_run=True, **k)
    for part in (repair_lines.thinking, repair_lines.said):
        with monkeypatch.context() as m:
            m.setattr(w, "number_branches", stopped)
            with pytest.raises(RuntimeError):
                part(conn)
        part(conn)
    assert _said(conn) == right


def test_a_result_goes_to_the_call_before_it_and_never_to_a_copy(quiet):  # noqa: F811
    lines = [lane._line("assistant", "a1", [_use("Bash", "t1", command="one")]), lane._line("user", "b1", [_back("t1", "first")]),
             lane._line("assistant", "a0", [_use("Bash", "t0", command="no")]), lane._line("user", "b0", [_back("t0", "failed", is_error=True)], toolUseResult={"stdout": "f"}),
             lane._line("assistant", "a2", [_use("Bash", "t1", command="two")]), lane._line("user", "b2", [_back("t1", "second")]),
             lane._line("assistant", "a3", [_use("Bash", "t1", command="two")], copyOf="a2"), lane._line("user", "b3", [_back("t1", "second")], copyOf="b2")]
    conn = _load(quiet / "a", lines)
    bodies = lambda: sorted(conn.execute("SELECT e.chunk_id, e.role, c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash"))
    kept, ops = bodies(), conn.execute("SELECT chunk_id, success FROM _edges_tool_ops ORDER BY 1").fetchall()
    conn.execute("DELETE FROM _edges_raw_content WHERE role IN ('output', 'status')")
    conn.execute("UPDATE _edges_tool_ops SET success = NULL")
    repair_lines.results(conn)
    assert bodies() == kept
    now = conn.execute("SELECT chunk_id, success FROM _edges_tool_ops ORDER BY 1").fetchall()
    assert now[:3] == ops[:3] and now[3][1] is None and now[1][1] == 0
    repair_lines.results(conn)
    assert bodies() == kept
