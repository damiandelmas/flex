"""A Codex session is stored whole while it is being written, and holes in it are filled."""
import json
import sqlite3

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile import worker as base
from flex.modules.codex.compile import worker as w

SID = "11111111-1111-4111-8111-111111111111"
BREAK = chr(0x2028)     # a line break to splitlines(), plain text to JSON


def _rec(kind, **payload):
    return json.dumps({"type": kind, "timestamp": "2026-12-11T12:00:00Z", "payload": payload}, ensure_ascii=False) + "\n"


def _session(turns=6):
    out = [_rec("session_meta", id=SID, cwd="/p")]
    for i in range(turns):
        out.append(_rec("response_item", type="message", role="user",
                        content=[{"type": "input_text", "text": f"prompt {i}{BREAK}second line"}]))
        out.append(_rec("event_msg", type="token_count", n=i))
        out.append(_rec("response_item", type="function_call", name="exec_command", call_id=f"c{i}",
                        arguments=json.dumps({"cmd": f"echo {i}"})))
        out.append(_rec("response_item", type="function_call_output", call_id=f"c{i}", output=f"out {i} " + "x" * 2000))
        out.append(_rec("response_item", type="message", role="assistant",
                        content=[{"type": "output_text", "text": f"reply {i}"}]))
    return out


@pytest.fixture
def cell(tmp_path):
    def make(name):
        conn = sqlite3.connect(tmp_path / name)
        base._ensure_core_tables(conn)
        base._ensure_content_tables(conn)
        for ddl in ENRICHMENT_STUBS:
            conn.execute(ddl)
        w.ensure_codex_tables(conn)
        conn.commit()
        return conn
    return make


def _sync(conn, path):
    return w.sync_rollout_path(conn, path, state_db=path.parent / "none.sqlite")


def _rows(conn):
    return {name: conn.execute(sql).fetchall() for name, sql in {
        "text": "SELECT id, content FROM _raw_chunks ORDER BY id",
        "records": "SELECT record_number, record_type, content FROM _raw_records ORDER BY 1",
        "bodies": "SELECT e.chunk_id, e.role, c.content FROM _edges_raw_content e "
                  "JOIN _raw_content c ON c.hash = e.content_hash ORDER BY 1, 2",
        "calls": "SELECT chunk_id, tool_name, success FROM _edges_tool_ops ORDER BY 1"}.items()}


def _settle(conn, path):
    for _ in range(100):
        before = conn.execute("SELECT committed_offset FROM _codex_source_state").fetchone()
        _sync(conn, path)
        if conn.execute("SELECT committed_offset FROM _codex_source_state").fetchone() == before:
            return


def _whole(cell, tmp_path, lines):
    path = tmp_path / "whole" / "r.jsonl"
    path.parent.mkdir()
    path.write_text("".join(lines), encoding="utf-8")
    conn = cell("whole.db")
    _sync(conn, path)
    return _rows(conn)


def test_lines_written_during_the_first_read_are_stored(cell, tmp_path, monkeypatch):
    lines, path, conn = _session(), tmp_path / "r.jsonl", cell("a.db")
    path.write_text("".join(lines[:15]), encoding="utf-8")
    real = w.ensure_source_exists
    def meanwhile(*args, **kwargs):             # the file has been read, its receipt not yet written
        monkeypatch.setattr(w, "ensure_source_exists", real)
        with path.open("a", encoding="utf-8") as f:
            f.write("".join(lines[15:]))
        return real(*args, **kwargs)
    monkeypatch.setattr(w, "ensure_source_exists", meanwhile)
    _sync(conn, path)
    _settle(conn, path)
    assert _rows(conn) == _whole(cell, tmp_path, lines)


@pytest.mark.parametrize("pieces", [2, 40, 400])
def test_any_division_stores_the_same_rows(cell, tmp_path, pieces):
    lines, path, conn = _session(4), tmp_path / "r.jsonl", cell("b.db")
    data = "".join(lines).encode()
    step = len(data) // pieces + 1
    with path.open("ab", buffering=0) as f:
        for at in range(0, len(data), step):
            f.write(data[at:at + step])
            _sync(conn, path)
    _settle(conn, path)
    assert _rows(conn) == _whole(cell, tmp_path, lines)


def test_a_line_that_cannot_be_read_is_kept_and_moves_no_other(cell, tmp_path):
    lines, path, conn = _session(2), tmp_path / "r.jsonl", cell("c.db")
    path.write_text("".join([*lines[:3], '{"type": "resp\n', *lines[3:]]), encoding="utf-8")
    _sync(conn, path)
    assert conn.execute("SELECT content FROM _raw_records WHERE record_type = '_unparsed'").fetchall() == [('{"type": "resp',)]
    assert conn.execute("SELECT content FROM _raw_chunks WHERE id = ?", (f"{SID}_7",)).fetchone() == ("reply 0",)


def test_a_whole_read_fills_the_holes_of_a_session(cell, tmp_path):
    lines, path, conn = _session(), tmp_path / "r.jsonl", cell("d.db")
    path.write_text("".join(lines), encoding="utf-8")
    _sync(conn, path)
    fresh = _rows(conn)
    for n in range(5, 14):          # from a result whose call is held, to a call whose result is held
        chunk = f"{SID}_{n}"
        for table, key in (("_raw_chunks", "id"), ("_types_message", "chunk_id"), ("_edges_source", "chunk_id"),
                           ("_edges_tool_ops", "chunk_id"), ("_edges_raw_content", "chunk_id")):
            conn.execute(f"DELETE FROM {table} WHERE {key} = ?", (chunk,))
        conn.execute("DELETE FROM _raw_records WHERE record_number = ?", (n,))
    conn.execute("DELETE FROM _edges_raw_content WHERE chunk_id = ? AND role = 'output'", (f"{SID}_4",))
    conn.execute("DELETE FROM _codex_source_state")
    conn.commit()
    _sync(conn, path)
    now = _rows(conn)
    assert now["text"] == fresh["text"] and now["records"] == fresh["records"]
    assert (f"{SID}_4", "output") in {row[:2] for row in now["bodies"]}
