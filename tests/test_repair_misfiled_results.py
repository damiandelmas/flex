"""An old call shows its own result, or none; never its command as its result."""
import io
import json

import pytest

from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.manage import repair_results as rr
from test_session_lane import SID, _cell, _dump, _line, _sync, quiet  # noqa: F401


def _old(conn, line, kind, tool=None, body=None, raw=None):
    """A row as the loader of early 2026 left it, its lines not kept."""
    chunk = f"{SID}_{line}"
    if kind == "loose":
        w._store_content_raw(conn, chunk, body, "unknown", 1)
        conn.execute("UPDATE _edges_raw_content SET role = 'output' WHERE chunk_id = ?", (chunk,))
        return
    w.insert_chunk_atom(conn, {"id": chunk, "doc_id": SID, "chunk_number": line, "timestamp": 1, "content": tool or kind,
                               "type": "tool_call" if tool else kind, "role": "assistant", "tool_name": tool,
                               "success": 1 if tool else None}, enrich_identity=False)
    if tool:
        w._store_content_raw(conn, chunk, raw or json.dumps(body), tool, 1)
        conn.execute("UPDATE _edges_raw_content SET role = 'output' WHERE chunk_id = ?", (chunk,))


@pytest.fixture
def cell(quiet):  # noqa: F811
    conn = _cell(quiet / "c.db")
    w.ensure_source_exists(conn, SID)
    conn.commit()
    conn.isolation_level = None
    return conn


def _bodies(conn, line):
    return {role: body for role, body in conn.execute(
        "SELECT e.role, c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash "
        "WHERE e.chunk_id = ?", (f"{SID}_{line}",))}


def _success(conn, line):
    return conn.execute("SELECT success FROM _edges_tool_ops WHERE chunk_id = ?", (f"{SID}_{line}",)).fetchone()[0]


def test_the_only_waiting_call_gets_the_result(cell):
    _old(cell, 1, "user_prompt")
    _old(cell, 2, "tool", "Bash", {"command": "ls"})
    _old(cell, 3, "assistant")
    _old(cell, 4, "loose", body="a.py")
    _old(cell, 5, "tool", "Read", {"file_path": "/x"})
    _old(cell, 6, "loose", body="<tool_use_error>no such file</tool_use_error>")
    done = rr.repair(cell, pause=0)
    assert _bodies(cell, 2) == {"input": '{"command": "ls"}', "output": "a.py"} and _success(cell, 2) == 1
    assert _bodies(cell, 5)["output"].startswith("<tool_use_error>") and _success(cell, 5) == 0
    assert done["by_order"] == 2
    assert not any(v for k, v in rr.repair(cell, pause=0).items() if k != "calls")


def test_calls_that_waited_together_are_not_guessed(cell):
    _old(cell, 1, "tool", "Bash", {"command": "a"})
    _old(cell, 2, "tool", "Bash", {"command": "b"})
    _old(cell, 3, "loose", body="one")
    _old(cell, 4, "loose", body="two")
    _old(cell, 5, "tool", "Bash", {"command": "c"})
    _old(cell, 6, "loose", body="three")
    _old(cell, 7, "tool", "Bash", {"command": "d"})         # its result was never written
    rr.repair(cell, pause=0)
    done = rr.repair(cell, pause=0)                         # "three" is taken, and not given again
    assert not any(v for k, v in done.items() if k != "calls")
    for line in (1, 2, 7):
        assert list(_bodies(cell, line)) == ["input"] and _success(cell, line) is None
    assert _bodies(cell, 3) == {"output": "one"}            # still there to be read
    assert _bodies(cell, 5)["output"] == "three"


def test_a_second_run_gives_no_result_to_another_call(cell):
    _old(cell, 1, "tool", "Edit", {"file_path": "/p/a.py"})
    _old(cell, 2, "tool", "Bash", {"command": "b"})
    cell.execute("UPDATE _edges_tool_ops SET target_file = '/p/a.py' WHERE chunk_id = ?", (f"{SID}_1",))
    _old(cell, 3, "loose", body="The file /p/a.py has been updated.")
    rr.repair(cell, pause=0)
    done = rr.repair(cell, pause=0)
    assert not any(v for k, v in done.items() if k != "calls")
    assert _bodies(cell, 1)["output"].startswith("The file") and list(_bodies(cell, 2)) == ["input"]


def test_a_reply_after_a_result_ends_the_waiting(cell):
    """One lost result must not leave every later call undecided."""
    _old(cell, 1, "tool", "Bash", {"command": "a"})
    _old(cell, 2, "tool", "Bash", {"command": "b"})
    _old(cell, 3, "loose", body="one of them")
    _old(cell, 4, "assistant")
    _old(cell, 5, "tool", "Bash", {"command": "c"})
    _old(cell, 6, "loose", body="three")
    rr.repair(cell, pause=0)
    assert list(_bodies(cell, 1)) == list(_bodies(cell, 2)) == ["input"]
    assert _bodies(cell, 5)["output"] == "three"


def test_a_result_that_names_its_file_goes_to_that_call(cell):
    for line, path in ((1, "/p/a.py"), (2, "/p/b.py"), (3, "/p/c.py")):
        _old(cell, line, "tool", "Edit", {"file_path": path})
        cell.execute("UPDATE _edges_tool_ops SET target_file = ? WHERE chunk_id = ?", (path, f"{SID}_{line}"))
    _old(cell, 4, "loose", body="The file /p/b.py has been updated.")
    _old(cell, 5, "loose", body="something else")
    rr.repair(cell, pause=0)
    assert _bodies(cell, 2)["output"].startswith("The file /p/b.py")
    assert list(_bodies(cell, 1)) == list(_bodies(cell, 3)) == ["input"]


def test_a_prompt_ends_the_waiting(cell):
    _old(cell, 1, "tool", "Bash", {"command": "a"})
    _old(cell, 2, "user_prompt")
    _old(cell, 3, "loose", body="late")
    rr.repair(cell, pause=0)
    assert list(_bodies(cell, 1)) == ["input"]


def test_a_result_that_is_json_is_not_taken_for_the_input(cell):
    _old(cell, 1, "tool", "Bash", {"rows": 3})              # what the command printed
    _old(cell, 2, "tool", "mcp__db__query", {"sql": "x"})   # no key known: a lone object is its input
    rr.repair(cell, pause=0)
    assert list(_bodies(cell, 1)) == ["output"] and list(_bodies(cell, 2)) == ["input"]


def test_a_call_that_takes_no_input_keeps_its_result(cell):
    w.insert_chunk_atom(cell, {"id": f"{SID}_1", "doc_id": SID, "chunk_number": 1, "timestamp": 1, "content": "TeamDelete",
                               "type": "tool_call", "role": "assistant", "tool_name": "TeamDelete", "success": 1},
                        enrich_identity=False)
    _old(cell, 2, "loose", body='{"success": true}')
    for _ in range(2):
        rr.repair(cell, pause=0)
        assert _bodies(cell, 1) == {"output": '{"success": true}'}


def test_a_tool_with_no_known_key_is_put_right_when_its_result_is_found(cell):
    _old(cell, 1, "tool", "mcp__db__query", {"sql": "x"})
    _old(cell, 2, "loose", body='{"rows": 3}')
    rr.repair(cell, pause=0)
    assert _bodies(cell, 1) == {"input": '{"sql": "x"}', "output": '{"rows": 3}'}


def test_undo_restores_what_was_there(cell):
    _old(cell, 1, "tool", "Bash", {"command": "a"})
    _old(cell, 2, "loose", body="one")
    _old(cell, 3, "tool", "Bash", {"command": "b"})
    state = lambda: (cell.execute("SELECT * FROM _edges_raw_content ORDER BY 1, 2").fetchall(),
                     cell.execute("SELECT * FROM _edges_tool_ops ORDER BY 1").fetchall())
    before, log = state(), io.StringIO()
    rr.repair(cell, pause=0, log=log)
    assert state() != before
    rr.undo(cell, log.getvalue().splitlines())
    assert state() == before


def test_a_record_equal_to_the_input_is_not_undone_with_it(quiet):  # noqa: F811
    """CronDelete answers with its own input; and a failure without text is still a failure."""
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text(_line("assistant", "c", [{"type": "tool_use", "id": "t", "name": "CronDelete", "input": {"id": "x"}}])
                    + _line("user", "r", [{"type": "tool_result", "tool_use_id": "t", "content": [], "is_error": True}],
                            toolUseResult={"id": "x"}))
    _sync(conn, path)
    conn.execute("DELETE FROM _edges_raw_content WHERE role <> 'input'")
    conn.execute("UPDATE _edges_raw_content SET role = 'output'")
    conn.execute("UPDATE _edges_tool_ops SET success = 1")
    conn.commit()
    conn.isolation_level = None
    state = lambda: (conn.execute("SELECT * FROM _edges_raw_content").fetchall(),
                     conn.execute("SELECT chunk_id, success FROM _edges_tool_ops").fetchall())
    before, log = state(), io.StringIO()
    done = rr.repair(conn, pause=0, log=log)
    assert done["records"] == 0 and _bodies(conn, 1)["input"] == '{"id": "x"}' and _success(conn, 1) == 0
    assert not any(v for k, v in rr.repair(conn, pause=0).items() if k != "calls")
    rr.undo(conn, log.getvalue().splitlines())
    assert state() == before


def test_with_its_lines_kept_the_id_decides(quiet):  # noqa: F811
    """Two calls together, answered in the other order, each misfiled as the old loader did."""
    call = lambda n: _line("assistant", f"c{n}", [{"type": "tool_use", "id": f"t{n}", "name": "mcp__x__y",
                                                   "input": {"n": n}}])
    answer = lambda n: _line("user", f"r{n}", [{"type": "tool_result", "tool_use_id": f"t{n}", "content": f"r{n}",
                                                "is_error": n == 2}], toolUseResult={"n": n})
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text(call(1) + call(2) + answer(2) + answer(1))
    _sync(conn, path)
    state = lambda: (conn.execute("SELECT chunk_id, content_hash, role FROM _edges_raw_content ORDER BY 1, 2").fetchall(),
                     conn.execute("SELECT chunk_id, success FROM _edges_tool_ops ORDER BY 1").fetchall())
    fresh = state()
    conn.execute("DELETE FROM _edges_raw_content WHERE role <> 'input'")
    conn.execute("UPDATE _edges_raw_content SET role = 'output'")
    conn.execute("UPDATE _edges_tool_ops SET success = 1")
    conn.commit()
    conn.isolation_level = None
    assert rr.repair(conn, pause=0)["by_id"] == 2
    assert state() == fresh
