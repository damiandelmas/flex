"""What stands after a rewind is told apart, and what was typed mid-turn is read."""
import json
import sqlite3

import pytest

from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.manage import repair_messages
from test_session_lane import SID, _cell, _dump, _line, _sync, quiet  # noqa: F401


def _said(kind, uuid, parent, text):
    return _line(kind, uuid, text if kind == "user" else [{"type": "text", "text": text}], parentUuid=parent)


def _queued(uuid, parent, text, kind="human", **more):
    return _dump({"type": "attachment", "uuid": uuid, "parentUuid": parent, "timestamp": "2026-12-22T08:00:00Z",
                  "attachment": {"type": "queued_command", "prompt": text, "commandMode": "prompt",
                                 "origin": {"kind": kind}, **more}})


REWOUND = [
    _said("user", "p1", None, "first"), _said("assistant", "a1", "p1", "answer"),
    _said("user", "p2", "a1", "wrong turn"),
    _dump({"type": "attachment", "uuid": "x2", "parentUuid": "p2", "attachment": {"type": "output_style"}}),
    _said("assistant", "a2", "x2", "abandoned"),
    _said("user", "p3", "a2", "wrong again"), _said("assistant", "a3", "p3", "abandoned too"),
    _said("user", "p4", "a2", "again, better"), _said("assistant", "a4", "p4", "also abandoned"),
    _said("user", "p5", "a1", "right turn"), _said("assistant", "a5", "p5", "stands"),
]
NUMBERS = {"p1": 0, "a1": 0, "p2": 1, "a2": 1, "p3": 2, "a3": 2, "p4": 1, "a4": 1, "p5": 0, "a5": 0}


def _numbers(conn):
    return dict(conn.execute("SELECT entry_uuid, branch_id FROM _types_message"))


def _forks(conn):
    return conn.execute("SELECT fork_count FROM _raw_sources WHERE source_id = ?", (SID,)).fetchone()[0]


@pytest.mark.parametrize("cuts", [[], [9], [7, 9], list(range(1, len(REWOUND)))])
def test_branches_are_the_same_however_the_lines_arrive(quiet, cuts):  # noqa: F811
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    for start, end in zip([0, *cuts], [*cuts, len(REWOUND)]):
        with open(path, "a") as f:
            f.write("".join(REWOUND[start:end]))
        _sync(conn, path)
    assert _numbers(conn) == NUMBERS
    assert _forks(conn) == 2


def test_what_the_agent_goes_on_from_stands_even_when_a_later_prompt_does_not(quiet):  # noqa: F811
    """After a stray prompt, and a new path that begins with no prompt at all."""
    notice = _dump({"type": "system", "subtype": "agents_killed", "uuid": "n", "parentUuid": "a1"})
    lines = REWOUND[:2] + [_said("user", "p2", "a1", "dropped"), _said("assistant", "a2", "p2", "dropped"), notice,
                           _said("user", "p3", "n", "goes on"), _said("user", "s", "a1", "stray"),
                           _said("assistant", "a3", "p3", "stands")]
    for cuts, name in (([], "whole"), (list(range(1, len(lines))), "lines")):
        path, conn = quiet / name / f"{SID}.jsonl", _cell(quiet / f"{name}.db")
        path.parent.mkdir()
        for start, end in zip([0, *cuts], [*cuts, len(lines)]):
            with open(path, "a") as f:
                f.write("".join(lines[start:end]))
            _sync(conn, path)
        assert _numbers(conn) == {"p1": 0, "a1": 0, "p2": 1, "a2": 1, "p3": 0, "s": 2, "a3": 0}


def test_a_rewind_past_a_compaction_takes_the_compaction_with_it(quiet):  # noqa: F811
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    compact = _dump({"type": "system", "subtype": "compact_boundary", "uuid": "k", "parentUuid": None, "logicalParentUuid": "a2"})
    path.write_text("".join(REWOUND[:2]) + _said("user", "p2", "a1", "x") + _said("assistant", "a2", "p2", "x") + compact
                    + _said("user", "p3", "k", "y") + _said("assistant", "a3", "p3", "y") + _said("user", "p4", "a1", "z"))
    _sync(conn, path)
    assert _numbers(conn) == {"p1": 0, "a1": 0, "p2": 1, "a2": 1, "p3": 1, "a3": 1, "p4": 0}


@pytest.mark.parametrize("cuts", [[], [4], [6], [7], [8], list(range(1, 14))])
def test_what_was_said_before_a_compaction_stands_when_its_last_lines_are_written_again(quiet, cuts):  # noqa: F811
    """The copy of a call's result names the call itself, far before the compaction."""
    use = _line("assistant", "a1", [{"type": "tool_use", "id": "t", "name": "Bash", "input": {}}], parentUuid="p1")
    back = lambda uuid, **more: _line("user", uuid, [{"type": "tool_result", "tool_use_id": "t", "content": "x"}], parentUuid="a1", **more)
    lines = [_said("user", "p1", None, "first"), use, back("r1"), _said("assistant", "a2", "r1", "done"),
             _said("user", "p2", "a2", "and this"), _said("assistant", "a3", "p2", "answer"),
             _dump({"type": "system", "subtype": "compact_boundary", "uuid": "k", "parentUuid": None, "logicalParentUuid": "a3"}),
             _dump({"type": "attachment", "uuid": "x", "parentUuid": "k", "attachment": {"type": "date"}}),
             back("r1b", copyOf="r1"), _line("assistant", "a2b", [{"type": "text", "text": "done"}], parentUuid="r1b", copyOf="a2"),
             _line("user", "p2b", "and this", parentUuid="a2b", rowSource="hook"),
             _said("user", "p3", "p2b", "wrong"), _said("assistant", "a4", "p3", "dropped"), _said("user", "p4", "p2b", "goes on")]
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    for start, end in zip([0, *cuts], [*cuts, len(lines)]):
        with open(path, "a") as f:
            f.write("".join(lines[start:end]))
        _sync(conn, path)
    assert _numbers(conn) == {"p1": 0, "a1": 0, "a2": 0, "p2": 0, "a3": 0, "a2b": 0, "p2b": 0, "p3": 1, "a4": 1, "p4": 0}


@pytest.mark.parametrize("cuts", [[], [6], [7], [8], list(range(1, 11))])
@pytest.mark.parametrize("compacted", [True, False])
@pytest.mark.parametrize("anew", [True, False])
def test_an_old_result_written_again_takes_nothing_back(quiet, cuts, compacted, anew):  # noqa: F811
    """With the uuid it had or a new one, before a compaction or at the end of the file."""
    use = _line("assistant", "a1", [{"type": "tool_use", "id": "t", "name": "Bash", "input": {}}], parentUuid="p1")
    back = lambda uuid: _line("user", uuid, [{"type": "tool_result", "tool_use_id": "t", "content": "x"}], parentUuid="a1")
    lines = [_said("user", "p1", None, "first"), use, back("r1"), _said("assistant", "a2", "r1", "done"),
             _said("user", "p2", "a2", "and this"), _said("assistant", "a3", "p2", "answer"), back("r9" if anew else "r1"), use]
    goes_on = "r9" if anew else "a3"
    if compacted:
        lines += [_dump({"type": "system", "subtype": "compact_boundary", "uuid": "k", "parentUuid": None, "logicalParentUuid": "a3"})]
        goes_on = "k"
    lines += [_said("user", "p3", goes_on, "wrong"), _said("user", "p4", goes_on, "goes on"), _said("assistant", "a4", "p4", "yes")]
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    for start, end in zip([0, *cuts], [*cuts, len(lines)]):
        with open(path, "a") as f:
            f.write("".join(lines[start:end]))
        _sync(conn, path)
    assert _numbers(conn) == {"p1": 0, "a1": 0, "a2": 0, "p2": 0, "a3": 0, "p3": 1, "p4": 0, "a4": 0}


def test_a_late_result_of_one_of_two_calls_made_together_takes_nothing_back(quiet):  # noqa: F811
    use = lambda uuid, tid, parent: _line("assistant", uuid, [{"type": "tool_use", "id": tid, "name": "Bash", "input": {}}], parentUuid=parent)
    back = lambda uuid, tid, parent: _line("user", uuid, [{"type": "tool_result", "tool_use_id": tid, "content": "x"}], parentUuid=parent)
    lines = [_said("user", "p1", None, "go"), use("a1", "t1", "p1"), use("a2", "t2", "a1"), back("r1", "t1", "a1"), _said("assistant", "a3", "r1", "one"),
             _said("user", "p2", "a3", "and"), _said("assistant", "a4", "p2", "yes"), back("r2", "t2", "a2"), _said("assistant", "a5", "r2", "two")]
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text("".join(lines))
    _sync(conn, path)
    assert set(_numbers(conn).values()) == {0}


def test_two_paths_at_once_are_not_tied_together_by_a_result(quiet):  # noqa: F811
    """One session open twice: the result of a call goes to its own path, whatever the other wrote meanwhile."""
    use = _line("assistant", "a1", [{"type": "tool_use", "id": "t", "name": "Bash", "input": {}}], parentUuid="p2")
    lines = [_said("user", "p1", None, "first"), _said("assistant", "a0", "p1", "yes"), _said("user", "p2", "a0", "here"), use,
             _said("user", "q", "a0", "there"), _said("assistant", "b", "q", "ok"),
             _line("user", "r", [{"type": "tool_result", "tool_use_id": "t", "content": "x"}], parentUuid="a1"), _said("assistant", "a2", "r", "done")]
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text("".join(lines))
    _sync(conn, path)
    numbers = _numbers(conn)
    assert numbers["p2"] == numbers["a1"] == numbers["a2"] == 0 and numbers["q"] == numbers["b"] == 1


def test_a_result_that_comes_after_a_compaction_takes_nothing_back(quiet):  # noqa: F811
    lines = [_said("user", "p1", None, "go"), _line("assistant", "a1", [{"type": "tool_use", "id": "t", "name": "Poll", "input": {}}], parentUuid="p1"),
             _said("user", "p2", "a1", "meanwhile"), _said("assistant", "a2", "p2", "yes"),
             _dump({"type": "system", "subtype": "compact_boundary", "uuid": "k", "parentUuid": None, "logicalParentUuid": "a2"}),
             _line("user", "r1", [{"type": "tool_result", "tool_use_id": "t", "content": "x"}], parentUuid="a1"), _said("assistant", "a3", "r1", "on")]
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text("".join(lines))
    _sync(conn, path)
    assert set(_numbers(conn).values()) == {0}


def test_what_a_compaction_summed_up_was_not_dropped(quiet):  # noqa: F811
    """Its logicalParentUuid can name a message far before the work it summed up."""
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    compact = _dump({"type": "system", "subtype": "compact_boundary", "uuid": "k", "parentUuid": None, "logicalParentUuid": "a1"})
    path.write_text("".join(REWOUND[:2]) + _said("user", "p2", "a1", "long work") + _said("assistant", "a2", "p2", "done")
                    + compact + _said("user", "p3", "k", "on") + _said("assistant", "a3", "p3", "on"))
    _sync(conn, path)
    assert set(_numbers(conn).values()) == {0} and not _forks(conn)


def test_an_ordinary_line_does_not_read_the_session(quiet, monkeypatch):  # noqa: F811
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text("".join(REWOUND))
    _sync(conn, path)
    read = []
    monkeypatch.setattr(w, "branches_of", lambda *a: read.append(1) or {})
    with open(path, "a") as f:
        f.write(_said("user", "p6", "a5", "on") + _said("assistant", "a6", "p6", "on"))
    _sync(conn, path)
    assert not read


def test_calls_made_together_are_no_branch(quiet):  # noqa: F811
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    call = lambda n: _line("assistant", f"c{n}", [{"type": "tool_use", "id": f"t{n}", "name": "Bash",
                                                   "input": {"command": str(n)}}], parentUuid="p1")
    path.write_text(_said("user", "p1", None, "go") + call(1) + call(2) + _said("assistant", "a", "c1", "done"))
    _sync(conn, path)
    assert set(_numbers(conn).values()) == {0} and not _forks(conn)


def test_a_line_written_twice_is_no_branch(quiet):  # noqa: F811
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text("".join(REWOUND[:2] + [_said("user", "p2", "a1", "once"), _said("user", "p2", "a1", "once")]))
    _sync(conn, path)
    assert set(_numbers(conn).values()) == {0}


def test_only_what_a_person_typed_mid_turn_becomes_a_prompt(quiet):  # noqa: F811
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text(_said("user", "p1", None, "go") + _queued("q1", "p1", "wait, stop")
                    + _queued("q2", "q1", "a notice", "task-notification")
                    + _queued("q3", "q2", "copied", "unclassified", isMeta=True)
                    + _dump({"type": "attachment", "uuid": "q5", "attachment": {
                        "type": "queued_command", "prompt": "from a plugin", "commandMode": "prompt", "origin": "control"}})
                    + _queued("q4", "q3", [{"type": "text", "text": "see this"}, {"type": "image"}])
                    + _said("assistant", "a1", "q4", "ok"))
    _sync(conn, path)
    typed = conn.execute("SELECT r.id, r.content FROM _raw_chunks r JOIN _types_message t ON t.chunk_id = r.id "
                         "WHERE t.type = 'user_prompt' ORDER BY t.chunk_number").fetchall()
    assert typed == [(f"{SID}_1", "go"), (f"{SID}_2", "wait, stop"), (f"{SID}_6", "see this")]
    assert conn.execute("SELECT COUNT(*) FROM _raw_entries").fetchone()[0] == 7


def test_past_sessions_become_what_a_fresh_load_gives(quiet):  # noqa: F811
    path, conn = quiet / f"{SID}.jsonl", _cell(quiet / "c.db")
    path.write_text("".join(REWOUND) + _queued("q1", "a5", "one more thing") + _said("assistant", "a6", "q1", "ok"))
    _sync(conn, path)
    read = lambda: (conn.execute("SELECT chunk_id, type, branch_id FROM _types_message ORDER BY 1").fetchall(),
                    conn.execute("SELECT id, content, timestamp FROM _raw_chunks ORDER BY 1").fetchall(),
                    conn.execute("SELECT message_count, fork_count, start_time, end_time FROM _raw_sources").fetchall())
    fresh = read()
    # As the old loader left it.
    for table, key in (("_raw_chunks", "id"), ("_edges_source", "chunk_id"), ("_types_message", "chunk_id")):
        conn.execute(f"DELETE FROM {table} WHERE {key} = ?", (f"{SID}_12",))
    conn.execute("UPDATE _types_message SET branch_id = 0")
    conn.execute("UPDATE _raw_sources SET fork_count = 0, message_count = message_count - 1")
    conn.commit()
    conn.isolation_level = None
    first = repair_messages.repair(conn, pause=0)
    assert first["typed"] == 1 and first["sessions_renumbered"] == 1
    assert read() == fresh
    assert not any(v for k, v in repair_messages.repair(conn, pause=0).items())
