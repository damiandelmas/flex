"""What Claude Code writes twice is one row of transcript and tool_uses, and nothing is lost whose original is not held."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import test_session_lane as lane
from flex.modules.claude_code.compile import worker as w

quiet = lane.quiet
A, B, C = ("aaaaaaaa", "bbbbbbbb", "cccccccc")
A, B, C = (f"{x}-2222-3333-4444-555555555555" for x in (A, B, C))
CALL = [{"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "ls"}}]


def _load(tmp_path, *sessions):
    conn = lane._cell(tmp_path / "c.db")
    for name, lines in sessions:
        path = tmp_path / f"{name}.jsonl"
        path.write_text("".join(lines))
        lane._sync(conn, path)
    conn.execute("CREATE TABLE IF NOT EXISTS _meta(key TEXT PRIMARY KEY, value TEXT)")
    w.install_native_views(conn, force=True)
    conn.execute("UPDATE _coding_agent_source_visibility SET visible = 1")
    conn.commit()
    return conn


def _lines(conn, view, session):
    return [n for n, in conn.execute(f"SELECT line FROM {view} WHERE session_id = ? ORDER BY line", (session,))]



def test_a_compaction_repeats_nothing(quiet, tmp_path):
    lines = [
        lane._line("user", "u1", "choose Qdrant", origin={"kind": "human"}),
        lane._line("assistant", "u2", CALL),
        lane._line("assistant", "u3", CALL, copyOf="u2"),                       # copied forward
        lane._line("user", "u4", "choose Qdrant\n", rowSource="hook"),          # kept by a hook, with a new time
        lane._line("user", "u5", "Stop hook feedback: not done", rowSource="hook"),  # a hook's own words
        lane._line("assistant", "u6", CALL, copyOf="never-written"),            # its original is not here
        lane._line("user", "u7", "choose Qdrant", origin={"kind": "human"}),    # typed again
    ]
    conn = _load(tmp_path, (A, lines))
    every = [n for n, in conn.execute("SELECT line_number FROM _raw_entries ORDER BY 1")]
    assert len(every) == 7
    kept = [every[i] for i in (0, 1, 4, 5, 6)]
    assert _lines(conn, "transcript", A) == kept
    assert _lines(conn, "tool_uses", A) == [every[1], every[5]]
    assert [k for k, in conn.execute("SELECT kind FROM _types_repeat ORDER BY line_number")] == ["copy", "kept"]


def test_a_prompt_typed_while_the_agent_worked_is_repeated_too(quiet, tmp_path):
    typed = {"type": "attachment", "timestamp": "2026-12-22T08:00:00Z", "cwd": "/p",
             "attachment": {"type": "queued_command", "prompt": "wait, use the other one", "commandMode": "prompt", "origin": {"kind": "human"}}}
    lines = [lane._line("user", "u1", "start"), json.dumps({**typed, "uuid": "q1"}) + "\n", json.dumps({**typed, "uuid": "q2", "copyOf": "q1"}) + "\n"]
    conn = _load(tmp_path, (A, lines))
    assert [c for c, in conn.execute("SELECT content FROM transcript ORDER BY line")] == ["start", "wait, use the other one"]


def test_a_branch_begins_where_it_left_its_parent(quiet, tmp_path):
    parent = [lane._line("user", "p1", "start"), lane._line("assistant", "p2", CALL)]
    own = lane._line("user", "b1", "another way")
    took = lambda sid: [json.dumps({**json.loads(x), "forkedFrom": {"sessionId": sid, "messageUuid": u}}) + "\n" for x, u in zip(parent, ("p1", "p2"))]
    conn = _load(tmp_path, (A, parent), (B, [*took(A), own]), (C, [*took("gone"), own]))
    first = _lines(conn, "transcript", A)
    assert len(first) == 2 and len(_lines(conn, "tool_uses", A)) == 1
    assert len(_lines(conn, "transcript", B)) == 1 and _lines(conn, "tool_uses", B) == []
    assert len(_lines(conn, "transcript", C)) == 3 and len(_lines(conn, "tool_uses", C)) == 1      # the parent is not held


def test_a_session_read_as_it_grows_marks_the_same_lines(quiet, tmp_path):
    lines = [lane._line("user", "u1", "one"), lane._line("assistant", "u2", CALL), lane._line("assistant", "u3", CALL, copyOf="u2"), lane._line("user", "u4", "one", rowSource="hook")]
    conn = lane._cell(tmp_path / "c.db")
    path = tmp_path / f"{A}.jsonl"
    for n in range(1, 5):
        path.write_text("".join(lines[:n]))
        lane._sync(conn, path)
    assert [k for k, in conn.execute("SELECT kind FROM _types_repeat ORDER BY line_number")] == ["copy", "kept"]


def _new(folder, name):
    (folder / name).mkdir()
    return folder / name


def _back(text):
    return [{"type": "tool_result", "tool_use_id": "t1", "content": text}]


def test_a_result_that_comes_after_the_copy_stays_on_the_call(quiet, tmp_path):
    lines = [lane._line("assistant", "u1", CALL), lane._line("assistant", "u2", CALL, copyOf="u1"), lane._line("user", "u3", _back("OUTPUT"))]
    for step in (3, 1):                                        # in one reading, and line by line
        folder = tmp_path / str(step)
        folder.mkdir()
        conn, path = lane._cell(folder / "c.db"), folder / f"{A}.jsonl"
        for n in range(step, 4):
            path.write_text("".join(lines[:n]))
            lane._sync(conn, path)
        conn.execute("CREATE TABLE IF NOT EXISTS _meta(key TEXT PRIMARY KEY, value TEXT)")
        w.install_native_views(conn, force=True)
        conn.execute("UPDATE _coding_agent_source_visibility SET visible = 1")
        assert conn.execute("SELECT tool_result FROM tool_uses").fetchall() == [("OUTPUT",)], step


def _branch(sid, lines, uuids):
    return [json.dumps({**json.loads(x), "forkedFrom": {"sessionId": sid, "messageUuid": u}}) + "\n" for x, u in zip(lines, uuids)]


def test_a_branch_is_measured_against_the_lines_its_parent_holds(quiet, tmp_path):
    parent = [lane._line("user", "p1", "start"), lane._line("user", "p2", "go on")]
    took = _branch(A, parent, ("p1", "p2"))
    before = _load(_new(tmp_path, "x"), (B, took), (A, parent))      # the branch is read first
    assert len(_lines(before, "transcript", A)) == 2 and _lines(before, "transcript", B) == []
    part = _load(_new(tmp_path, "y"), (A, parent[:1]), (B, took))    # only the first line of the parent is held
    assert len(_lines(part, "transcript", A)) == 1 and len(_lines(part, "transcript", B)) == 1


def test_what_a_hook_says_twice_was_said_twice_and_a_prompt_with_a_picture_once(quiet, tmp_path):
    shown = [{"type": "text", "text": "look at this"}, {"type": "image", "source": {"type": "base64", "data": "AA=="}}]
    lines = [lane._line("user", "u1", "Stop hook feedback: not done", rowSource="hook"), lane._line("user", "u2", "Stop hook feedback: not done", rowSource="hook"),
             lane._line("user", "u3", shown), lane._line("user", "u4", shown, rowSource="hook"),
             lane._line("assistant", "u5", CALL, copyOf={"odd": 1})]
    conn = _load(tmp_path, (A, lines))
    said = [c.split("\n")[0] for c, in conn.execute("SELECT content FROM transcript WHERE type = 'user' ORDER BY line")]
    assert said[:2] == ["Stop hook feedback: not done"] * 2 and sum("look at this" in s for s in said) == 1
    assert len(_lines(conn, "tool_uses", A)) == 1


def test_a_repeat_is_shown_while_its_original_does_not_stand(quiet, tmp_path):
    lines = [lane._line("user", "u1", "keep this"), lane._line("user", "u2", "keep this", rowSource="hook"),
             lane._line("assistant", "u3", [{"type": "text", "text": "done"}]), lane._line("assistant", "u4", [{"type": "text", "text": "done"}], copyOf="u3")]
    conn = _load(tmp_path, (A, lines))
    shown = lambda: [c for c, in conn.execute("SELECT content FROM transcript WHERE branch_id = 0 ORDER BY line")]
    assert shown() == ["keep this", "done"]
    first = conn.execute("SELECT original FROM _types_repeat ORDER BY line_number").fetchall()
    conn.execute("UPDATE _types_message SET branch_id = 1 WHERE chunk_id = ?", first[0])      # a rewind replaces the original
    assert shown() == ["keep this", "done"]
    conn.execute("DELETE FROM _types_message WHERE chunk_id = ?", first[1])                   # the original never became a row
    assert shown() == ["keep this", "done"]
