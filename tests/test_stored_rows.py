"""What a line holds is stored in full: each call has a row, a command names only
its own files, and a session knows its folder."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import test_session_lane as lane
from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.compile.soft_detect import detect_file_ops
from flex.modules.claude_code.manage import repair_results, repair_stored

quiet = lane.quiet
SID = "dddddddd-2222-3333-4444-555555555555"


def _use(name, tid, **given):
    return {"type": "tool_use", "id": tid, "name": name, "input": given}


def _back(tid, text, **more):
    return {"type": "tool_result", "tool_use_id": tid, "content": text, **more}


SAY = {"type": "text", "text": "Now the sweep"}
THINK = {"type": "thinking", "thinking": "hm"}
LINES = [
    lane._line("user", "u1", "go"),
    lane._line("assistant", "u2", [THINK, SAY, _use("Bash", "t1", command="cat /etc/hosts"), _use("Edit", "t2", file_path="/p/a.py", old_string="a", new_string="b")]),
    lane._line("user", "u3", [_back("t2", "edited")]),
    lane._line("user", "u4", [_back("t1", "127.0.0.1", is_error=True)], toolUseResult={"stdout": "127"}),
    lane._line("assistant", "u5", [_use("Bash", "t3", command="rm /p/old"), _use("Read", "t4", file_path="/p/b.py")]),
    lane._line("user", "u6", [_back("t3", "gone"), _back("t4", "body")]),
    lane._line("assistant", "u7", [THINK, _use("Bash", "t5", command="ls")]),
    lane._line("assistant", "u8", [_use("Bash", "t6", command="pwd")]),
]


def _load(folder, lines=LINES, one_at_a_time=False):
    folder.mkdir()
    conn = lane._cell(folder / "c.db")
    path = folder / f"{SID}.jsonl"
    for n in range(1 if one_at_a_time else len(lines), len(lines) + 1):
        path.write_text("".join(lines[:n]))
        lane._sync(conn, path)
    conn.execute("CREATE TABLE IF NOT EXISTS _meta(key TEXT PRIMARY KEY, value TEXT)")
    w.install_native_views(conn, force=True)
    conn.execute("UPDATE _coding_agent_source_visibility SET visible = 1")
    conn.commit()
    conn.isolation_level = None
    return conn


def _uses(conn):
    return [(r[0].split("_")[1], *r[1:]) for r in conn.execute(
        "SELECT id, tool_use_id, name, file_path, tool_result, is_error FROM tool_uses ORDER BY line, id")]


CALLS = [("2:2", "t1", "Bash", None, "127.0.0.1", 1), ("2:3", "t2", "Edit", "/p/a.py", "edited", 0),
         ("5", "t3", "Bash", None, "gone", 0), ("5:1", "t4", "Read", "/p/b.py", "body", 0),
         ("7", "t5", "Bash", None, None, 0), ("8", "t6", "Bash", None, None, 0)]


@pytest.mark.parametrize("apart", [False, True])
def test_every_call_has_a_row_wherever_it_stands_on_its_line(quiet, apart):
    conn = _load(quiet / "new", one_at_a_time=apart)
    assert _uses(conn) == CALLS
    assert conn.execute("SELECT content, content_type, name FROM transcript WHERE id = ?", (SID + "_2",)).fetchone() == ("Now the sweep", "text", None)
    assert conn.execute("SELECT chunk_id, inferred_op FROM _edges_soft_ops ORDER BY 1").fetchall() == [(SID + "_2:2", "read"), (SID + "_5", "delete")]


def test_the_repair_gives_old_rows_the_shape_of_new_ones(quiet, monkeypatch):
    new = lane._rows(_load(quiet / "new"))
    with monkeypatch.context() as m:                # how lines were stored before
        m.setattr(w, "call_chunk_id", lambda line_id, content, k: line_id)
        old = _load(quiet / "old")
    assert len(_uses(old)) < len(CALLS)
    assert repair_stored.calls(old, dry_run=True) == {"sessions": 1, "lines": 2}
    repair_stored.calls(old)
    assert _uses(old) == CALLS
    got = lane._rows(old)
    # Sections of a file already cut stay under the line they were cut from.
    for table in ("_raw_chunks", "_edges_source", "_types_message", "_enrich_chunk_rollup", "_enrich_observations", "_raw_sources",
                  "_edges_tool_ops", "_edges_soft_ops", "_edges_raw_content", "_raw_content"):
        drop = lambda rows: [r for r in rows if ":fb:" not in r]
        assert drop(got[table]) == drop(new[table]), table
    assert repair_stored.calls(old) == {"sessions": 0, "lines": 0, "calls": 0}


def test_a_calls_rollup_is_whole_when_it_is_stored(quiet):
    conn = _load(quiet / "new")
    from flex.modules.claude_code.manage.chunk_rollup import rebuild_chunk_rollup
    kept = conn.execute("SELECT chunk_id, type, ext FROM _enrich_chunk_rollup ORDER BY 1").fetchall()
    assert (SID + "_2:3", "tool_call", "py") in kept
    rebuild_chunk_rollup(conn)
    assert conn.execute("SELECT chunk_id, type, ext FROM _enrich_chunk_rollup ORDER BY 1").fetchall() == kept


def test_the_older_repair_leaves_calls_that_share_a_line_alone(quiet):
    conn = _load(quiet / "new")
    before = lane._rows(conn)
    repair_results.repair(conn, [SID])
    assert lane._rows(conn) == before


def test_a_session_with_no_folder_gets_its_first_calls(quiet):
    conn = _load(quiet / "new")
    conn.execute("UPDATE _raw_sources SET primary_cwd = NULL")
    conn.execute("UPDATE _edges_tool_ops SET cwd = '/later' WHERE chunk_id > ?", (SID + "_5",))
    assert repair_stored.folders(conn, dry_run=True) == repair_stored.folders(conn) == {"sessions": 1}
    assert conn.execute("SELECT primary_cwd FROM _raw_sources").fetchall() == [("/p",)]


def test_files_are_read_again_from_the_command(quiet):
    conn = _load(quiet / "new")
    conn.execute("UPDATE _edges_soft_ops SET file_path = '/p/words'")
    assert repair_stored.files(conn)["changed"] == 2
    assert conn.execute("SELECT file_path FROM _edges_soft_ops ORDER BY 1").fetchall() == [("/etc/hosts",), ("/p/old",)]
    assert "changed" not in repair_stored.files(conn)


@pytest.mark.parametrize("command, found", [
    ("flexsql x \"SELECT sum(b.timestamp-a.t>3600) FROM t WHERE b.line>a.l\"", []),
    ("git commit -m 'rm the old file, cp our notes > or we'", []),
    ("ls 2>/dev/null >&2 | wc -l", []),
    ("cat > /p/x.py <<'EOF'\nrm /p/y\nif a > b.c:\nEOF\ncat z.txt", [("write", "/p/x.py"), ("read", "/w/z.txt")]),
    ("cd /srv && rm a.txt; (cd sub; touch b); cp 'c d' e", [("delete", "/srv/a.txt"), ("write", "/srv/sub/b"), ("copy", "/srv/e")]),
    ("cd $DIR && rm a.txt && rm /abs", [("delete", "/abs")]),
    ("sudo -n rm -rf /p/a /p/b", [("delete", "/p/a"), ("delete", "/p/b")]),
    ("bash -c 'mv one two'", [("move", "/w/two"), ("delete", "/w/one")]),
    ("sed -i 's/a>b/c/' f.py; sed -n '1,5p' g.py", [("edit", "/w/f.py"), ("read", "/w/g.py")]),
    ("grep -A 5 'rm x' /p/f | tee -a log.txt >> all.txt", [("read", "/p/f"), ("edit", "/w/log.txt"), ("edit", "/w/all.txt")]),
    ("[[ $a > b ]] && echo $(cat /p/in) # rm /p/no", [("read", "/p/in")]),
    ("rm $X /p/*.tmp \"unclosed", []),
    ("head -n 40 f 40", [("read", "/w/f")]),
])
def test_a_command_names_only_the_files_it_touches(command, found):
    assert sorted((o.inferred_op, o.file_path) for o in detect_file_ops(command, "/w")) == sorted(found)
