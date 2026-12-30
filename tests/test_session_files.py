"""What Claude Code writes beside a session is stored whole, and past results find their calls."""
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import test_session_lane as lane
from flex.modules.claude_code.compile import session_files as sf
from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.manage import repair_results

SID = lane.SID
quiet = lane.quiet


def _home(top):
    session = top / "projects" / "-p" / SID
    files = {
        session / "tool-results" / "b1.txt": b"all of a large output\n",
        session / "tool-results" / "rows.jsonl": b'{"type":"user"}\n',
        session / "tool-results" / "shot.png": b"\x89PNG\xff\x00",
        session / "subagents" / "agent-a1.meta.json": b'{"agentType":"Explore","description":"look","toolUseId":"t0","spawnDepth":1}',
        session / "subagents" / "workflows" / "wf_1" / "journal.jsonl": b"{}\n",
        session / "workflows" / "scripts" / "s.js": b"run()",
        top / "projects" / "-p" / "memory" / "MEMORY.md": b"note",
        top / "file-history" / SID / "0a1b@v1": b"before the edit",
        top / "paste-cache" / "ab.txt": b"pasted",
    }
    never = [top / ".credentials.json", top / "settings.json", top / "sessions" / "1.key", top / "jobs" / "x.key",
             top / "projects" / "-p" / "cache" / "big.json"]
    for path, data in {**files, **{p: b"no" for p in never}}.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    (session / "tool-results" / "link.txt").symlink_to(top / ".credentials.json")
    (top / "projects" / "-p" / f"{SID}.jsonl").write_text("".join(lane._session(2)))
    (top / "history.jsonl").write_text(json.dumps({"display": "fix it", "timestamp": 1797900000000, "sessionId": SID}) + "\n{half")
    return files


def test_every_file_is_stored_whole_once_and_no_secret_is(quiet, tmp_path):
    home = tmp_path / "home"
    files = _home(home)
    conn = lane._cell(tmp_path / "c.db")
    assert sf.scan_session_files(conn, [home])["files"] == len(files)
    stored = {p: b if isinstance(b, bytes) else b.encode() for p, b in conn.execute(
        "SELECT f.path, c.content FROM _raw_session_files f JOIN _raw_content c ON c.hash = f.content_hash")}
    assert stored == {str(p): d for p, d in files.items()}
    assert conn.execute("SELECT line_number, session_id, timestamp FROM _raw_history").fetchall() == [(1, SID, 1797900000)]
    assert sf.scan_session_files(conn, [home]) == {"files": 0, "bytes": 0}


def test_a_changed_file_is_read_again_and_a_deleted_one_kept(quiet, tmp_path):
    home = tmp_path / "home"
    files = _home(home)
    conn = lane._cell(tmp_path / "c.db")
    sf.scan_session_files(conn, [home])
    log = next(p for p in files if p.name == "journal.jsonl")
    log.write_text("{}\n{}\n")
    next(p for p in files if p.name == "b1.txt").unlink()
    assert sf.scan_session_files(conn, [home])["files"] == 1
    assert conn.execute("SELECT count(*) FROM _raw_session_files").fetchone()[0] == len(files)


def test_an_output_is_stored_with_the_lines_that_name_it(quiet, monkeypatch):
    _home(quiet)
    monkeypatch.setattr(w, "CLAUDE_PROJECTS", quiet / "projects")
    out = quiet / "projects" / "-p" / SID / "tool-results" / "b1.txt"
    for path in out.parent.iterdir():
        os.utime(path, (time.time() - (5 if path == out else 7200),) * 2, follow_symlinks=False)
    conn = lane._cell(quiet / "c.db")
    assert w.sync_session_paths(conn, [quiet / "projects" / "-p" / f"{SID}.jsonl"], {}, {})["failed"] == 0
    assert conn.execute("SELECT name FROM _raw_session_files").fetchall() == [("b1.txt",)]


def test_an_output_that_is_json_lines_is_not_a_session(quiet, monkeypatch):
    _home(quiet)
    monkeypatch.setattr(w, "CLAUDE_PROJECTS", quiet / "projects")
    conn = lane._cell(quiet / "c.db")
    w.scan_sessions(conn, {}, {})
    assert conn.execute("SELECT DISTINCT source_id FROM _raw_entries").fetchall() == [(SID,)]


def test_a_second_accounts_sessions_are_read(quiet, set_setting, tmp_path_factory):
    other = tmp_path_factory.mktemp("other")
    _home(other)
    set_setting("claude_homes", [str(other)])
    conn = lane._cell(quiet / "c.db")
    w.scan_sessions(conn, {}, {})
    assert conn.execute("SELECT count(*) FROM _raw_sources").fetchone()[0] == 1


def test_an_account_that_links_its_projects_is_read_for_the_rest(quiet, monkeypatch, set_setting, tmp_path_factory):
    main, swap = tmp_path_factory.mktemp("main"), tmp_path_factory.mktemp("swap")
    files = _home(main)
    account = swap / "1-someone"
    (account / "file-history" / SID).mkdir(parents=True)
    (account / "file-history" / SID / "ff@v1").write_text("only here")
    for name in ("projects", "tasks", "history.jsonl"):
        (account / name).symlink_to(main / name)
    monkeypatch.setattr(w, "CLAUDE_PROJECTS", main / "projects")
    set_setting("claude_homes", [str(swap / "*")])
    conn = lane._cell(quiet / "c.db")
    w.scan_sessions(conn, {}, {})
    assert w.scan_beside_sessions(conn)["files"] == len(files) + 1
    assert conn.execute("SELECT DISTINCT path FROM _raw_history").fetchall() == [(str(main / "history.jsonl"),)]
    assert not conn.execute("SELECT 1 FROM _ingest_debt").fetchall() if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE name = '_ingest_debt'").fetchone() else True


def test_the_unread_one_of_two_differing_files_is_kept_whole(quiet):
    conn = lane._cell(quiet / "c.db")
    for folder, lines in (("a", lane._session(2)), ("b", lane._session(1, tag="other"))):
        (quiet / folder).mkdir()
        (quiet / folder / f"{SID}.jsonl").write_text("".join(lines))
        lane._sync(conn, quiet / folder / f"{SID}.jsonl")
    [(path, body)] = conn.execute("SELECT f.path, c.content FROM _raw_session_files f JOIN _raw_content c ON c.hash = f.content_hash")
    assert path == str(quiet / "b" / f"{SID}.jsonl") and body == "".join(lane._session(1, tag="other"))


def test_past_results_go_back_on_their_calls(quiet):
    path = quiet / f"{SID}.jsonl"
    path.write_text("".join(lane._session()))
    conn = lane._cell(quiet / "c.db")
    lane._sync(conn, path)
    q = ("SELECT e.chunk_id, e.role, e.content_hash, o.success FROM _edges_raw_content e "
         "JOIN _edges_tool_ops o ON o.chunk_id = e.chunk_id ORDER BY 1, 2, 3")
    whole = conn.execute(q).fetchall()
    calls = [r[0] for r in conn.execute("SELECT chunk_id FROM _edges_tool_ops ORDER BY chunk_id")][::2]
    for chunk in calls:
        conn.execute("DELETE FROM _edges_raw_content WHERE chunk_id = ? AND role IN ('output', 'status')", (chunk,))
        conn.execute("UPDATE _edges_tool_ops SET success = 1 WHERE chunk_id = ?", (chunk,))
    conn.commit()
    conn.isolation_level = None
    assert repair_results.repair(conn, dry_run=True)["results"] == len(calls)
    assert repair_results.repair(conn, pause=0)["results"] == len(calls)
    assert conn.execute(q).fetchall() == whole
    assert repair_results.repair(conn, pause=0)["bytes"] == 0
