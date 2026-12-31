"""A session line is stored whole, once and on its own call, however it arrives."""
import json
import os
import random
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from flex.modules.claude_code.compile import worker as w

ROOT = Path(__file__).resolve().parents[1]
SID = "11111111-2222-3333-4444-555555555555"


def _dump(entry):
    # Claude Code writes its lines without spaces, and characters as they are.
    return json.dumps(entry, separators=(",", ":"), ensure_ascii=False) + "\n"


def _line(kind, uuid, content, **more):
    return _dump({"type": kind, "uuid": uuid, "timestamp": "2026-12-22T08:00:00Z", "cwd": "/p",
                  "message": {"role": kind, "content": content}, **more})


def _session(turns=12, tag=""):
    """Prompts, calls, a logged copy of each request, results, errors, a file read, a snapshot."""
    out = []
    for i in range(turns):
        out.append(_dump({"type": "file-history-snapshot", "messageId": f"p{i}", "snapshot": {
            "messageId": f"p{i}", "trackedFileBackups": {}}}))
        out.append(_line("user", f"c{i}", "a caveat before the prompt"))
        out.append(_line("user", f"p{i}", f"prompt {i} café"))
        call = {"type": "tool_use", "id": f"t{i}", "name": "Read" if i % 3 == 0 else "Bash",
                "input": {"file_path": f"/p/{tag}f{i}.py"} if i % 3 == 0 else {"command": f"echo {i}"}}
        out.append(_line("assistant", f"a{i}", [call]))
        out.append(_line("api-request-blob", f"b{i}", [call]))
        out.append(_line("user", f"r{i}", [{"type": "tool_result", "tool_use_id": f"t{i}",
                         "content": f"     1\tdef {tag}f{i}(): return {i}\n", "is_error": i % 4 == 1}],
                         toolUseResult={"stdout": f"out {i}"}))
        # An update to the snapshot, written ahead of the reply it belongs to.
        out.append(_dump({"type": "file-history-snapshot", "messageId": f"d{i}", "isSnapshotUpdate": True,
                          "snapshot": {"messageId": f"p{i}", "trackedFileBackups": {}, "n": i}}))
        out.append(_line("assistant", f"e{i}", [{"type": "text", "text": f"nearly {i}"}]))
        out.append(_line("assistant", f"d{i}", [{"type": "text", "text": f"done {i}"}]))
    return out


def _cell(path):
    conn = sqlite3.connect(path, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    w._ensure_core_tables(conn)
    w._ensure_content_tables(conn)
    w.ensure_raw_entries(conn)
    w._ensure_session_file_state(conn)
    if w.soma_ensure_tables:
        w.soma_ensure_tables(conn)
    conn.execute("CREATE TABLE IF NOT EXISTS _types_source_warmup (source_id TEXT PRIMARY KEY, is_warmup_only INTEGER)")
    conn.commit()
    return conn


# A snapshot has no time of its own, so its body's first_seen is when it was read.
_UNSTABLE = {"resume_line", "resume_byte", "synced_at", "path", "noted_at", "first_seen", "size", "updated_at"}


def _rows(conn):
    found = {}
    for (t,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' "
                             "AND name NOT LIKE '%_fts%' AND name NOT LIKE '_vector_%'").fetchall():
        cols = [r[1] for r in conn.execute(f'PRAGMA table_info("{t}")') if r[1] not in _UNSTABLE]
        if t == "_edges_soft_ops":
            cols.remove("id")
        found[t] = sorted(map(repr, conn.execute("SELECT %s FROM %s" % (",".join(cols), t)).fetchall()))
    return found


@pytest.fixture
def quiet(monkeypatch, tmp_path):
    monkeypatch.setattr(w, "soma_enrich", None)
    monkeypatch.setattr(w, "soma_insert_edges", None)
    monkeypatch.setattr(w, "CLAUDE_PROJECTS", tmp_path)
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex-home"))     # for the readers it starts
    return tmp_path


def _sync(conn, path):
    return w._sync_one_jsonl(conn, path, {}, {}, time.monotonic())


def _whole(tmp_path, lines):
    (tmp_path / "one").mkdir()
    path = tmp_path / "one" / f"{SID}.jsonl"
    path.write_text("".join(lines))
    conn = _cell(tmp_path / "one.db")
    _sync(conn, path)
    return _rows(conn)


@pytest.mark.parametrize("pieces", ["lines", "bytes"])
def test_arriving_in_pieces_stores_the_same_rows_as_arriving_whole(quiet, pieces):
    lines = _session()
    data = "".join(lines).encode()
    path = quiet / f"{SID}.jsonl"
    conn = _cell(quiet / "split.db")
    rng = random.Random(7)
    with open(path, "ab", buffering=0) as f:
        if pieces == "lines":
            for line in lines:
                f.write(line.encode())
                _sync(conn, path)
        else:
            at = 0
            while at < len(data):
                step = rng.randint(1, 400)
                f.write(data[at:at + step])
                at += step
                _sync(conn, path)
    assert _rows(conn) == _whole(quiet, lines)


def test_a_result_is_stored_on_its_call(quiet):
    path = quiet / f"{SID}.jsonl"
    conn = _cell(quiet / "c.db")
    path.write_text(_line("assistant", "a", [
        {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "x"}}]))
    _sync(conn, path)
    with open(path, "a") as f:
        f.write(_line("user", "r", [{"type": "tool_result", "tool_use_id": "t1", "content": "boom", "is_error": True}]))
    _sync(conn, path)
    assert conn.execute("SELECT c.content, c.tool_name FROM _edges_raw_content e JOIN _raw_content c "
                        "ON c.hash = e.content_hash WHERE e.chunk_id = ? AND e.role = 'output'",
                        (f"{SID}_1",)).fetchall() == [("boom", "Bash")]
    assert conn.execute("SELECT success FROM _edges_tool_ops").fetchone()[0] == 0


def test_a_file_is_fingerprinted_when_its_result_arrives(quiet, monkeypatch):
    seen = []
    monkeypatch.setattr(w, "soma_enrich", lambda c: seen.append((c["tool"], c["file"], c["msg"])) or {})
    path = quiet / f"{SID}.jsonl"
    conn = _cell(quiet / "c.db")
    path.write_text(_line("assistant", "a", [
        {"type": "tool_use", "id": "t1", "name": "Write", "input": {"file_path": "/p/x.py", "content": "1"}}]))
    _sync(conn, path)
    assert seen == []
    with open(path, "a") as f:
        f.write(_line("user", "r", [{"type": "tool_result", "tool_use_id": "t1", "content": "ok"}]))
    _sync(conn, path)
    with open(path, "a") as f:
        f.write(_dump({"type": "attachment", "uuid": "z"}))       # the result is read again
    _sync(conn, path)
    assert seen == [("Write", "/p/x.py", 1)]


def test_a_line_once_cut_short_is_replaced_when_whole(quiet):
    path = quiet / f"{SID}.jsonl"
    conn = _cell(quiet / "c.db")
    whole = _dump({"type": "attachment", "uuid": "x", "text": "all of it"})
    conn.execute("INSERT INTO _raw_entries VALUES (?,1,'_unparsed',NULL,NULL,NULL,?)", (SID, whole[:20]))
    conn.commit()
    path.write_text(whole)
    _sync(conn, path)
    assert conn.execute("SELECT entry_type, content FROM _raw_entries").fetchall() == [("attachment", whole)]


def test_an_unfinished_last_line_waits_and_is_kept_once_its_writer_is_gone(quiet):
    path = quiet / f"{SID}.jsonl"
    conn = _cell(quiet / "c.db")
    first, second = _line("user", "a", "one"), _line("user", "b", "two")
    path.write_text(first + second[:-1])                      # all but the line break
    _sync(conn, path)
    assert conn.execute("SELECT content FROM _raw_entries").fetchall() == [(first,)]
    assert _sync(conn, path)[1] == 0
    os.utime(path, (time.time() - 90,) * 2)
    _sync(conn, path)
    assert conn.execute("SELECT content FROM _raw_entries ORDER BY 1").fetchall() == [(first,), (second[:-1],)]
    assert conn.execute("SELECT count(*) FROM _ingest_debt").fetchone()[0] == 0


def test_a_shrunken_file_is_kept_as_stored_and_noted_once(quiet):
    lines = _session(3)
    path = quiet / f"{SID}.jsonl"
    path.write_text("".join(lines))
    conn = _cell(quiet / "c.db")
    _sync(conn, path)
    before = conn.execute("SELECT count(*) FROM _raw_entries").fetchone()
    path.write_text("".join(lines[-2:]))
    _sync(conn, path)
    path.write_text("".join(lines[-2:]) + "".join(_session(9)))      # grown again: still not read
    _sync(conn, path)
    assert conn.execute("SELECT count(*) FROM _raw_entries").fetchone() == before
    assert conn.execute("SELECT stage FROM _ingest_debt").fetchall() == [("claude_code.session_file_shrank",)]


def test_a_second_file_of_one_session_is_read_only_if_it_continues_the_first(quiet):
    lines = _session(3)
    a, b = quiet / "a" / f"{SID}.jsonl", quiet / "b" / f"{SID}.jsonl"
    a.parent.mkdir()
    b.parent.mkdir()
    a.write_text("".join(lines[:9]))
    conn = _cell(quiet / "c.db")
    _sync(conn, a)
    b.write_text("".join(lines))
    _sync(conn, b)
    assert conn.execute("SELECT count(*) FROM _raw_entries").fetchone()[0] == len(lines)
    _sync(conn, a)                                      # the first one now holds less: nothing to say
    assert conn.execute("SELECT count(*) FROM _ingest_debt").fetchone()[0] == 0
    a.write_text("".join(lines[:9]) + "".join(_session(5)[7:]))
    _sync(conn, a)
    _sync(conn, a)
    assert conn.execute("SELECT count(*) FROM _raw_entries").fetchone()[0] == len(lines)
    assert conn.execute("SELECT stage FROM _ingest_debt").fetchall() == [("claude_code.session_copy_differs",)]


def test_a_database_fault_undoes_the_whole_session(quiet, monkeypatch):
    path = quiet / f"{SID}.jsonl"
    path.write_text("".join(_session(3)))
    conn = _cell(quiet / "c.db")
    real, calls = w.insert_chunk_atom, []

    def full(c, chunk):
        calls.append(1)
        if len(calls) == 4:
            raise sqlite3.OperationalError("database or disk is full")
        return real(c, chunk)

    monkeypatch.setattr(w, "insert_chunk_atom", full)
    assert _sync(conn, path)[2] == 1
    assert conn.execute("SELECT count(*) FROM _raw_chunks").fetchone()[0] == 0
    monkeypatch.setattr(w, "insert_chunk_atom", real)
    _sync(conn, path)
    assert _rows(conn) == _whole(quiet, _session(3))


def test_the_file_is_not_read_again_from_the_top(quiet, monkeypatch):
    lines = _session(20)
    path = quiet / f"{SID}.jsonl"
    path.write_text("".join(lines[:-9]))
    conn = _cell(quiet / "c.db")
    _sync(conn, path)
    line, byte = conn.execute("SELECT resume_line, resume_byte FROM _session_file_state").fetchone()
    assert byte == len("".join(lines[:line]).encode())
    monkeypatch.setattr(w, "LOOK_BACK_BYTES", 300)      # a result's call is still found, further back
    with open(path, "a") as f:
        for x in lines[-9:]:
            f.write(x)
            f.flush()
            _sync(conn, path)
    monkeypatch.setattr(w, "LOOK_BACK_BYTES", 4 << 20)
    assert conn.execute("SELECT count(*) FROM _raw_content WHERE tool_name = 'unknown'").fetchone()[0] == 0


def test_a_long_backlog_in_small_bites_of_bytes(quiet, monkeypatch):
    lines = _session(20)
    path = quiet / f"{SID}.jsonl"
    path.write_text("".join(lines))
    conn = _cell(quiet / "c.db")
    with monkeypatch.context() as mp:
        mp.setattr(w, "SYNC_SLICE_BYTES", 1)
        _sync(conn, path)
    assert _rows(conn) == _whole(quiet, lines)


def test_a_line_that_is_not_an_entry_does_not_stop_its_session(quiet):
    path = quiet / f"{SID}.jsonl"
    conn = _cell(quiet / "c.db")
    path.write_text("null\n" + _line("user", "a", "after it"))
    assert _sync(conn, path)[1] == 1


def test_a_long_backlog_is_stored_in_slices(quiet, monkeypatch):
    lines = _session(20)
    path = quiet / f"{SID}.jsonl"
    path.write_text("".join(lines))
    conn = _cell(quiet / "c.db")
    real, calls = w.sync_session_messages, []
    with monkeypatch.context() as mp:
        mp.setattr(w, "SYNC_SLICE_S", 0.0)
        mp.setattr(w, "sync_session_messages", lambda *a, **k: (calls.append(1), real(*a, **k))[1])
        _sync(conn, path)
    assert len(calls) > 10
    assert _rows(conn) == _whole(quiet, lines)


def test_a_new_session_is_found_while_the_path_listing_is_old(quiet):
    conn = _cell(quiet / "c.db")
    w.find_jsonl("anything", bust_cache=True)
    path = quiet / f"{SID}.jsonl"
    path.write_text("".join(_session(2)))
    assert _sync(conn, path)[1] > 0


CHILD = """
import sys, time
sys.path.insert(0, {root!r})
from pathlib import Path
from flex.modules.claude_code.compile import worker as w
w.soma_enrich = w.soma_insert_edges = None
w.CLAUDE_PROJECTS = Path({projects!r})
import sqlite3
conn = sqlite3.connect({db!r}, timeout=30)
while True:
    w.scan_sessions(conn, {{}}, {{}})
    time.sleep(0.002)
"""


def test_two_readers_and_random_kills_lose_and_repeat_nothing(quiet):
    data = ["".join(_session(40, tag=f"s{i}")).encode() for i in range(3)]
    projects = quiet / "projects"
    projects.mkdir()
    paths = [projects / f"{i}{SID[1:]}.jsonl" for i in range(3)]
    db = quiet / "both.db"
    _cell(db).close()
    code = CHILD.format(root=str(ROOT), projects=str(projects), db=str(db))

    def start():
        return subprocess.Popen([sys.executable, "-c", code], stderr=subprocess.DEVNULL)

    readers, rng = [start(), start()], random.Random(3)
    time.sleep(3)
    kills = 0
    try:
        files = [open(p, "ab", buffering=0) for p in paths]
        at, last_kill = [0] * 3, time.time()
        while any(at[i] < len(data[i]) for i in range(3)):
            for i, f in enumerate(files):
                step = rng.randint(1, 500)
                f.write(data[i][at[i]:at[i] + step])
                at[i] += step
            time.sleep(0.03)
            if time.time() - last_kill > 1.1:
                k = kills % 2
                readers[k].send_signal(signal.SIGKILL)
                readers[k].wait()
                readers[k] = start()
                kills += 1
                last_kill = time.time()
        time.sleep(3)
    finally:
        for r in readers:
            r.kill()
            r.wait()
    assert kills >= 3
    conn = sqlite3.connect(db)
    w.CLAUDE_PROJECTS = projects
    w.scan_sessions(conn, {}, {})
    ref = _cell(quiet / "whole.db")
    w.scan_sessions(ref, {}, {})
    assert _rows(conn) == _rows(ref)
    assert conn.execute("SELECT count(*) FROM _raw_entries").fetchone()[0] == sum(d.count(b"\n") for d in data)


def test_the_lane_stores_a_line_within_a_second(quiet, monkeypatch):
    from flex.session_lane import SessionLane
    from flex.watch import Invalidation, InvalidationQueue
    home = quiet / "home"
    projects = home / ".claude" / "projects" / "-p"
    projects.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    db = quiet / "lane.db"
    _cell(db).close()
    queue, stop = InvalidationQueue(), threading.Event()
    lane = SessionLane("claude_code", db, queue, stopping=stop, log_path=quiet / "lane.log").start()
    read = sqlite3.connect(db)
    path = projects / f"{SID}.jsonl"

    def put(line):
        with open(path, "a") as f:
            f.write(line)
        queue.put(Invalidation("claude_code", path, time.monotonic(), "modified"))
        t = time.monotonic()
        n = sum(1 for _ in open(path))
        while time.monotonic() - t < 20:
            if read.execute("SELECT count(*) FROM _raw_entries").fetchone()[0] == n:
                return time.monotonic() - t
            time.sleep(0.01)
        raise AssertionError((quiet / "lane.log").read_text()[-2000:])

    try:
        lines = _session(4)
        put(lines[1])                                   # the first starts the child
        took = sorted(put(x) for x in lines[2:12])
        assert took[5] < 1.0, took                      # the typical one: on a busy computer one in ten waits longer
        os.killpg(lane.proc.pid, signal.SIGKILL)        # a dead child is replaced
        put(lines[12])
        assert queue.drain_ready(time.monotonic() + 9, skip="claude_code") == []
    finally:
        stop.set()
        lane.thread.join(timeout=5)
    assert not lane.alive and lane.proc is None


def test_the_lane_follows_the_registry(quiet, monkeypatch):
    from flex.lifecycle_worker import LocalLifecycle
    from flex.watch import InvalidationQueue
    monkeypatch.setenv("FLEX_HOME", str(quiet))
    owner = LocalLifecycle(InvalidationQueue())
    cell = {"name": "claude_code", "path": str(quiet / "a.db"), "active": 1}
    owner.ensure_session_lane([cell])
    first = owner.session_lane
    owner.ensure_session_lane([cell])
    assert owner.session_lane is first and first.alive
    owner.ensure_session_lane([{**cell, "path": str(quiet / "b.db")}])
    assert not first.alive and owner.session_lane.cell_path.endswith("b.db")
    monkeypatch.setenv("FLEX_SESSION_LANE", "0")
    owner.ensure_session_lane([cell])
    assert owner.session_lane is None
    owner.pool.shutdown()


def test_no_statement_of_a_sync_reads_a_whole_table(quiet):
    """A scan costs nothing here and minutes under the lock in a real database."""
    path = quiet / f"{SID}.jsonl"
    conn = _cell(quiet / "c.db")
    path.write_text("".join(_session(2)))
    _sync(conn, path)
    asked = set()
    conn.set_trace_callback(asked.add)
    with open(path, "a") as f:
        f.write("".join(_session(4)[18:]))
        f.write(_dump({"type": "file-history-snapshot", "messageId": "not yet",
                       "snapshot": {"messageId": "not yet", "trackedFileBackups": {}}}))
    _sync(conn, path)
    conn.set_trace_callback(None)
    large = ("_raw_chunks", "_types_message", "_raw_entries", "_raw_content", "_edges_raw_content", "_edges_tool_ops")
    scans = []
    for sql in asked:
        if not sql.lstrip().upper().startswith(("SELECT", "UPDATE", "DELETE")):
            continue
        for row in conn.execute("EXPLAIN QUERY PLAN " + sql):
            if row[3].startswith("SCAN") and row[3].split()[1] in large:
                scans.append((row[3], " ".join(sql.split())[:160]))
    assert scans == []
