"""A long history is loaded and embedded newest first, and never holds up a new message."""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

import test_session_lane as lane
from flex import first_history as fh
from flex import lifecycle_jobs, settings
from flex.compile import embed as order
from flex.compile.windows import ensure_window_table
from flex.modules.claude_code.compile import session_files, worker as w
from test_long_texts_in_pieces import LONG, Model
from test_session_lane import quiet  # noqa: F401  (a fixture)

ROOT = Path(__file__).resolve().parents[1]
MONTH = 31 * 86400
NOW = 1_796_000_000          # 29 November 2026


def _sid(n):
    return f"{n:08d}-2222-3333-4444-555555555555"


def _history(folder, count, turns=2):
    """Session files, each a day older than the one before."""
    for n in range(count):
        path = folder / f"{_sid(n)}.jsonl"
        path.write_text("".join(lane._session(turns, tag=f"s{n}_")))
        os.utime(path, (NOW - n * 86400, NOW - n * 86400))


# ── loading ──

def test_the_newest_session_is_loaded_first_and_a_pass_cut_short_goes_on(quiet):
    _history(quiet, 6)
    conn, loaded = lane._cell(quiet / "c.db"), []
    for _ in range(6):
        stats = w.scan_sessions(conn, {}, {}, deadline=time.time() - 1)
        assert stats["deadline_hit"] == 1
        loaded.append(conn.execute("SELECT session_id FROM _session_file_state ORDER BY rowid DESC").fetchone()[0])
    assert loaded == [_sid(n) for n in range(6)]
    assert "deadline_hit" not in w.scan_sessions(conn, {}, {}, deadline=time.time() - 1)
    whole = lane._cell(quiet / "whole.db")
    w.scan_sessions(whole, {}, {})
    assert lane._rows(conn) == lane._rows(whole)


def test_a_load_cut_short_is_still_owed(quiet, monkeypatch):
    _history(quiet, 2)
    lane._cell(quiet / "c.db").close()
    cell = {"name": "claude_code", "cell_type": "claude-code", "path": str(quiet / "c.db")}
    monkeypatch.setattr(lifecycle_jobs, "LOAD_BUDGET_S", -1)
    assert lifecycle_jobs._reconcile(cell, "reconcile")["deadline_hit"] == 1
    monkeypatch.setattr(lifecycle_jobs, "LOAD_BUDGET_S", 60)
    assert not lifecycle_jobs._reconcile(cell, "reconcile")["deadline_hit"]


def test_a_new_database_can_be_loaded_the_moment_it_is_registered(quiet, monkeypatch):
    home, seen = quiet / "flex-home", []
    monkeypatch.setattr(w, "FLEX_HOME", home)
    monkeypatch.setattr(w, "resolve_cell", lambda name: None)
    _history(quiet, 1)

    def register(name, path, **more):
        seen.append(lifecycle_jobs._reconcile({"name": name, "cell_type": more["cell_type"], "path": path}, "reconcile"))

    monkeypatch.setattr(w, "register_cell", register)
    path = w.bootstrap_claude_code_cell()
    assert seen[0]["synced"] == 1
    assert sqlite3.connect(path).execute("SELECT 1 FROM sqlite_master WHERE name = 'idx_raw_entries_kind'").fetchone()


def test_a_new_message_does_not_wait_for_the_load(quiet, monkeypatch):
    _history(quiet, 60, turns=150)
    live = quiet / f"{_sid(999)}.jsonl"
    live.write_text("")
    os.utime(live, (1, 1))                      # the load would come to it last
    lane._cell(quiet / "c.db").close()
    done = threading.Event()

    def load():
        conn = sqlite3.connect(quiet / "c.db", timeout=30)
        w.scan_sessions(conn, {}, {})
        done.set()

    threading.Thread(target=load, daemon=True).start()
    conn, waits = sqlite3.connect(quiet / "c.db", timeout=30), []
    n = 0
    while not done.is_set() and n < 40:
        with open(live, "a") as f:
            f.write(lane._line("user", f"new{n}", f"a new message {n}"))
        began = time.time()
        w.sync_session_paths(conn, [live], {}, {})
        waits.append(time.time() - began)
        n += 1
        time.sleep(0.05)
    assert waits and max(waits) < 5
    done.wait(120)
    assert conn.execute("SELECT count(*) FROM _raw_chunks WHERE content LIKE 'a new message%'").fetchone()[0] == n


def test_the_prompt_history_is_left_out_when_the_person_says_so(quiet, monkeypatch):
    home = quiet / "home"
    (home / "paste-cache").mkdir(parents=True)
    (home / "paste-cache" / "a.txt").write_text("pasted")
    (home / "plans").mkdir()
    (home / "plans" / "p.md").write_text("a plan")
    (home / "history.jsonl").write_text('{"display":"typed","timestamp":1,"sessionId":"s"}\n')
    get = settings.get
    monkeypatch.setattr(settings, "get", lambda name, *a, **k: False if name == "prompt_history" else get(name, *a, **k))
    conn = lane._cell(quiet / "c.db")
    session_files.scan_session_files(conn, [home])
    assert [r[0] for r in conn.execute("SELECT name FROM _raw_session_files")] == ["p.md"]
    assert conn.execute("SELECT count(*) FROM _raw_history").fetchone()[0] == 0
    monkeypatch.setattr(settings, "get", get)
    session_files.scan_session_files(conn, [home])
    assert conn.execute("SELECT count(*) FROM _raw_history").fetchone()[0] == 1


# ── the order of embedding ──

ROWS = [        # id, type, text, days ago; made 10 days ago
    ("new_call", "tool_call", "call", 1), ("new_long", "assistant", LONG, 2), ("new_said", "user_prompt", "said", 3),
    ("m1_call", "tool_call", "call", 32), ("m1_said", "assistant", "said", 40), ("m1_long", "user_prompt", LONG, 35),
    ("m2_said", "user_prompt", "said", 70), ("m2_call", "tool_call", "call", 65), ("dateless", "assistant", "x", None)]
ORDER = ["new_call", "new_said", "new_long", "m1_said", "m1_long", "m1_call", "m2_said", "m2_call", "dateless"]


@pytest.fixture
def cell(tmp_path, monkeypatch):
    monkeypatch.setattr(order, "made_at", lambda db: NOW - 10 * 86400)
    monkeypatch.setattr(w, "LONG_TEXT_CHARS", 200)
    monkeypatch.setenv("FLEX_EMBED_SERVICE_ONLY", "1")
    path, model, made = tmp_path / "c.db", Model(), []
    db = sqlite3.connect(path)
    db.executescript("""CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
        CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, embedding BLOB);
        CREATE TABLE _types_message (chunk_id TEXT PRIMARY KEY, type TEXT);
        CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO _meta VALUES ('vec:model', 'nomic-v1.5-fp32'), ('embedding_dim', '768');""")
    ensure_window_table(db)
    for i, kind, text, ago in ROWS:
        db.execute("INSERT INTO _raw_chunks VALUES (?,?,NULL,?)", (i, f"{i} {text}", ago and NOW - ago * 86400))
        db.execute("INSERT INTO _types_message VALUES (?,?)", (i, kind))
    db.commit()

    def note(text, start=0):
        if not start:
            made.append(text.split()[0])

    def whole(texts, return_windows=False, **_):
        [note(t) for t in texts]
        return model.encode(texts, matryoshka_dim=768, return_windows=return_windows)

    def ranged(text, start, count, *, dim, **_):
        note(text, start)
        return model.encode(text, matryoshka_dim=dim, window_range=(start, count))

    from flex import semantic_client
    monkeypatch.setattr(semantic_client, "encode_via_service", whole)
    monkeypatch.setattr(semantic_client, "encode_window_range", ranged)
    monkeypatch.setattr(fh, "_path_of", lambda database: path)
    return SimpleNamespace(db=db, path=path, model=model, made=made,
                           turn=lambda **k: w._batch_embed_chunks(db, batch_size=64, quiet=True, deadline=time.time() + 60, **k))


def test_new_messages_then_the_newest_month_then_what_was_said(cell):
    tally = {}
    assert cell.turn(tally=tally) == len(ROWS)
    assert cell.made == ORDER
    assert tally["texts"] == len(ROWS)


def test_milliseconds_and_text_dates_are_read(cell):
    cell.db.execute("UPDATE _raw_chunks SET timestamp = timestamp * 1000")
    assert cell.turn() == len(ROWS) and cell.made == ORDER


def test_the_pace_gives_the_time_left(cell):
    lifecycle_jobs._keep_pace(cell.db, 300, {"texts": 10, "chars": 100})
    assert fh._time_left(cell.db, 5) is None                    # five minutes are not enough
    lifecycle_jobs._keep_pace(cell.db, 300, {"texts": 10, "chars": 100})
    chars = cell.db.execute("SELECT sum(length(content)) FROM _raw_chunks").fetchone()[0]
    assert fh._time_left(cell.db, 5) == pytest.approx(chars * 600 / 200, abs=2)


# ── Modal ──

class Remote:
    """Stands in for the person's account: the same model, and a record of what was sent."""

    def __init__(self, model, seconds=1.0, spoil=0.0, fail=()):
        self.model, self.seconds, self.spoil, self.fail, self.sent = model, seconds, spoil, set(fail), []

    __enter__ = lambda self: self
    __exit__ = lambda self, *e: None

    def send(self, texts, window):
        self.sent.append(list(texts))
        return len(self.sent) - 1

    def answer(self, call):
        if call in self.fail:
            raise TimeoutError("no answer")
        pooled, windows = self.model.encode(self.sent[call], matryoshka_dim=768, return_windows=True)
        return {"vectors": pooled + self.spoil * np.random.default_rng(1).normal(size=pooled.shape),
                "windows": {i: v for i, v in enumerate(windows) if len(v) > 1}, "seconds": self.seconds}


REAL_ANSWER = Remote.answer


def _embed(cell, remote, limit=100):
    here = lambda texts, **k: cell.model.encode(texts, matryoshka_dim=768, **k)
    return fh.embed(limit, remote=remote, encode_here=here, say=lambda line: None)


def test_a_run_embeds_everything_once_as_the_worker_would(cell, monkeypatch):
    monkeypatch.setattr(fh, "BATCH_TEXTS", 2)
    remote = Remote(cell.model)
    result = _embed(cell, remote)
    assert (result["embedded"], result["left"], result["stopped_by_limit"]) == (len(ROWS), 0, False)
    sent = [t.split()[0] for batch in remote.sent[1:] for t in batch]       # the first is the check
    assert len(sent) == len(set(sent)) == len(ROWS)
    assert sent[:3] == ["new_call", "new_long", "new_said"] and sent[-1] == "dateless"
    there = dict(cell.db.execute("SELECT id, embedding FROM _raw_chunks"))
    windows = cell.db.execute("SELECT * FROM _raw_chunk_windows ORDER BY 1, 2").fetchall()
    cell.db.executescript("UPDATE _raw_chunks SET embedding = NULL; DELETE FROM _raw_chunk_windows;")
    cell.turn()
    assert there == dict(cell.db.execute("SELECT id, embedding FROM _raw_chunks"))
    assert windows == cell.db.execute("SELECT * FROM _raw_chunk_windows ORDER BY 1, 2").fetchall() and windows


def test_the_limit_stops_it_and_the_worker_does_the_rest(cell, monkeypatch):
    monkeypatch.setattr(fh, "BATCH_TEXTS", 2)
    cell.db.execute("UPDATE _raw_chunks SET content = substr(id || ' xxxxxxxxxxxx', 1, 20)")
    cell.db.commit()                                    # texts of one length, so that batches cost the same
    limit = fh._dollars(1000, fh.CARD_AN_HOUR) * 3.5     # the check and two batches, not three
    low = Remote(cell.model, seconds=1000)              # far slower than is reckoned at first
    result = _embed(cell, low, limit)
    assert result["stopped_by_limit"] and result["left"] == len(ROWS) - 4
    assert result["dollars_about"] <= limit
    with pytest.raises(fh.Stop, match="too low"):
        _embed(cell, low, 0.001)
    there = {t.split()[0] for batch in low.sent[1:] for t in batch}
    cell.made.clear()
    assert cell.turn() == result["left"]
    assert not there & set(cell.made) and there | set(cell.made) == {r[0] for r in ROWS}


def test_waiting_for_an_answer_that_never_comes_is_paid_for(cell, monkeypatch):
    """Modal may bill the whole time a card was held, so it counts toward the limit."""
    clock = [time.time()]
    monkeypatch.setattr(fh, "time", SimpleNamespace(time=lambda: clock[0], sleep=lambda s: None))
    monkeypatch.setattr(fh, "BATCH_TEXTS", 1)
    monkeypatch.setattr(fh, "IN_FLIGHT", 1)
    remote = Remote(cell.model, fail=range(3, 99))
    answer = remote.answer

    def slow(call):
        clock[0] += 300 if call in remote.fail else 1
        return answer(call)

    remote.answer = slow
    limit = fh._dollars(1000, fh.CARD_AN_HOUR)
    result = _embed(cell, remote, limit)
    assert result["stopped_by_limit"] and result["embedded"] == 2
    assert fh._dollars(900, fh.CARD_AN_HOUR) * 0.9 < result["dollars_about"] < limit * 1.9


def test_a_slow_card_is_found_out_by_a_small_first_batch(cell, monkeypatch):
    cell.db.executemany("INSERT INTO _raw_chunks VALUES (?, ?, NULL, ?)", [(f"big{n}", "word " * 10_000, NOW) for n in range(60)])
    cell.db.commit()                            # three million characters
    remote = Remote(cell.model)
    monkeypatch.setattr(Remote, "answer", lambda self, call: {
        **REAL_ANSWER(self, call), "seconds": sum(map(len, self.sent[call])) / 4000})
    limit = fh._dollars(150, fh.CARD_AN_HOUR)
    result = _embed(cell, remote, limit)
    assert result["stopped_by_limit"] and result["embedded"] and result["dollars_about"] <= limit


def test_nothing_is_written_when_the_vectors_differ(cell):
    with pytest.raises(fh.Stop, match="Nothing was written"):
        _embed(cell, Remote(cell.model, spoil=0.1))
    assert cell.db.execute("SELECT count(*) FROM _raw_chunks WHERE embedding IS NOT NULL").fetchone()[0] == 0
    assert _embed(cell, Remote(cell.model))["left"] == 0      # and it can be started again


def test_an_answer_that_is_lost_is_asked_for_again_and_a_dead_account_stops_it(cell):
    assert _embed(cell, Remote(cell.model, fail={1, 2}))["left"] == 0
    cell.db.execute("UPDATE _raw_chunks SET embedding = NULL")
    cell.db.commit()
    with pytest.raises(fh.Stop, match="Nothing comes back"):
        _embed(cell, Remote(cell.model, fail=range(1, 99)))


def test_during_a_run_the_worker_makes_only_what_is_new(cell):
    from flex.core import set_meta
    set_meta(cell.db, order.RUN_KEY, str(time.time()))
    cell.turn()
    assert cell.made == ORDER[:3]
    with pytest.raises(fh.Stop, match="already going"):
        _embed(cell, Remote(cell.model))
    set_meta(cell.db, order.RUN_KEY, "0")
    cell.turn()
    assert cell.made == ORDER


def test_a_text_that_changed_meanwhile_keeps_no_old_vector(cell):
    remote = Remote(cell.model)
    answer = remote.answer

    def changed(call):
        if call == 1:
            with sqlite3.connect(cell.path) as other:
                other.execute("UPDATE _raw_chunks SET content = 'm2_said another' WHERE id = 'm2_said'")
        return answer(call)

    remote.answer = changed
    assert _embed(cell, remote)["left"] == 0
    assert remote.sent[-1] == ["m2_said another"]


def test_without_a_yes_only_the_price_is_told(cell, capsys):
    assert fh.main(["embed"]) == 0
    told = json.loads(capsys.readouterr().out)
    assert told["messages"] == len(ROWS) and "password" in told["tells"]
    assert fh.main(["embed", "--yes"]) == 1
    assert "--limit" in json.loads(capsys.readouterr().out)["error"]


# ── what setup asks ──

@pytest.mark.parametrize("text, was, now", [
    (None, None, 999), ("{}", None, 999), ('{\n    "a": {"b": [1, 2]},\n    "cleanupPeriodDays": 30\n}\n', 30, 999),
    ('{"model": "x"}', None, 999), ('{"cleanupPeriodDays": 99999}', 99999, 99999), ('{"cleanupPeriodDays": 0}', 0, 0),
    ('{"hooks": {"cleanupPeriodDays": 5}}', None, 999), ("{broken", None, None)])
def test_only_the_cleanup_time_is_changed_and_only_with_a_yes(quiet, monkeypatch, text, was, now):
    home = quiet / "home"
    home.mkdir()
    path = home / "settings.json"
    if text is not None:
        path.write_text(text)
    monkeypatch.setattr(fh, "_homes", lambda: [home])
    fh.keep()
    assert (path.read_text() if path.exists() else None) == text
    result = fh.keep(yes=True)["files"][0]
    assert result["was"] == was
    if now is None:
        assert path.read_text() == text and "left" in result
        return
    after, before = json.loads(path.read_text()), json.loads(text or "{}")
    assert after.pop("cleanupPeriodDays") == now
    before.pop("cleanupPeriodDays", None)
    assert after == before
    if text and '"b"' in text:
        assert path.read_text() == text.replace("30", "999")      # not a space moved


def test_the_settings_are_never_readable_by_others_nor_left_half_done(quiet, monkeypatch):
    path = quiet / "settings.json"
    path.write_bytes(b'{\r\n  "env": {"KEY": "secret"}\r\n}\r\n')
    path.chmod(0o600)
    monkeypatch.setattr(fh, "_homes", lambda: [quiet])
    replace, modes = os.replace, []

    def refused(part, target):
        modes.append(os.stat(part).st_mode & 0o777)
        raise PermissionError("in use")

    monkeypatch.setattr(fh.os, "replace", refused)
    before = path.read_bytes()
    with pytest.raises(PermissionError):
        fh.keep(yes=True)
    assert modes == [0o600] and path.read_bytes() == before and not list(quiet.glob("*.flex-part"))
    monkeypatch.setattr(fh.os, "replace", replace)
    fh.keep(yes=True)
    assert path.read_bytes() == before.replace(b"{\r\n", b'{\r\n  "cleanupPeriodDays": 999,\r\n', 1)


def test_a_document_folder_is_not_promised_what_only_sessions_get():
    from flex.watch import refusal_words
    assert "New messages" in refusal_words("/p", "x", 24)
    words = refusal_words("/notes", "x", 24, 900)
    assert "Changes in /notes are found within 15 min" in words and "messages" not in words


def test_what_is_found_and_how_far_it_is(quiet, monkeypatch):
    _history(quiet, 3)
    (quiet / "agent-1.jsonl").write_text("{}\n")
    found = fh.find()
    assert (found["sessions"], found["subagent_sessions"], found["newest"] >= "2026-11-29") == (3, 1, True)
    assert found["disk_needed"] == 2 * found["bytes"]
    monkeypatch.setattr(fh, "_path_of", lambda database: None)
    assert fh.report()["sessions_loaded"] == 0
    (quiet / "agent-1.jsonl").unlink()
    conn = lane._cell(quiet / "c.db")
    monkeypatch.setattr(fh, "_path_of", lambda database: quiet / "c.db")
    w.scan_sessions(conn, {}, {}, deadline=time.time() - 1)
    told = fh.report()
    assert (told["sessions_found"], told["sessions_loaded"], told["with_vector"]) == (3, 1, 0)
    assert told["months_complete"] == [] and "2026-11" in told["months_under_way"]
    w.scan_sessions(conn, {}, {})
    conn.execute("UPDATE _raw_chunks SET embedding = x'00'")
    conn.commit()
    told = fh.report()
    assert told["months_complete"] == ["2026-12"] and not told["months_under_way"] and told["seconds_left"] == 0


# ── when the system will not say what changed ──

REFUSED = """
import sys, time, os, json
from pathlib import Path
from flex import watch
limit = Path("/proc/sys/user/max_inotify_%s" % sys.argv[2])
root = Path(sys.argv[1]); [(root / f"d{i}").mkdir() for i in range(8)]
usual = limit.read_text(); limit.write_text(sys.argv[3])
queue = watch.InvalidationQueue()
s = watch.WatcherSet([watch.WatchRegistration("claude_code", root, "**/*.jsonl")], queue, rebuild_min_s=0.05, rebuild_max_s=0.1)
s.start()
held = lambda: sum(os.path.realpath(f"/proc/self/fd/{f}").endswith("inotify") for f in os.listdir("/proc/self/fd"))
first = s.refused()
for _ in range(20): s.check_health(); time.sleep(0.05)
kept = held()
limit.write_text(usual)
end = time.time() + 10
while s.refused() and time.time() < end: s.check_health(); time.sleep(0.05)
(root / "d1" / "x.jsonl").write_text("{}")
time.sleep(0.8)
print(json.dumps({"first": first, "held": kept, "after": s.refused(), "events": len(queue.drain_ready(time.monotonic()))}))
s.stop()
"""


@pytest.mark.skipif(sys.platform != "linux" or subprocess.run(
    ["unshare", "-Ur", "true"], capture_output=True).returncode != 0 if shutil.which("unshare") else True,
    reason="needs a user namespace")
@pytest.mark.parametrize("what, allowed, words", [("instances", "0", "0 file watchers"), ("watches", "3", "3 watched folders")])
def test_a_refused_folder_is_said_and_followed_again_once_it_can_be(tmp_path, what, allowed, words):
    run = subprocess.run(["unshare", "-Ur", sys.executable, "-c", REFUSED, str(tmp_path), what, allowed],
                         capture_output=True, text=True, cwd=ROOT, timeout=60)
    told = json.loads(run.stdout.splitlines()[-1]) if run.returncode == 0 else pytest.fail(run.stderr[-800:])
    assert words in told["first"][0]["message"] and "Nothing is lost" in told["first"][0]["message"]
    assert told["held"] == 0                    # each try gives back what it took
    assert told["after"] == [] and told["events"] >= 1


def test_a_session_folder_that_is_not_followed_is_checked_every_half_minute():
    from flex.lifecycle_worker import LocalLifecycle
    clock, ran = [1000.0], []
    sessions = {"name": "claude_code", "cell_type": "claude-code", "path": "/x", "active": 1}
    papers = {"name": "papers", "cell_type": "filesystem", "path": "/y", "active": 1, "lifecycle": "watch", "watch_path": "/"}
    life = LocalLifecycle(None, run_job=lambda name, *a: ran.append((clock[0], name)) or {}, now=lambda: clock[0])
    refused = [{"database": "claude_code"}, {"database": "papers"}]
    life.watcher = SimpleNamespace(refused=lambda: refused)
    try:
        for _ in range(130):
            life.step([sessions, papers])
            time.sleep(0.003)
            clock[0] += 1
            if clock[0] == 1100:
                refused.clear()
    finally:
        life.watcher = None
        life.close()
    checks = [t for t, name in ran if name == "claude_code"]
    assert len([t for t in checks if t < 1100]) in (3, 4, 5)
    assert max(b - a for a, b in zip(checks, checks[1:])) <= 33 or checks[-1] < 1100
