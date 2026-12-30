"""What copy_vectors.py leaves in Qdrant is what the database holds, whatever happened in between.

Runs against the real service, in a collection of its own that is dropped at the end; skipped where it is not running."""

import json
import os
import signal
import sqlite3
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import numpy as np
import pytest

from flex.retrieve import qdrant_search as qs

from tests.test_qdrant_search import NOW, TEXTS, World, answers, near, pytestmark, unit  # noqa: F401
from tests.test_store_views import _same

COPIER = Path(__file__).resolve().parents[1] / "flexsql" / "qdrant" / "copy_vectors.py"
PYTHON = Path.home() / ".flex" / "qdrant" / "venv" / "bin" / "python"
QDRANT = ("127.0.0.1", 7341)


def rest(method, path, body=None):
    request = urllib.request.Request(f"http://{QDRANT[0]}:{QDRANT[1]}{path}", method=method, headers={"Content-Type": "application/json"},
                                     data=json.dumps(body).encode() if body is not None else None)
    return json.loads(urllib.request.urlopen(request, timeout=30).read())["result"]


def running():
    try:
        rest("GET", "/collections")
        return PYTHON.exists()
    except (OSError, urllib.error.URLError):
        return False


pytestmark = [pytestmark, pytest.mark.skipif(not running(), reason="Qdrant is not running here")]


class Live(World):
    """The source database of the narrowing tests, copied by the copier into a collection of the real service."""

    def __init__(self, folder):
        self.name, self.folder = "test_" + uuid.uuid4().hex[:12], folder
        super().__init__(folder)
        self.copied = f"{self.name}-{qs.FORMAT}"
        self.state = str(folder / f"{self.copied}.state.db")

    def copy(self, db):
        db.execute("CREATE TABLE IF NOT EXISTS _types_file_body(chunk_id TEXT PRIMARY KEY)")
        db.commit()
        # What should be there, worked out by other code than the copier's; its note goes elsewhere, not over the copier's.
        kept, self.state = self.state, str(self.folder / "expected.state.db")
        super().copy(db)
        self.state = kept

    def service(self, seconds=20.0):
        return qs.Narrow(self.path, self.copied, self.state, seconds, qdrant=QDRANT, embedder=self.address, run_scope=self.run_scope,
                         embed_here=lambda text, mode: unit(TEXTS[text]).tobytes())

    def start(self, *options):
        return subprocess.Popen([str(PYTHON), str(COPIER), self.name, "--path", self.path, "--folder", str(self.folder), *options],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def run(self, *options):
        job = self.start(*options)
        out = job.communicate(timeout=120)[0]
        return job.returncode, out

    def noted(self):
        with sqlite3.connect(self.state) as state:
            return int(state.execute("SELECT value FROM state WHERE key = 'generation'").fetchone()[0])

    def expected(self):
        with sqlite3.connect(self.path) as db:
            self.copy(db)
        return self.points

    def stored(self):
        found, offset = {}, None
        while True:
            page = rest("POST", f"/collections/{self.copied}/points/scroll", {"limit": 1000, "with_vector": True, "with_payload": True, "offset": offset})
            found.update({p["id"]: p for p in page["points"]})
            offset = page["next_page_offset"]
            if offset is None:
                return found

    def differ(self, but=()):
        """Rows whose point is missing, left over or other than the database's."""
        want, got = self.expected(), self.stored()
        out = set(want) ^ set(got)
        for rid in set(want) & set(got):
            w, g = want[rid], got[rid]
            vectors = g["vector"] if isinstance(g["vector"], dict) else {"": g["vector"]}
            same = (np.shape(vectors[""]) == np.shape(w["windows"]) and np.allclose(vectors[""], w["windows"], atol=1e-6)
                    and list(vectors) == [""]
                    and g["payload"] == {"ts": max(w["ts"], 0), "win": w["win"], "kind": w["kind"], "session": w["session"]})
            if not same:
                out.add(rid)
        return out - set(but)


@pytest.fixture
def live(tmp_path):
    from http.server import ThreadingHTTPServer
    import threading
    from tests.test_qdrant_search import Services
    world = Live(tmp_path)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Services)  # embeds the test's texts; the points are Qdrant's
    server.world, world.address = world, server.server_address
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        code, out = world.run("--load")
        assert code == 0, out
        yield world
    finally:
        server.shutdown()
        rest("DELETE", f"/collections/{world.copied}")


def change(db, world):
    """Every way a row's vector can change."""
    v = lambda theme: near(theme).tobytes()
    for i in range(20):
        world.put(db, f"new{i}", i % 6, NOW - i, f"s{i % 3}", "assistant", windows=2 if i % 5 == 0 else 0)
    db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = 'c001'", (v(3),))
    db.execute("UPDATE _raw_chunks SET timestamp = timestamp - 5 WHERE id = 'c002'")
    db.execute("UPDATE _raw_chunks SET embedding = NULL WHERE id = 'c003'")
    db.execute("DELETE FROM _raw_chunks WHERE id = 'c004'")
    # The log sees a new row number only when the vector changes too, as the word index and v256 also assume.
    db.execute("UPDATE _raw_chunks SET rowid = 90001, embedding = ? WHERE id = 'c005'", (v(5),))
    db.execute("DELETE FROM _raw_chunk_windows WHERE chunk_id = 'c011'")  # a long message that became short
    db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = 'c011'", (v(2),))
    db.executemany("INSERT INTO _raw_chunk_windows VALUES ('c012', ?, ?)", [(0, v(1)), (1, v(4))])  # and the reverse
    db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = 'c012'", (v(1),))
    db.commit()


def test_a_load_and_every_kind_of_change(live):
    assert not live.differ()
    with sqlite3.connect(live.path) as db:
        change(db, live)
    assert live.differ()  # the comparison can fail
    code, out = live.run("--once")
    assert code == 0, out
    assert not live.differ()


@pytest.mark.parametrize("tokens", ["similar:alpha pool:10", "similar:alpha suppress:beta decay:7 pool:10", "from:gamma to:delta similar:alpha pool:10"])
def test_the_real_service_answers_as_the_full_scan_before_and_after_a_change_is_copied(live, tokens):
    for scope in (None, "SELECT id FROM transcript WHERE type = 'user'"):
        got, want, _ = answers(live, tokens, scope)
        _same(got, want)
    with sqlite3.connect(live.path) as db:
        change(db, live)
    got, want, _ = answers(live, tokens, None)
    _same(got, want)
    assert live.run("--once")[0] == 0
    got, want, _ = answers(live, tokens, None)
    _same(got, want)


def test_a_session_hidden_and_shown_again_without_a_word_in_the_log(live):
    def seen():
        got, want, _ = answers(live, "similar:alpha pool:600", None)
        _same(got, want)
        with sqlite3.connect(live.path) as db:
            return {db.execute("SELECT source_id FROM _edges_source WHERE chunk_id = ?", (i,)).fetchone()[0] for i, _ in got}
    for visible in (0, 1):
        with sqlite3.connect(live.path) as db:
            db.execute("UPDATE _coding_agent_source_visibility SET visible = ? WHERE source_id = 's1'", (visible,))
        assert ("s1" in seen()) == bool(visible)
        assert live.run("--once")[0] == 0  # the copier changes nothing about it
        assert ("s1" in seen()) == bool(visible)


def test_killed_at_any_moment_the_note_is_never_ahead_of_the_points(live):
    db = sqlite3.connect(live.path, timeout=30)
    for theme in range(12):
        db.execute("INSERT INTO _raw_chunks SELECT 'more' || ? || '_' || rowid, content, embedding, timestamp FROM _raw_chunks WHERE id LIKE 'c%'", (theme,))
        db.execute("INSERT OR IGNORE INTO _types_message SELECT id, 'assistant' FROM _raw_chunks WHERE id LIKE 'more%'")
        db.execute("INSERT INTO _edges_source SELECT id, 's0' FROM _raw_chunks WHERE id GLOB 'more' || ? || '_*'", (theme,))
    db.commit()
    target = db.execute("SELECT generation FROM _vector_generations WHERE relation = '_raw_chunks'").fetchone()[0]
    stopped_midway = 0
    for attempt in range(40):
        before = live.noted()
        job = live.start("--every", "0.01")
        deadline = time.time() + 60
        while live.noted() == before and job.poll() is None and time.time() < deadline:
            time.sleep(0.002)
        time.sleep(0.004 * (attempt % 5))
        job.send_signal(signal.SIGKILL)
        job.communicate()
        at = live.noted()
        stopped_midway += at < target
        later = {r for (r,) in db.execute("SELECT rid FROM _vector_changes WHERE relation = '_raw_chunks' AND generation > ?", (at,))}
        assert not live.differ(but=later)
        if at >= target:
            break
    db.close()
    assert stopped_midway >= 3
    assert live.run("--once")[0] == 0
    assert not live.differ()
    code, out = live.run("--check", "0")  # the copier's own check agrees, and finds a point that is wrong
    assert code == 0 and " 0 wrong" in out, out
    rest("POST", f"/collections/{live.copied}/points/payload?wait=true", {"payload": {"session": "other"}, "points": [7]})
    code, out = live.run("--check", "0")
    assert code == 1 and " 1 wrong 7" in out, out


def test_it_does_not_load_by_itself_when_the_log_does_not_reach_back(live):
    with sqlite3.connect(live.path) as db:
        db.execute("UPDATE _vector_generations SET generation = generation + 100000 WHERE relation = '_raw_chunks#changes'")
    code, out = live.run("--once")
    assert code != 0 and "--load" in out


def test_it_stops_when_asked(live):
    job = live.start()
    time.sleep(2)
    job.send_signal(signal.SIGTERM)
    assert job.wait(timeout=20) == 0
    assert os.path.exists(live.state)
