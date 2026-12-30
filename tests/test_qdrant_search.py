"""Through the vector service every vec_ops() token gives the answer of the full scan, or nothing is served.

The service is a stand-in here: it answers a Qdrant query over the same vectors by brute force, so what is tested is
the narrowing and its proof. test_qdrant_copy.py asks the real one."""

import base64
import http.server
import json
import math
import random
import sqlite3
import struct
import threading
import time

import numpy as np
import pytest

from flex.retrieve import qdrant_search as qs
from flex.retrieve import sqlvec, store_sql
from flex.retrieve.vector_generation import ensure_vector_generations

from tests.test_store_views import _rows, _same, pytestmark  # noqa: F401
from tests.test_vec_compile import vc

RNG = np.random.default_rng(7)
THEMES = RNG.normal(size=(6, 768))
NOW = int(time.time())
DAY = 86400


def near(theme, spread=0.9):
    v = THEMES[theme] + spread * RNG.normal(size=768)
    return (v / np.linalg.norm(v)).astype(np.float32)


TEXTS = {t: near(i % 6, 0.4) for i, t in enumerate(("alpha", "beta", "gamma", "delta"))}


def unit(v):
    v = np.asarray(v[:256], np.float32)
    return v / np.linalg.norm(v)


class Services(http.server.BaseHTTPRequestHandler):
    """Qdrant's batch query and flex-mcp's embedding, over world.points."""

    def do_POST(self):
        world = self.server.world
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        world.calls.append(self.path)
        if world.fault == "slow":
            time.sleep(1.0)
        if world.fault == "error":
            return self.reply(500, b"no")
        if world.fault == "rubbish":
            return self.reply(200, b"<html>")
        if self.path == "/internal/embed":
            data = b"".join(unit(TEXTS[t]).tobytes() for t in body["texts"])
            return self.reply(200, json.dumps({"data": base64.b64encode(data).decode()}).encode())
        out = []
        for q in body["searches"]:
            assert q["params"] == {"exact": True}
            rows = []
            for rid, p in world.points.items():
                if not all(self.holds(c, rid, p) for c in q["filter"]["must"]):
                    continue
                assert "using" not in q      # a point has its windows and nothing beside them
                s = float(max(w @ np.asarray(q["query"][0], np.float32) for w in p["windows"]))
                rows.append({"id": rid, "score": s, "payload": {"ts": p["ts"]}})
            rows.sort(key=lambda r: -r["score"])
            out.append({"points": rows[:q["limit"]]})
        self.reply(200, json.dumps({"result": out}).encode())

    @staticmethod
    def holds(c, rid, p):
        if "has_id" in c:
            return rid in c["has_id"]
        value = p.get(c["key"])
        if "match" in c:
            return value in c["match"]["any"] if "any" in c["match"] else value == c["match"]["value"]
        tests = {"gte": lambda x: value >= x, "gt": lambda x: value > x, "lte": lambda x: value <= x, "lt": lambda x: value < x}
        return all(tests[k](x) for k, x in c["range"].items())

    def reply(self, status, data):
        try:
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except BrokenPipeError:
            pass

    def log_message(self, *a):
        pass


class World:
    def __init__(self, folder):
        self.path, self.state, self.fault, self.calls, self.points = str(folder / "src.db"), str(folder / "src.state.db"), None, [], {}
        db = sqlite3.connect(self.path)
        db.executescript("""
            CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT);
            INSERT INTO _meta VALUES ('vec:model', 'm'), ('vec:serve_dim', '256');
            CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
            CREATE TABLE _raw_chunk_windows(chunk_id TEXT, window_index INTEGER, embedding BLOB, PRIMARY KEY (chunk_id, window_index)) WITHOUT ROWID;
            CREATE TABLE _edges_source(chunk_id TEXT, source_id TEXT);
            CREATE INDEX e ON _edges_source(chunk_id);
            CREATE TABLE _types_message(chunk_id TEXT PRIMARY KEY, type TEXT);
            CREATE TABLE _coding_agent_source_visibility(source_id TEXT PRIMARY KEY, visible INTEGER);
            INSERT INTO _coding_agent_source_visibility VALUES ('s0', 1), ('s1', 1), ('s2', 1), ('hidden', 0);
            CREATE VIEW transcript AS SELECT r.id, s.source_id AS session_id, r.timestamp,
              CASE t.type WHEN 'user_prompt' THEN 'user' ELSE 'assistant' END AS type,
              CASE t.type WHEN 'tool_call' THEN 'tool_use' ELSE 'text' END AS content_type
              FROM _raw_chunks r JOIN _edges_source s ON s.chunk_id = r.id JOIN _types_message t ON t.chunk_id = r.id
              WHERE r.content <> 'left out';""")
        ensure_vector_generations(db)
        kinds = ("user_prompt", "assistant", "tool_call")
        for i in range(700):
            self.put(db, f"c{i:03d}", i % 6, NOW - int(RNG.integers(0, 90 * DAY)) if i % 50 else (None if i % 100 else NOW + DAY),
                     "hidden" if i % 9 == 0 else f"s{i % 3}", kinds[i % 3], windows=3 if i % 11 == 0 else 0,
                     content="left out" if i % 13 == 0 else "x")
        db.commit()
        self.copy(db)
        db.close()

    def put(self, db, chunk, theme, ts, session, kind, windows=0, content="x"):
        wins = [near((theme + w) % 6) for w in range(windows)]
        pooled = np.mean(wins, 0) if wins else near(theme)
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?, ?, ?)", (chunk, content, np.asarray(pooled / np.linalg.norm(pooled), np.float32).tobytes(), ts))
        db.executemany("INSERT INTO _raw_chunk_windows VALUES (?, ?, ?)", [(chunk, w, v.tobytes()) for w, v in enumerate(wins)])
        db.execute("INSERT INTO _edges_source VALUES (?, ?)", (chunk, session))
        db.execute("INSERT INTO _types_message VALUES (?, ?)", (chunk, kind))

    def copy(self, db):
        """What copy_vectors.py does, into the stand-in."""
        self.points = {}
        for rid, chunk, blob, ts, kind, session in db.execute(
                "SELECT r.rowid, r.id, r.embedding, r.timestamp, t.type, s.source_id FROM _raw_chunks r JOIN _types_message t ON t.chunk_id = r.id "
                "JOIN _edges_source s ON s.chunk_id = r.id WHERE r.embedding IS NOT NULL"):
            wins = [unit(np.frombuffer(b, np.float32)) for (b,) in db.execute("SELECT embedding FROM _raw_chunk_windows WHERE chunk_id = ?", (chunk,))]
            pooled = unit(np.frombuffer(blob, np.float32))
            self.points[rid] = {"windows": wins or [pooled], "ts": ts or 0, "kind": kind, "session": session, "win": bool(wins)}
        generation = db.execute("SELECT generation FROM _vector_generations WHERE relation = '_raw_chunks'").fetchone()[0]
        with sqlite3.connect(self.state) as state:
            state.execute("CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value TEXT)")
            state.executemany("INSERT OR REPLACE INTO state VALUES (?, ?)", [("generation", str(generation)), ("contract", f"{qs.FORMAT}/m/256"), ("source", self.path)])
        state.close()

    def service(self, seconds=20.0):
        return qs.Narrow(self.path, "src", self.state, seconds, qdrant=self.address, embedder=self.address, run_scope=self.run_scope,
                         embed_here=lambda text, mode: unit(TEXTS[text]).tobytes())

    def run_scope(self, scope):
        db = sqlite3.connect(self.path)
        try:
            return [r[0] for r in db.execute(f"SELECT rowid FROM _raw_chunks WHERE id IN ({scope})")]
        except sqlite3.Error:
            return None
        finally:
            db.close()

    def open(self):
        db = sqlite3.connect(self.path)
        sqlvec.load(db)
        store_sql.create_views(db, store_sql.own_views({r[0] for r in db.execute("SELECT name FROM sqlite_schema")}, 256))
        return db


def written(service):
    return lambda text, _w, prefix: f"vec_normalize(vec_f32(X'{service.embed(text, 'query' if 'query' in prefix else 'document').tobytes().hex()}'))"


def answers(world, tokens, scope):
    """(through the service, by the full scan of the scope), and the rows the service narrowed to."""
    db, service = world.open(), world.service()
    t = vc.parse_tokens(tokens)
    found, check = service.rows(t, scope, 30.0)
    inside = f" AND EXISTS (SELECT 1 FROM ({check}) s WHERE s.id = c.id)" if check else ""
    small = f"SELECT c.id FROM _raw_chunks c WHERE c.rowid IN ({','.join(map(str, found)) or 'NULL'}){inside}"
    got = _rows(db, f"SELECT id, score FROM ({vc.compile_vec_ops(tokens, small, embed=written(service))})")
    # No pool: the form that scores every row of the scope, cut here.
    every = " ".join(w for w in tokens.split() if not w.startswith("pool:"))
    want = _rows(db, f"SELECT id, score FROM ({vc.compile_vec_ops(every, scope, embed=written(service))})")[:t["pool"]]
    db.close()
    return got, want, found


@pytest.fixture(scope="module")
def server():
    s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Services)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield s
    s.shutdown()


@pytest.fixture
def world(tmp_path, server):
    w = World(tmp_path)
    w.address, server.world = server.server_address, w
    return w


TOKENS = ("similar:alpha pool:10", "similar:alpha pool:1", "similar:beta suppress:gamma pool:10", "similar:alpha suppress:beta suppress:gamma pool:7",
          "similar:alpha decay:7 pool:10", "decay pool:5 similar:beta", "similar:gamma decay:0 pool:5", "similar:alpha suppress:beta decay:7 pool:10",
          "centroid:c001,c002,c013 pool:10", "centroid:c011,nope similar:beta pool:10", "from:alpha to:beta pool:10",
          "similar:gamma from:alpha to:beta pool:10", "similar:gamma from:alpha to:beta suppress:delta decay:14 pool:10")
SCOPES = (None, "SELECT id FROM transcript WHERE type = 'user'", f"SELECT id FROM transcript WHERE session_id = 's1' AND content_type = 'text' AND timestamp >= {NOW - 30 * DAY}",
          "SELECT id FROM transcript WHERE timestamp >= unixepoch('now', '-40 days') AND type = 'assistant'",
          "SELECT id FROM _raw_chunks WHERE id LIKE '%7' OR id < 'c040'", "SELECT id FROM _raw_chunks WHERE 0")


@pytest.mark.parametrize("scope", SCOPES)
@pytest.mark.parametrize("tokens", TOKENS)
def test_every_token_in_every_scope_equals_the_full_scan(world, tokens, scope):
    got, want, found = answers(world, tokens, scope)
    _same(got, want)
    assert not {i for i, _ in got} & {f"c{i:03d}" for i in range(0, 700, 9)}  # hidden
    assert len(want) in (0, vc.parse_tokens(tokens)["pool"])


def test_rows_changed_since_the_copy_are_read_from_the_database(world):
    db = sqlite3.connect(world.path)
    world.put(db, "new1", 0, NOW, "s1", "user_prompt")
    world.put(db, "new2", 0, NOW, "s1", "user_prompt", windows=2)
    db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = 'c001'", (TEXTS["alpha"].tobytes(),))  # now the best answer
    db.execute("DELETE FROM _raw_chunks WHERE id = 'c002'")
    db.execute("UPDATE _raw_chunks SET embedding = NULL WHERE id = 'c004'")
    db.commit()
    db.close()
    for tokens in TOKENS:
        for scope in SCOPES[:3] + SCOPES[4:5]:
            _same(*answers(world, tokens, scope)[:2])
    assert answers(world, TOKENS[0], None)[0][0][0] == "c001"


def test_a_session_hidden_or_shown_a_moment_ago_is_so_in_the_next_answer(world):
    before = answers(world, TOKENS[0], None)[0]
    for hidden, shown in ((("s0", "s1"), ("hidden",)), (("hidden",), ("s0", "s1"))):
        with sqlite3.connect(world.path) as db:
            db.executemany("UPDATE _coding_agent_source_visibility SET visible = ? WHERE source_id = ?", [(0, s) for s in hidden] + [(1, s) for s in shown])
        db.close()
        for tokens in TOKENS:
            _same(*answers(world, tokens, None)[:2])
    assert answers(world, TOKENS[0], None)[0] == before


@pytest.mark.parametrize("fault", ["slow", "error", "rubbish"])
def test_a_service_that_fails_answers_nothing_and_in_time(world, fault):
    world.fault = fault
    began = time.monotonic()
    with pytest.raises(qs.Unavailable):
        world.service(0.3).rows(vc.parse_tokens(TOKENS[0]), None, 30.0)
    assert time.monotonic() - began < 0.9


def test_nothing_is_served_without_a_copy_that_fits(world):
    t = vc.parse_tokens(TOKENS[0])
    world.service().rows(t, None, 30.0)
    for key, value in (("contract", "1/other/256"), ("source", "/elsewhere.db"), ("generation", "x")):
        state = sqlite3.connect(world.state)
        kept = state.execute("SELECT value FROM state WHERE key = ?", (key,)).fetchone()[0]
        state.execute("UPDATE state SET value = ? WHERE key = ?", (value, key)), state.commit()
        with pytest.raises(qs.Unavailable):
            world.service()
        state.execute("UPDATE state SET value = ? WHERE key = ?", (kept, key)), state.commit(), state.close()
    with sqlite3.connect(world.path) as db:
        db.execute("UPDATE _vector_generations SET generation = 99999 WHERE relation = '_raw_chunks#changes'")
    db.close()
    with pytest.raises(qs.Unavailable):
        world.service()


def test_until_the_copy_is_there_rows_are_read_from_the_database(world, monkeypatch):
    monkeypatch.setattr(qs.Narrow, "answers", lambda self: None)
    t = vc.parse_tokens("similar:alpha pool:10")
    full, _ = world.service().rows(t, None, 30.0)
    with sqlite3.connect(world.state) as state:
        state.execute("UPDATE state SET value = '-1' WHERE key = 'generation'")
    state.close()
    world.calls.clear()
    service = world.service()
    found, _ = service.rows(t, None, 30.0)
    assert set(full) <= set(found) and service.unseen == 0 and not [c for c in world.calls if "collections" in c]


def test_before_the_first_vector_a_question_is_still_embedded_by_the_default_model(world, monkeypatch):
    monkeypatch.setattr(qs.Narrow, "answers", lambda self: None)
    with sqlite3.connect(world.state) as state:
        state.execute("UPDATE state SET value = '-1' WHERE key = 'generation'")
    state.close()
    with sqlite3.connect(world.path) as db:
        db.execute("DELETE FROM _meta WHERE key IN ('vec:model', 'vec:serve_dim')")
        db.execute("UPDATE _raw_chunks SET embedding = NULL")
    db.close()
    service = world.service()
    assert service.model == "nomic-v1.5-fp32" and service.changed == set()


def test_a_weighted_search_under_a_condition_scores_old_rows_too(world, monkeypatch):
    monkeypatch.setattr(qs.Narrow, "answers", lambda self: None)
    monkeypatch.setattr(qs, "MOST_UNCOPIED", 5)
    with sqlite3.connect(world.state) as state:
        state.execute("UPDATE state SET value = '-1' WHERE key = 'generation'")
    state.close()
    with sqlite3.connect(world.path) as db:
        old = [r[0] for r in db.execute("SELECT rowid FROM _raw_chunks WHERE embedding IS NOT NULL ORDER BY rowid LIMIT 3")]
    db.close()
    service = world.service()
    found = service.weighed([(1.0, service.embed("alpha"))], [], 2, [], f"c.rowid IN ({','.join(map(str, old))})")
    assert sorted(found) == old


def test_more_rows_than_are_read_from_the_database_are_counted_and_not_refused(world, monkeypatch):
    monkeypatch.setattr(qs.Narrow, "answers", lambda self: None)
    monkeypatch.setattr(qs, "MOST_UNCOPIED", 5)
    with sqlite3.connect(world.state) as state:
        state.execute("UPDATE state SET value = '-1' WHERE key = 'generation'")
    state.close()
    service = world.service()
    found, _ = service.rows(vc.parse_tokens("similar:alpha pool:10"), None, 30.0)
    with sqlite3.connect(world.path) as db:
        with_vectors = db.execute("SELECT count(*) FROM _raw_chunks WHERE embedding IS NOT NULL").fetchone()[0]
    db.close()
    assert len(service.changed) == 5 and service.unseen == with_vectors - 5 and set(found) == service.changed


def test_a_scope_is_scored_whole_however_old_its_rows_are(world, monkeypatch, capsys):
    monkeypatch.setattr(qs.Narrow, "answers", lambda self: None)
    monkeypatch.setattr(qs, "MOST_UNCOPIED", 5)
    with sqlite3.connect(world.state) as state:
        state.execute("UPDATE state SET value = '-1' WHERE key = 'generation'")
    state.close()
    scope = SCOPES[4]
    found, _ = world.service().rows(vc.parse_tokens("similar:alpha pool:5"), scope, 30.0)
    assert set(found) == set(world.run_scope(scope)) and "were not searched" not in capsys.readouterr().err


def test_no_number_of_rows_gives_the_whole_scope_and_not_the_whole_history(world):
    scope, service = SCOPES[4], world.service()
    found, check = service.rows(vc.parse_tokens("similar:alpha"), scope, 30.0)
    assert sorted(found) == sorted(world.run_scope(scope)) and check is None and world.calls == []
    with pytest.raises(qs.Misasked, match="pool:10"):
        service.rows(vc.parse_tokens("similar:alpha"), None, 30.0)
    service.most_scored = 5
    with pytest.raises(qs.Misasked, match="at most 5"):
        service.rows(vc.parse_tokens("similar:alpha"), scope, 30.0)


def test_diverse_chooses_from_three_times_as_many(world):
    plain, _ = world.service().rows(vc.parse_tokens("similar:alpha pool:15"), None, 30.0)
    assert set(plain) <= set(world.service().rows(vc.parse_tokens("similar:alpha diverse pool:5"), None, 30.0)[0])


def test_a_copy_of_other_rows_answers_nothing(world):
    t = vc.parse_tokens("similar:alpha pool:10")
    world.service().rows(t, None, 30.0)
    points = dict(world.points)
    world.points = {rid + 1 if rid < 700 else 1: p for rid, p in points.items()}  # as after a rebuild that numbers the rows anew
    with pytest.raises(qs.Unavailable, match="does not match"):
        world.service().rows(t, None, 30.0)
    world.points = {**points, 5000: points[1]}  # a point whose row is gone, with no word of it in the log
    with pytest.raises(qs.Unavailable, match="does not match"):
        world.service().rows(vc.parse_tokens("similar:alpha pool:600"), None, 30.0)


def test_a_question_is_embedded_where_the_setting_says_and_nowhere_else(world):
    here = world.service()
    here.embedder = None
    here.embed("alpha")
    assert world.calls == []
    served = world.service()
    world.fault = "error"
    with pytest.raises(qs.Unavailable):
        served.embed("alpha")


def test_rows_without_a_vector_are_counted(world):
    with sqlite3.connect(world.path) as db:
        db.execute("UPDATE _raw_chunks SET embedding = NULL WHERE id IN ('c001', 'c002')")
    db.close()
    assert qs.unread(world.service().source, "SELECT id FROM _raw_chunks WHERE id < 'c100'") == 2
    assert qs.unread(world.service().source, "SELECT id FROM _raw_chunks WHERE id > 'c100'") == 0


@pytest.mark.parametrize("name,value", [("SPARE", 0), ("MARGIN", -10.0)])
def test_the_comparison_fails_when_the_proof_is_removed(world, monkeypatch, name, value):
    # Without asking for more, hidden and changed rows use up the places, and a slice's other rows are never seen.
    monkeypatch.setattr(qs, name, value)
    monkeypatch.setattr(qs, "SPARE", 0)
    wrong = 0
    for tokens in TOKENS:
        for scope in SCOPES[:4]:
            try:
                got, want, _ = answers(world, tokens, scope)
                wrong += [i for i, _ in got] != [i for i, _ in want]
            except qs.Unavailable:
                pass
    assert (wrong > 0) == (name == "MARGIN")  # a smaller first question changes nothing; no proof does


def test_a_database_that_hides_nothing_is_searched_whole(world):
    """Only a session database keeps the table of hidden sources; a wiki or a benchmark has none."""
    with sqlite3.connect(world.path) as db:
        db.execute("DROP TABLE _coding_agent_source_visibility")
    db.close()
    for tokens in TOKENS[:4]:
        for scope in (None, "SELECT id FROM _raw_chunks WHERE id < 'c300'"):
            got, want, _ = answers(world, tokens, scope)
            _same(got, want)


def test_a_scope_is_a_filter_only_when_every_part_is_understood(world):
    db = sqlite3.connect(world.path)
    assert qs.as_filter("SELECT id FROM transcript", db)
    assert qs.as_filter("SELECT id FROM chunks", db) == {"must": []}      # every kind of row, so none is asked for
    assert qs.as_filter("SELECT id FROM chunks WHERE session_id = 'x'", db) == {"must": [{"key": "session", "match": {"value": "x"}}]}
    assert qs.as_filter("SELECT id FROM chunks WHERE type = 'user'", db) is None      # its types are not transcript's
    assert qs.as_filter("select id from tool_uses where session_id='x' and timestamp > 5", db)
    for scope in ("SELECT id FROM transcript WHERE type = 'user' OR 1", "SELECT id FROM transcript WHERE name = 'Edit'", "SELECT id FROM transcript LIMIT 5",
                  "SELECT id FROM transcript WHERE NOT type = 'user'", "SELECT id FROM transcript WHERE timestamp >= (SELECT 1)", "SELECT id FROM _raw_chunks",
                  "SELECT id FROM transcript WHERE session_id = 'a' UNION SELECT id FROM transcript", "SELECT id FROM tool_uses WHERE type = 'user'",
                  "SELECT DISTINCT id FROM transcript", "SELECT id FROM transcript WHERE timestamp >= 5 AND timestamp >= 9"):
        assert qs.as_filter(scope, db) is None, scope
    db.close()


def test_more_long_messages_than_one_question_returns_are_still_all_scored(world, monkeypatch):
    """A difference of two meanings scores every long message, however many the database has come to hold."""
    long = [r for r, p in world.points.items() if p["win"]]
    monkeypatch.setattr(qs, "MOST", len(long) - 1)
    for tokens in ("similar:alpha suppress:beta pool:5", "similar:alpha from:gamma to:delta pool:5"):
        got, want, _ = answers(world, tokens, None)
        _same(got, want)
    service = world.service()
    terms = [(1.0, service.embed("alpha")), (-0.5, service.embed("beta"))]
    score = {r: sum(c * max(float(w @ np.asarray(v, np.float32)) for w in world.points[r]["windows"]) for c, v in terms) for r in world.points}
    best = sorted(service.holding(list(world.points), None), key=lambda r: -score[r])[:5]
    assert set(best) <= set(service.weighed(terms, [], 5, [], None))


def by_hand(world, wanted, less, half=1.0):
    """{row: score}, every term by the best window of a row, worked out from the vectors alone."""
    best = lambda r, v: max(float(w @ v) for w in world.points[r]["windows"])
    return {r: half * sum(best(r, v) for v in wanted) - 0.5 * sum(best(r, v) for v in less) for r in world.points}


@pytest.mark.parametrize("scope", (None, "SELECT id FROM transcript WHERE type = 'user'"))
def test_every_term_takes_a_long_message_by_its_own_best_window(world, scope):
    a, b, c, d = (np.asarray(world.service().embed(t), np.float32) for t in ("alpha", "beta", "gamma", "delta"))
    toward = (d - c) / np.linalg.norm(d - c)
    db = sqlite3.connect(world.path)
    names = dict(db.execute("SELECT rowid, id FROM _raw_chunks"))
    seen = {r for r, in db.execute("SELECT r.rowid FROM _raw_chunks r JOIN _edges_source s ON s.chunk_id = r.id WHERE s.source_id <> 'hidden'"
                                   + (f" AND r.id IN ({scope})" if scope else ""))}
    db.close()
    long = 0
    for tokens, score in (("similar:alpha suppress:beta pool:200", by_hand(world, [a], [b])),
                          ("similar:alpha suppress:beta suppress:gamma pool:200", by_hand(world, [a], [b, c])),
                          ("from:gamma to:delta pool:200", by_hand(world, [toward], [], 0.5)),
                          ("similar:alpha from:gamma to:delta suppress:beta pool:200", by_hand(world, [a, toward], [b], 0.5))):
        want = sorted(((names[r], s) for r, s in score.items() if r in seen), key=lambda x: (-x[1], x[0]))[:200]
        got, scanned, _ = answers(world, tokens, scope)
        _same(got, want)
        _same(scanned, want)       # the scan inside SQLite says the same
        long += sum(1 for i, _ in want if world.points[int(i[1:]) + 1]["win"])
    assert long > 5


@pytest.mark.parametrize("k", (5, 15, 40, 200))
def test_a_first_question_past_the_most_that_is_returned_is_not_taken_for_everything(world, monkeypatch, k):
    # The best k that meet a rare condition. A full reply of MOST rows says nothing of the rows after it.
    monkeypatch.setattr(qs, "MOST", 60)
    service, db = world.service(), sqlite3.connect(world.path)
    ask, rare = service.embed("alpha"), "c.id LIKE '%7'"
    right = service.holding(list(world.points), rare)
    db.close()
    best = sorted(right, key=lambda r: -max(float(w @ np.asarray(ask, np.float32)) for w in world.points[r]["windows"]))[:k]
    try:
        found = service.weighed([(1.0, ask)], [], k, [], rare)
    except qs.Unavailable:
        return
    assert set(best) <= set(found)


def test_a_long_list_of_rows_goes_in_several_requests_and_answers_the_same(world, monkeypatch):
    tokens, scope = "similar:alpha decay:7 pool:10", SCOPES[4]  # a scope Qdrant cannot filter by, so its rows are listed
    _, _, whole = answers(world, tokens, scope)
    one = len(world.calls)
    world.calls.clear()
    monkeypatch.setattr(qs, "MOST_BODY", 1)
    got, want, split = answers(world, tokens, scope)
    _same(got, want)
    assert split == whole and len(world.calls) > one
