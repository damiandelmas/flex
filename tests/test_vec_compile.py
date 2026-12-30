"""vec_ops() and keyword() compiled to SQL over the store views answer as the hand-written forms do."""

import importlib.util
import re
import sqlite3
from pathlib import Path

import pytest

from flex.retrieve import sqlvec

from tests.test_store_views import (  # noqa: F401  (the fixture and its helpers)
    HIDDEN, _check, _rows, _same, vec, world, pytestmark,
)

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("vec_compile", ROOT / "flex" / "retrieve" / "vec_compile.py")
vc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vc)


# The words written, and: similar, suppress, from, to, decay, pool, centroid.
TOKENS = [
    ('similar:auth', ('auth', [], None, None, False, None, None)),
    ('similar:auth pool:5', ('auth', [], None, None, False, 5, None)),
    ('similar:two words suppress:jwt decay:7', ('two words', ['jwt'], None, None, True, None, None)),
    ('similar:a suppress:b suppress:c decay pool:3', ('a', ['b', 'c'], None, None, True, 3, None)),
    ('centroid:id1,id2 pool:4', (None, [], None, None, False, 4, ['id1', 'id2'])),
    ('similar:a centroid:x', ('a', [], None, None, False, None, ['x'])),
    ('from:one thing to:another thing pool:2', (None, [], 'one thing', 'another thing', False, 2, None)),
    ('similar:q from:a to:b suppress:z decay:0', ('q', ['z'], 'a', 'b', True, None, None)),
    ('recent:30 similar:q', ('q', [], None, None, True, None, None)),
    ('limit:7 similar:q', ('q', [], None, None, False, 7, None)),
]


@pytest.mark.parametrize("text,said", TOKENS)
def test_the_token_grammar(text, said):
    mine = vc.parse_tokens(text)
    assert (mine["similar"], mine["suppress"], mine["from"], mine["to"], mine["decay"], mine["pool"], mine["centroid"] or None) == said


def test_calls_are_found_only_as_table_sources_outside_literals():
    sql = "SELECT 'vec_ops(' AS x /* vec_ops( */ FROM vec_ops('similar:a', 'SELECT id FROM t') v JOIN t ON t.id = v.id"
    found = vc.find_calls(sql, "vec_ops")
    assert len(found) == 1 and vc.string_literal(found[0][2][0]) == "similar:a"
    assert vc.find_calls("SELECT vec_ops(1)", "vec_ops") == []


@pytest.mark.parametrize("sql,why", [
    ("SELECT * FROM vec_ops('similar:a diverse')", "diverse"),
    ("SELECT * FROM vec_ops('similar:' || :q)", "string literal"),
    ("SELECT * FROM vec_ops('_raw_chunks', 'auth')", "legacy"),
    ("SELECT * FROM vec_ops('pool:5')", "needs similar"),
    ("SELECT * FROM keyword(:t)", "string literal"),
])
def test_forms_it_cannot_compile_are_refused_by_name(sql, why):
    with pytest.raises(vc.Unsupported) as error:
        vc.expand(sql)
    assert why in str(error.value)


def test_a_registered_structural_token_ends_the_text_and_is_refused():
    assert vc.parse_tokens("similar:a frobnicate")["similar"] == "a frobnicate"  # no host names it: it is text
    with pytest.raises(vc.Unsupported) as error:
        vc.expand("SELECT * FROM vec_ops('similar:a frobnicate')", reserved=["frobnicate"])
    assert "frobnicate" in str(error.value)
    assert vc.parse_tokens("similar:a frobnicate", ["frobnicate"])["similar"] == "a"


def _embedder(conn, texts):
    """llm_embed_generate over fixed vectors, so the compiled SQL and the written form embed alike."""
    table = {("search_query: " + k): v for k, v in texts.items()}
    table.update({("search_document: " + k): v for k, v in texts.items()})
    conn.create_function("llm_embed_generate", 1, lambda t: table.get(t))


def _compile(conn, tokens, prefilter=None):
    return "SELECT id, score FROM (" + vc.compile_vec_ops(tokens, prefilter) + ")"


def test_compiled_vec_ops_equals_the_hand_written_forms(world):
    conn, own, _table, check, _mp = world
    probe = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c040'").fetchone()[0]
    other = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c120'").fetchone()[0]
    texts = {"probe": probe, "other": other}
    mask = "SELECT id FROM _raw_chunks WHERE id < 'c100'"
    for c in (conn, own):
        _embedder(c, texts)
        _same(_rows(c, _compile(c, "similar:probe pool:10")), _rows(c, check.form_plain("probe")))
        _same(_rows(c, _compile(c, "similar:probe pool:5", mask)), _rows(c, check.form_plain("probe", 5, mask)))
        _same(_rows(c, _compile(c, "similar:probe suppress:other pool:10")), _rows(c, check.form_contrast("probe", "other")))
        _same(_rows(c, _compile(c, "similar:probe decay:365 pool:10")), _rows(c, check.form_decay("probe", 365)))


def test_centroid_and_trajectory_score_as_the_engine_defines_them(world):
    import numpy as np
    conn, own, *_ = world
    ids = ["c040", "c041"]
    vecs = {i: np.frombuffer(conn.execute("SELECT embedding FROM _raw_chunks WHERE id = ?", (i,)).fetchone()[0], dtype=np.float32)[:256] for i in ids}
    vecs = {i: v / np.linalg.norm(v) for i, v in vecs.items()}
    centre = vecs["c040"] + vecs["c041"]
    centre /= np.linalg.norm(centre)
    rows = _rows(conn, _compile(conn, "centroid:c040,c041,nope pool:5"))
    assert {r[0] for r in rows[:2]} == set(ids)  # the members are the nearest rows to their own centre
    assert abs(rows[0][1] - float(vecs[rows[0][0]] @ centre)) < 1e-5
    for c in (conn, own):
        a, b = (conn.execute("SELECT embedding FROM _raw_chunks WHERE id = ?", (i,)).fetchone()[0] for i in ("c010", "c050"))
        _embedder(c, {"from": a, "to": b})
        unit = np.frombuffer(b, dtype=np.float32)[:256] - np.frombuffer(a, dtype=np.float32)[:256]
        unit = unit / np.linalg.norm(unit)
        got = _rows(c, _compile(c, "from:from to:to pool:3"))
        every = {r[0]: float(0.5 * (np.frombuffer(r[1], dtype=np.float32) @ unit)) for r in c.execute("SELECT id, v FROM serving_rows")}
        best = sorted(every.items(), key=lambda kv: (-kv[1], kv[0]))[:3]
        assert [g[0] for g in got] == [b_[0] for b_ in best]


def test_the_coded_form_is_chosen_only_for_a_plain_top_k_and_equals_the_full_scan(world):
    conn, own, _table, check, _mp = world
    coded = lambda text, pre=None: "serving_codes" in vc.compile_vec_ops(text, pre)
    assert coded("similar:probe pool:10")
    for not_plain in ("similar:probe", "similar:probe pool:10 decay:7", "similar:probe pool:10 suppress:other",
                      "similar:probe pool:10 centroid:c001", "from:a to:b pool:10"):
        assert not coded(not_plain), not_plain
    assert coded("similar:probe pool:10", "SELECT id FROM _raw_chunks")  # a scope reads its own codes
    assert not coded("similar:probe pool:10 decay:7", "SELECT id FROM _raw_chunks")
    probe = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c040'").fetchone()[0]
    for c in (conn, own):
        _embedder(c, {"probe": probe})
        for k in (1, 10, 50):
            sql = vc.compile_vec_ops(f"similar:probe pool:{k}")
            assert "serving_codes" in sql
            _same(_rows(c, "SELECT id, score FROM (" + sql + ")"), _rows(c, check.form_plain("probe", k)))


def _candidates(c, sql):
    """How many rows the coded form scores exactly: the count in its cand relation."""
    marker = "SELECT id, score FROM (SELECT k.id AS id"
    assert marker in sql
    head = sql[:sql.index(marker)].rstrip().rstrip(",")
    return c.execute(head + " SELECT count(*) FROM cand").fetchone()[0]


def test_the_table_maximum_error_narrows_the_candidates_and_the_answer_is_the_full_scan(world):
    conn, own, table, check, _mp = world
    assert table.max_error and conn.execute("SELECT e FROM serving_codes LIMIT 1").fetchone()[0] > 0.02
    probe = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c040'").fetchone()[0]
    _embedder(conn, {"probe": probe})
    for k in (1, 10, 50):
        sql = vc.compile_vec_ops(f"similar:probe pool:{k}")
        assert "eq" in sql and "me" in sql
        _same(_rows(conn, "SELECT id, score FROM (" + sql + ")"), _rows(conn, check.form_plain("probe", k)))
        _same(_rows(conn, "SELECT id, score FROM (" + sql + ")"), _rows(conn, "SELECT id, score FROM (" + table.store().nearest(
            check.question("probe"), k) + ") ORDER BY ord"))
    # the per-row band keeps no more candidates than the worst-case band, and fewer here
    sql = vc.compile_vec_ops("similar:probe pool:10")
    narrow = _candidates(conn, sql)
    wide = _candidates(conn, sql.replace("coalesce((SELECT me + eq FROM q), 32 / 255.0)", "32 / 255.0"))
    assert narrow <= wide
    assert narrow < wide


def _bound_violations(conn, shrink):
    """Rows where |d8 - d| exceeds the stored error plus the query's, for the true distance d (it must be none).
    shrink scales the stored error and the query's; 1.0 is the certified bound."""
    q = vc._QUERY_ERROR
    return conn.execute(
        "WITH q0 AS MATERIALIZED (SELECT v, vec_quantize_int8(vec_add(v, v), 'unit') AS b FROM (SELECT " + vc._embed("probe", 256, "search_query: ") + " AS v)), "
        f"q AS MATERIALIZED (SELECT v, b, {q} AS eq FROM q0) "
        "SELECT count(*), min(k.e) FROM serving_codes AS k, q WHERE k.n >= 0 AND k.live "
        f"AND abs(vec_distance_l2(vec_int8(k.q), vec_int8(q.b)) / 255.0 - vec_distance_l2(k.v, q.v)) > {float(shrink)!r} * (k.e + q.eq)").fetchone()


def test_the_bound_holds_for_every_row_and_fails_when_the_maximum_is_shrunk(world):
    # |d8 - d| <= max_e + e_query for every stored row: that is what makes leaving a row out certain.
    # The same count with the maximum scaled down shows violations, so the check can fail.
    conn, own, table, check, _mp = world
    probe = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c040'").fetchone()[0]
    probe2 = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c120'").fetchone()[0]
    for p in (probe, probe2, vec()):
        _embedder(conn, {"probe": p})
        assert _bound_violations(conn, 1.0)[0] == 0
        assert _bound_violations(conn, 0.3)[0] > 0
    assert 0.02 < conn.execute("SELECT max(e) FROM serving_codes").fetchone()[0] < 16 / 255 * 1.0001  # under the worst case


def test_a_store_without_a_maximum_uses_the_fixed_band_and_gives_the_same_answer(world):
    from flex.retrieve import store_sql
    conn, own, table, check, _mp = world
    probe = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c040'").fetchone()[0]
    _embedder(conn, {"probe": probe})
    sql = vc.compile_vec_ops("similar:probe pool:10")
    with_errors = _rows(conn, "SELECT id, score FROM (" + sql + ")")
    _narrow = _candidates(conn, sql)
    table.max_error = "(SELECT NULL)"           # no value kept: the fixed band
    store_sql.create_views(conn, store_sql.store_views(table.store(), table.ids))
    assert conn.execute("SELECT count(e) FROM serving_codes").fetchone()[0] == 0
    assert _candidates(conn, sql) > _narrow
    _same(_rows(conn, "SELECT id, score FROM (" + sql + ")"), with_errors)
    nearest = table.store().nearest(check.question("probe"), 10)


def test_the_coded_test_fails_when_the_plain_condition_is_broken(world, monkeypatch):
    monkeypatch.setattr(vc, "_is_plain", lambda t: True)
    assert "serving_codes" in vc.compile_vec_ops("similar:probe pool:10 decay:7")  # the guard would have said no


def test_keyword_ranks_rescaled_and_falls_back_to_or():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT)")
    db.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid')")
    db.execute("CREATE VIEW serving_hidden(id, rid) AS SELECT NULL, NULL WHERE 0")
    docs = {"a": "sqlite memory for agents", "b": "sqlite", "c": "memory memory memory sqlite", "d": "unrelated words"}
    for i, t in docs.items():
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?)", (i, t))
    db.execute("INSERT INTO chunks_fts(rowid, content) SELECT rowid, content FROM _raw_chunks")
    rows = db.execute("SELECT id, score FROM (" + vc.compile_keyword("sqlite memory") + ")").fetchall()
    assert {r[0] for r in rows} == {"a", "c"}  # AND first
    assert max(r[1] for r in rows) == 1.0 and min(r[1] for r in rows) == 0.0
    both = db.execute("SELECT id FROM (" + vc.compile_keyword("sqlite zzzqqq") + ")").fetchall()
    assert {r[0] for r in both} == {"a", "b", "c"}  # nothing matches both, so OR
    one = db.execute("SELECT score FROM (" + vc.compile_keyword("unrelated") + ")").fetchall()
    assert one == [(0.5,)]
    assert len(db.execute("SELECT id FROM (" + vc.compile_keyword("sqlite", limit=2) + ")").fetchall()) == 2
    scoped = db.execute("SELECT id FROM (" + vc.compile_keyword("sqlite", "SELECT 'b'") + ")").fetchall()
    assert scoped == [("b",)]


def test_a_dot_or_an_apostrophe_inside_a_word_is_found():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT)")
    db.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid')")
    db.execute("CREATE VIEW serving_hidden(id, rid) AS SELECT NULL, NULL WHERE 0")
    for i, t in {"a": "read plan.md first", "b": "we don't do that", "c": "a plan, and md files", "d": "red hen"}.items():
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?)", (i, t))
    db.execute("INSERT INTO chunks_fts(chunks_fts) VALUES ('rebuild')")
    find = lambda *a: [r[0] for r in db.execute("SELECT id FROM (" + vc.compile_keyword(*a) + ") ORDER BY id")]
    assert find("plan.md") == ["a"] and find("don't") == ["b"] and find("don’t do") == ["b"] and find("read plan.md") == ["a"]
    # All the words must be in one row of the scope; when no row of it holds them all, any will do.
    assert find("read plan.md") == ["a"]
    assert find("read plan", "SELECT id FROM _raw_chunks WHERE id > 'a'") == ["c"]


def test_a_quoted_phrase_stays_a_phrase():
    assert vc.sanitize_fts5('"store views"') == '"store views"'
    assert vc.sanitize_fts5('store views') == 'store views'
    assert vc.sanitize_fts5('x "store views" what?') == '"store views" what'
    assert vc.sanitize_fts5('"a b" cc') == '"a b" cc'
    assert vc.sanitize_fts5('"unbalanced words') == 'unbalanced words'
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT)")
    db.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid')")
    db.execute("CREATE VIEW serving_hidden(id, rid) AS SELECT NULL, NULL WHERE 0")
    for i, t in {"a": "the store views are fast", "b": "views of the store", "c": "store only", "d": "unrelated"}.items():
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?)", (i, t))
    db.execute("INSERT INTO chunks_fts(rowid, content) SELECT rowid, content FROM _raw_chunks")
    ids = lambda t: {r[0] for r in db.execute("SELECT id FROM (" + vc.compile_keyword(t) + ")")}
    assert ids('"store views"') == {"a"}
    assert ids("store views") == {"a", "b"}
    assert ids('"store views" zzzqqq') == {"a"}  # nothing has both, so OR keeps the phrase whole


def test_a_scoped_keyword_answers_as_the_unscoped_one_filtered():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT)")
    db.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid')")
    db.execute("CREATE TABLE hidden(id TEXT)")
    db.execute("CREATE VIEW serving_hidden(id, rid) AS SELECT c.id, c.rowid FROM _raw_chunks AS c JOIN hidden USING (id)")
    for n in range(200):
        words = "sqlite " * (1 + n % 5) + ("memory " if n % 3 == 0 else "") + f"filler{n}"
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?)", (f"c{n:03d}", words))
    db.execute("INSERT INTO chunks_fts(rowid, content) SELECT rowid, content FROM _raw_chunks")
    db.execute("INSERT INTO hidden VALUES ('c120'), ('c121')")
    scope = "SELECT id FROM _raw_chunks WHERE id BETWEEN 'c100' AND 'c139'"
    for term in ("sqlite", "sqlite memory", "memory", "sqlite zzzqqq", "nothing"):
        # bm25 is a property of the match, not of the scope, so the raw order within a scope is the unscoped order
        scoped = db.execute("SELECT id, snippet FROM (" + vc.compile_keyword(term, scope) + ")").fetchall()
        every = db.execute("SELECT id, snippet FROM (" + vc.compile_keyword(term) + f") WHERE id IN ({scope})").fetchall()
        assert scoped == every, term
        assert not {"c120", "c121"} & {r[0] for r in scoped}
    ranks = [r[0] for r in db.execute("SELECT score FROM (" + vc.compile_keyword("sqlite", scope) + ")")]
    assert max(ranks) == 1.0 and min(ranks) == 0.0  # rescaled over the scope's own matches
    assert db.execute("SELECT count(*) FROM (" + vc.compile_keyword("sqlite", "SELECT 'no such id'") + ")").fetchone() == (0,)
    assert len(db.execute("SELECT id FROM (" + vc.compile_keyword("sqlite", scope, limit=3) + ")").fetchall()) == 3


def _fixture_fts():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT)")
    db.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid')")
    db.execute("CREATE TABLE hidden(id TEXT)")
    db.execute("CREATE VIEW serving_hidden(id, rid) AS SELECT c.id, c.rowid FROM _raw_chunks AS c JOIN hidden USING (id)")
    for n in range(400):
        words = "sqlite " * (1 + n % 5) + ("memory " if n % 3 == 0 else "") + ("store views " if n % 7 == 0 else "") + f"filler{n}"
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?)", (f"c{n:03d}", words))
    db.execute("INSERT INTO chunks_fts(rowid, content) SELECT rowid, content FROM _raw_chunks")
    db.execute("INSERT INTO hidden VALUES ('c004')")
    return db


def test_a_snippet_is_computed_only_for_the_rows_that_are_returned():
    db = _fixture_fts()
    seen = []
    db.create_function("probe", 1, lambda rid: (seen.append(rid), rid)[1], deterministic=True)
    for pre in (None, "SELECT id FROM _raw_chunks WHERE id < 'c300'"):
        stmt = vc.compile_keyword("sqlite", pre)
        marker = "chunks_fts.rowid = h.rid"
        assert marker in stmt
        stmt = stmt.replace(marker, "chunks_fts.rowid = probe(h.rid)")
        total = db.execute("SELECT count(*) FROM (" + vc.compile_keyword("sqlite", pre) + ")").fetchone()[0]
        assert total > 100
        for tail in ("ORDER BY score DESC LIMIT 10", "LIMIT 10", "ORDER BY score DESC, id LIMIT 10"):
            seen.clear()
            rows = db.execute(f"SELECT id, score, snippet FROM ({stmt}) {tail}").fetchall()
            assert len(rows) == 10 and all(r[2] for r in rows)
            assert len(set(seen)) == 10  # not one snippet for the other matches
        seen.clear()
        db.execute(f"SELECT id, score FROM ({stmt}) ORDER BY score DESC LIMIT 10").fetchall()
        assert seen == []  # a caller that does not select the snippet never pays for it
        seen.clear()
        db.execute(f"SELECT id, score, snippet FROM ({stmt})").fetchall()
        assert len(set(seen)) == total  # the check can fail: with no limit every row is computed


# -- a scoped call joins its scope first ----------------------------------------

_SCOPES = {
    "empty": "SELECT id FROM _raw_chunks WHERE 0",
    "one row": "SELECT id FROM _raw_chunks WHERE id = 'c040'",
    "windowed and fresh": "SELECT id FROM _raw_chunks WHERE id IN ('c005', 'c006', 'c001', 'new1', 'c040')",
    "with hidden sessions": "SELECT id FROM _raw_chunks WHERE id < 'c060'",
    "duplicated ids": "SELECT id FROM _raw_chunks WHERE id < 'c030' UNION ALL SELECT id FROM _raw_chunks WHERE id < 'c030'",
}


@pytest.mark.parametrize("tokens", ["similar:probe", "similar:probe pool:7", "similar:probe suppress:other decay:365 pool:9"])
@pytest.mark.parametrize("name", list(_SCOPES))
def test_a_scoped_call_equals_the_unscoped_call_filtered_to_the_scope(world, name, tokens):
    conn, own, *_ = world
    probe = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c040'").fetchone()[0]
    other = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c120'").fetchone()[0]
    scope = _SCOPES[name]
    pool = tokens.split("pool:")[1] if "pool:" in tokens else None
    unscoped_tokens = tokens.split(" pool:")[0]
    for c in (conn, own):
        _embedder(c, {"probe": probe, "other": other})
        in_scope = {r[0] for r in c.execute(scope)}
        everything = _rows(c, _compile(c, unscoped_tokens))
        old = [r for r in everything if r[0] in in_scope]  # what WHERE r.id IN (scope) gave
        if pool:
            old = old[:int(pool)]
        _same(_rows(c, _compile(c, tokens, scope)), old)
    if name == "empty":
        assert _rows(conn, _compile(conn, tokens, scope)) == []
    if name == "with hidden sessions":
        assert not {f"c{i:03d}" for i in range(10, 30)} & {r[0] for r in _rows(conn, _compile(conn, tokens, scope))}


def test_a_scoped_call_reads_its_scope_first_and_scores_only_its_windows():
    sql = vc.compile_vec_ops("similar:probe decay:7 pool:5", "SELECT id FROM chunks WHERE session_id = 'x'")
    assert "m AS MATERIALIZED (SELECT s.id AS id FROM (SELECT id FROM chunks WHERE session_id = 'x') AS s)" in sql  # a DISTINCT here makes SQLite walk the whole table in id order
    assert "FROM serving_rows AS r CROSS JOIN q" in sql and "WHERE r.id IN (SELECT id FROM m)" in sql  # pushed into the view
    assert "AND w.id IN (SELECT id FROM m) GROUP BY w.id UNION ALL" in sql


def test_an_unscoped_call_is_unchanged():
    sql = vc.compile_vec_ops("similar:probe pool:5 decay:7")
    assert "m AS MATERIALIZED" not in sql and "WHERE w.id IN" not in sql


# -- a scope reads its codes, then only the rows that could be in the answer ------

def _probes(conn):
    """Questions near a plain row, a windowed chunk's window, rows newer than the store and a hidden row."""
    at = lambda i: conn.execute("SELECT embedding FROM _raw_chunks WHERE id = ?", (i,)).fetchone()[0]
    window = conn.execute("SELECT embedding FROM _raw_chunk_windows WHERE chunk_id = 'c005' AND window_index = 1").fetchone()[0]
    return {"plain": at("c040"), "window": window, "new": at("new1"), "rewritten": at("c001"), "hidden": at("c011"),
            **{f"random{i}": vec() for i in range(6)}}


_WIDE = "SELECT id FROM _raw_chunks WHERE id <> 'c077'"


def _scoped(conn, k, scope=_WIDE, change=lambda sql: sql):
    # A pool of 4k, so that the bound and not the pool decides what is read.
    return _rows(conn, change(vc._compile_scoped(vc._embed("probe", 256, "search_query: "), k, scope, pool=1)))


@pytest.mark.parametrize("lookups", [0, 20000])
def test_a_scoped_search_by_codes_equals_the_full_scan_of_the_scope(world, monkeypatch, lookups):
    conn, own, _table, check, _mp = world
    monkeypatch.setattr(vc, "WINDOW_LOOKUPS", lookups)  # 0: every scope takes the wide reading of the windows
    for c in (conn, own):
        for name, probe in _probes(conn).items():
            _embedder(c, {"probe": probe})
            for k in (1, 3, 10):
                _same(_scoped(c, k), _rows(c, check.form_plain("probe", k, _WIDE)))
            best = _scoped(c, 1)[0][0]
            assert {"plain": "c040", "window": "c005", "new": "new1", "rewritten": "c001"}.get(name, best) == best
            assert best not in HIDDEN


# Each part of the statement, removed: the comparison above must notice.
_PARTS = {
    "a bound wide enough": (r"coalesce\(\(SELECT me \+ eq FROM q\), 32 / 255\.0\)", "-0.2"),
    "rows newer than the store": (r"UNION ALL SELECT f\.n FROM m CROSS JOIN f ON f\.id = m\.id", ""),
    "the liveness test": (r"WHERE k\.n IN \(SELECT n FROM cand\) AND k\.live", "WHERE k.n IN (SELECT n FROM cand)"),
    "the windows": (r"FROM serving_window_vectors AS w CROSS JOIN q WHERE", "FROM serving_window_vectors AS w CROSS JOIN q WHERE 0 AND"),
    "the scope of the windows": (r"SELECT id FROM m WHERE \(SELECT count\(\*\) FROM m\) <= 0 OR id IN \(SELECT id FROM near\)", "SELECT id FROM near"),
    "the fallback when the scope is small": (r"CASE WHEN count\(\*\) < \d+ OR", "CASE WHEN"),
}


@pytest.mark.parametrize("part", list(_PARTS))
def test_the_comparison_fails_without_each_part(world, monkeypatch, part):
    conn, _own, _table, check, _mp = world
    monkeypatch.setattr(vc, "WINDOW_LOOKUPS", 0)
    pattern, without = _PARTS[part]

    def change(sql):
        changed, n = re.subn(pattern, without, sql)
        assert n == 1, part
        return changed

    differs = False
    for probe in _probes(conn).values():
        _embedder(conn, {"probe": probe})
        for scope in (_WIDE, "SELECT id FROM _raw_chunks WHERE id IN ('c005', 'c040', 'c041')", "SELECT id FROM _raw_chunks WHERE id BETWEEN 'c040' AND 'c070'"):
            for k in (1, 3, 10):
                differs = differs or [r[0] for r in _scoped(conn, k, scope, change)] != [r[0] for r in _rows(conn, check.form_plain("probe", k, scope))]
    assert differs


def test_a_wide_scope_reads_few_rows_in_full_precision(world):
    conn, *_ = world
    probe = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = 'c040'").fetchone()[0]
    _embedder(conn, {"probe": probe})  # a clear best answer: the bound leaves nearly everything out
    sql = vc._compile_scoped(vc._embed("probe", 256, "search_query: "), 1, _WIDE, pool=1)
    head = sql[:sql.index("SELECT id, score FROM (SELECT k.id")]
    read = lambda s: conn.execute(s + "SELECT count(*) FROM cand").fetchone()[0]
    assert read(head) < 10 < 150 < read(head.replace("coalesce((SELECT me + eq FROM q), 32 / 255.0)", "9.0"))


@pytest.mark.parametrize("tokens", ["similar:probe suppress:other decay:100000 pool:9", "similar:probe"])
def test_a_bent_or_whole_ranking_is_the_same_whichever_way_windows_are_read(world, monkeypatch, tokens):
    conn, *_ = world
    probes = _probes(conn)
    _embedder(conn, {"probe": probes["window"], "other": probes["plain"]})
    monkeypatch.setattr(vc, "WINDOW_LOOKUPS", 20000)
    by_id = _rows(conn, _compile(conn, tokens, _WIDE))
    monkeypatch.setattr(vc, "WINDOW_LOOKUPS", 0)
    sql = _compile(conn, tokens, _WIDE)
    _same(_rows(conn, sql), by_id)
    assert by_id[0][0] == "c005"
    broken = sql.replace("> 0) AS wide", "> 100000) AS wide")
    assert broken != sql and _rows(conn, broken) != by_id


@pytest.mark.parametrize("tokens", ["similar:probe decay:7 pool:5", "similar:probe pool:5"])
def test_a_small_scope_does_not_read_every_window(world, tokens):
    conn, *_ = world
    _embedder(conn, {"probe": _probes(conn)["plain"]})
    read = []
    conn.create_function("seen", 1, lambda i: (read.append(i), 1)[1])
    for view in ("serving_windows", "serving_window_vectors"):  # the same views, saying which rows are read
        name, sql = conn.execute("SELECT name, sql FROM temp.sqlite_schema WHERE name = ?", (view,)).fetchone()
        columns, body = sql.split(" AS ", 1)
        conn.execute(f"DROP VIEW temp.{view}")
        conn.execute(f"{columns.replace('CREATE VIEW', 'CREATE TEMP VIEW')} AS SELECT * FROM ({body}) AS counted WHERE seen(counted.id)")
    sql = _compile(conn, tokens, "SELECT id FROM _raw_chunks WHERE id = 'c040'")
    conn.execute(sql).fetchall()
    assert read == []  # c040 has no windows
    conn.execute(sql.replace("<= 20000", "<= 0").replace("> 20000", "> 0")).fetchall()
    assert read  # the check can fail: a wide scope reads them all


# -- a question may be a paragraph of ordinary words, on both doors ------------

PROSE = [
    ("similar:the user is\n   unhappy, and says so\n   pool:5", "the user is unhappy, and says so", 5, False, False),
    ("similar:the most recent message about search pool:3", "the most recent message about search", 3, False, False),
    ("similar:how diverse are the answers we got pool:3", "how diverse are the answers we got", 3, False, False),
    ("similar:does the score decay with age pool:3 decay", "does the score decay with age", 3, True, False),
    ("similar:something like: a table of contents pool:3", "something like: a table of contents", 3, False, False),
    ("similar:auth diverse suppress:jwt pool:4", "auth", 4, False, True),
    ("similar:auth recent pool:4", "auth", 4, True, False),
    ("similar:auth recent:7 limit:4", "auth", 4, True, False),
]


@pytest.mark.parametrize("text,similar,pool,decay,diverse", PROSE)
def test_ordinary_words_and_line_breaks_stay_in_the_question(text, similar, pool, decay, diverse):
    mine = vc.parse_tokens(text)
    assert (mine["similar"], mine["pool"], mine["decay"], mine["diverse"], mine["extra"]) == (similar, pool, decay, diverse, [])


def test_the_best_by_bm25_are_the_first_of_all_with_their_equals():
    db = _fixture_fts()
    rows = lambda *a, **k: db.execute("SELECT id, bm25 FROM (" + vc.compile_keyword(*a, own=True, **k) + ") ORDER BY bm25, id").fetchall()
    for term in ("sqlite", "memory", '"store views"', "nothing"):
        for test in (None, "c.id > 'c150'"):
            every = rows(term, test=test)
            assert "c004" not in {r[0] for r in every}
            for n in (1, 7, 1000):
                some = rows(term, limit=n, test=test)
                assert some[:n] == every[:n] and some == [r for r in every if not every[n:] or r[1] <= every[n - 1][1]], (term, test, n)


def test_a_word_search_reads_an_id_only_for_a_row_it_returns():
    db, seen = _fixture_fts(), []
    db.create_function("probe", 1, lambda rid: (seen.append(rid), rid)[1], deterministic=True)
    stmt = vc.compile_keyword("sqlite")
    marker = "WHERE c.rowid = h.rid) AS id"
    assert marker in stmt
    found = db.execute(f"SELECT id FROM ({stmt.replace(marker, 'WHERE c.rowid = probe(h.rid)) AS id')}) ORDER BY score DESC LIMIT 10").fetchall()
    assert len(found) == 10 and len(set(seen)) == 10


def test_a_word_search_gives_a_score_best_highest_and_sqlites_own_bm25():
    db = _fixture_fts()
    own = dict(db.execute("SELECT id, bm25 FROM (" + vc.compile_keyword("sqlite", own=True) + ")"))
    for pre in (None, "SELECT id FROM _raw_chunks WHERE id < 'c300'"):
        found = db.execute("SELECT * FROM (" + vc.compile_keyword("sqlite", pre) + ") ORDER BY score DESC, id")
        assert [c[0] for c in found.description] == ["id", "score", "bm25", "snippet"]
        rows = found.fetchall()
        assert all(r[2] == pytest.approx(own[r[0]]) for r in rows)
        assert [r[2] for r in rows] == sorted(r[2] for r in rows)      # the highest score is the lowest bm25


def test_the_searches_are_described_as_they_are():
    """What searches() says keyword() gives is what it gives."""
    db = _fixture_fts()
    said = {r[0]: r[1] for r in db.execute(vc.searches({"words", "vectors"}))}
    columns = [c[0] for c in db.execute("SELECT * FROM (" + vc.compile_keyword("sqlite") + ")").description]
    assert re.sub(r" \([^)]*\)", "", said["keyword(words, scope)"]).split(", ") == columns
    assert said["vec_ops(tokens, scope)"].startswith("id, score")
    assert db.execute(vc.searches({"words"})).fetchall() == db.execute(vc.searches({"words", "vectors"})).fetchall()[:1]
    assert db.execute(vc.searches(set())).fetchall() == []
