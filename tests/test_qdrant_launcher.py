"""flexsql on a database in Qdrant, and on one that says sqlite-vec: the same rows, and no way from one to the other."""

import json
import os
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest

from flex.retrieve import qdrant_search as qs

from tests.test_qdrant_search import World, pytestmark, server  # noqa: F401

FLEXSQL = Path(__file__).resolve().parents[1] / "flexsql" / "sqlite3"
SEARCH = "SELECT v.id, round(v.score, 6) AS score FROM vec_ops('centroid:c001,c002 suppress_none pool:9'%s) v ORDER BY v.score DESC, v.id;".replace(" suppress_none", "")
SCOPES = ("", ", 'SELECT id FROM transcript WHERE type = ''user'''", ", 'SELECT id FROM _raw_chunks WHERE id < ''c200'''")


@pytest.fixture
def cell(tmp_path, server):  # noqa: F811
    w = World(tmp_path)
    w.address, server.world = server.server_address, w
    (tmp_path / "qdrant").mkdir()
    shutil.copy(w.state, tmp_path / "qdrant" / f"src-{qs.FORMAT}.state.db")
    with sqlite3.connect(tmp_path / "registry.db") as r:
        r.execute("CREATE TABLE cells (name TEXT PRIMARY KEY, path TEXT, id TEXT, active INTEGER)")
        r.execute("INSERT INTO cells VALUES ('src', ?, 'src', 1)", (w.path,))
    r.close()
    at = "%s:%s" % w.address
    w.env = {**os.environ, "FLEX_HOME": str(tmp_path), "FLEXSQL_REGISTRY": str(tmp_path / "registry.db"), "FLEXSQL_HISTORY_DB": str(tmp_path / "history.db"),
             "FLEXSQL_QDRANT": at, "FLEXSQL_EMBEDDER": at, "FLEXSQL_VECTOR_TRACE": str(tmp_path / "trace")}
    w.trace = tmp_path / "trace"
    return w


def ask(cell, sql, **env):
    done = subprocess.run([str(FLEXSQL), "-readonly", "-json", "src"], input=sql, text=True, capture_output=True, env={**cell.env, **env})
    return done.returncode, done.stderr, json.loads(done.stdout or "[]")


def notes(cell):
    return [json.loads(line)["note"] for line in cell.trace.read_text().splitlines()] if cell.trace.exists() else []


def says(cell, key, value):
    with sqlite3.connect(cell.path) as db:
        db.execute("INSERT OR REPLACE INTO _meta VALUES (?, ?)", (key, value))
    db.close()


@pytest.mark.parametrize("scope", SCOPES)
def test_both_engines_give_the_same_rows_and_neither_stands_in_for_the_other(cell, scope):
    code, error, rows = ask(cell, SEARCH % scope)  # nothing said: Qdrant
    assert code == 0 and len(rows) == 9 and notes(cell) == ["served"], error
    cell.fault = "error"
    code, error, none = ask(cell, SEARCH % scope)
    assert code != 0 and none == [] and "goes through Qdrant, which did not answer" in error
    cell.fault, asked = None, len(cell.calls)
    code, error, none = ask(cell, SEARCH % scope, FLEXSQL_QDRANT="127.0.0.1:1")
    assert code != 0 and none == [] and "did not answer" in error
    says(cell, "vec:search", "sqlite-vec")
    assert ask(cell, SEARCH % scope)[2] == rows and len(cell.calls) == asked
    says(cell, "vec:search", "faiss")
    assert "'qdrant' or 'sqlite-vec'" in ask(cell, SEARCH % scope)[1]


@pytest.mark.parametrize("comment", ("-- it's a comment\n", "/* it's a comment */ ", "-- vec_ops('a', 'b') and it's\n"))
def test_a_comment_hides_no_search(cell, comment):
    code, error, rows = ask(cell, comment + SEARCH % "")
    assert code == 0 and rows == ask(cell, SEARCH % "")[2] and len(rows) == 9, error


def test_words_are_found_with_qdrant_down(cell):
    with sqlite3.connect(cell.path) as db:
        db.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content)")
        db.execute("INSERT INTO chunks_fts(rowid, content) SELECT rowid, content FROM _raw_chunks")
    db.close()
    code, error, rows = ask(cell, "SELECT count(*) AS n FROM keyword('x');", FLEXSQL_QDRANT="127.0.0.1:1")
    assert code == 0 and rows[0]["n"] > 100, error


def test_a_saved_querys_parameter_reaches_the_scope(cell, tmp_path):
    preset = tmp_path / "p.sql"
    preset.write_text("-- @name: p\n-- @cell: src\n-- @params: session (required)\n\n-- @query: rows\n"
                      "SELECT v.id, round(v.score, 6) AS s FROM vec_ops('centroid:c001,c002 pool:5', 'SELECT id FROM transcript WHERE session_id = :session') v ORDER BY s DESC, v.id;\n")
    run = lambda: subprocess.run([str(FLEXSQL), "-readonly", str(preset), "session=s1"], text=True, capture_output=True, env=cell.env)
    on = run()
    says(cell, "vec:search", "sqlite-vec")
    off = run()
    assert on.returncode == 0 and on.stdout.count("|") == 5 and on.stdout == off.stdout, on.stderr
    assert notes(cell) == ["served"]


def test_a_refused_scope_is_refused_before_anything_is_asked(cell):
    code, error, _ = ask(cell, SEARCH % ", 'SELECT name FROM fsdir(''/'')'", FLEXSQL_DATABASES="src")
    assert code != 0 and "fsdir" in error and cell.calls == []
    code, error, _ = ask(cell, "SELECT * FROM vec_ops('centroid:c001 pool:3') v, keyword('x', 'SELECT id FROM pragma_database_list') k;", FLEXSQL_DATABASES="src")
    assert code != 0, "a word search's pre-filter beside a search by meaning is checked too"


def test_a_question_put_wrongly_is_told_how_to_be_put(cell):
    for sql, word in (("SELECT * FROM vec_ops('centroid:c001');", "add pool:10"), ("SELECT * FROM vec_ops('centroid:c001 diverse');", "add pool:10"),
                      ("CREATE TEMP TABLE mine AS SELECT id FROM _raw_chunks;" + SEARCH % ", 'SELECT id FROM mine'", "temporary table")):
        code, error, _ = ask(cell, sql)
        assert code != 0 and word in error and "did not answer" not in error, (sql, error)


@pytest.mark.parametrize("engine", ["qdrant", "sqlite-vec"])
def test_no_number_a_shape_word_and_diverse_work_on_either_engine(cell, engine):
    says(cell, "vec:search", engine)
    scope = SCOPES[2]
    code, error, rows = ask(cell, f"SELECT count(*) AS n FROM vec_ops('centroid:c001'{scope});")
    assert code == 0 and rows[0]["n"] > 100, error
    code, error, rows = ask(cell, f"SELECT v._community AS c FROM vec_ops('centroid:c001 pool:40 communities'{scope}) v;")
    assert code == 0 and len(rows) == 40 and {type(r["c"]) for r in rows} == {int}, error
    code, error, spread = ask(cell, f"SELECT v.id, v.score FROM vec_ops('centroid:c001 diverse pool:8'{scope}) v;")
    best = [r["id"] for r in ask(cell, f"SELECT v.id FROM vec_ops('centroid:c001 pool:24'{scope}) v;")[2]]
    assert code == 0 and len(spread) == 8 and {r["id"] for r in spread} <= set(best) and [r["id"] for r in spread] != best[:8], error


@pytest.mark.parametrize("engine", ["qdrant", "sqlite-vec"])
@pytest.mark.parametrize("pool", ["", " pool:9", " suppress:beta pool:9"])
def test_a_filter_whose_column_has_another_name_is_still_the_filter(cell, engine, pool):
    says(cell, "vec:search", engine)
    says(cell, "vec:embed", "server")
    sql = f"SELECT v.id FROM vec_ops('centroid:c001{pool}', 'SELECT %s FROM _edges_source WHERE source_id = ''s1''') v ORDER BY v.id;"
    inside = {f"c{i:03d}" for i in range(700) if i % 9 and i % 3 == 1}
    code, error, rows = ask(cell, sql % "chunk_id")
    assert code == 0 and rows and {r["id"] for r in rows} <= inside, error
    assert rows == ask(cell, sql % "chunk_id AS id")[2]
    code, error, _ = ask(cell, sql % "chunk_id, source_id")
    assert code != 0 and "has to be called id" in error
    code, error, _ = ask(cell, sql % "source_id")  # one column, and not the ids of rows
    assert code != 0 and "not ids of rows" in error


@pytest.mark.parametrize("command", [".parameter", ".param"])
@pytest.mark.parametrize("pool", ["", " pool:9"])
def test_a_parameter_reaches_the_filter_and_an_unset_one_is_said(cell, command, pool):
    sql = f"SELECT v.id FROM vec_ops('centroid:c001{pool}', 'SELECT r.id FROM _raw_chunks r WHERE r.id < :last') v ORDER BY v.id;"
    code, error, rows = ask(cell, f"{command} set :last 'c100'\n{sql}")
    assert code == 0 and len(rows) > 8 and all(r["id"] < "c100" for r in rows), error
    code, error, _ = ask(cell, sql)
    assert code != 0 and ":last has no value" in error


@pytest.mark.parametrize("engine", ["qdrant", "sqlite-vec"])
def test_rows_with_no_vector_yet_are_mentioned(cell, engine):
    says(cell, "vec:search", engine)
    with sqlite3.connect(cell.path) as db:
        db.execute("UPDATE _raw_chunks SET embedding = NULL WHERE id IN ('c003', 'c004', 'c005')")
    db.close()
    code, error, rows = ask(cell, SEARCH % SCOPES[2])
    assert code == 0 and len(rows) == 9 and "3 rows of what was searched have no vector yet" in error
