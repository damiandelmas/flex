"""The store views give the same answers as flex's own scoring statements.

Plain-SQL forms (reference_forms.py), over serving_rows, serving_windows and
serving_codes, are compared with Store.nearest (what vec_ops()
runs for a plain search), with rows embedded since the store, a hidden session
and windowed chunks in play, over the store and over the database's own
embeddings.
"""

import importlib.util
import os
import random
import sqlite3
import struct
from pathlib import Path

import pytest

from flex.retrieve import serving_store, sqlvec, store_sql
from flex.retrieve.vector_generation import ensure_vector_generations


def _available() -> bool:
    if os.environ.get("FLEX_SQLITE_VEC"):
        return True
    try:
        import sqlite_vec  # noqa: F401
    except ImportError:
        return False
    return True


pytestmark = pytest.mark.skipif(not _available(), reason="sqlite-vec not installed")
ROOT = Path(__file__).resolve().parents[1]
RNG = random.Random(11)
HIDDEN = {f"c{i:03d}" for i in range(10, 30)} | {"c006"}


def vec(dim=768):
    x = [RNG.gauss(0, 1) for _ in range(dim)]
    n = sum(c * c for c in x) ** 0.5
    return struct.pack(f"{dim}f", *[c / n for c in x])


def _check():
    spec = importlib.util.spec_from_file_location("reference_forms", ROOT / "tests" / "reference_forms.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def source(path):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
    db.executemany("INSERT INTO _meta VALUES (?, ?)", [("vec:model", "nomic-v1.5-fp32"), ("vec:serve_dim", "256")])
    db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER)")
    db.execute("CREATE TABLE _raw_chunk_windows(chunk_id TEXT NOT NULL, window_index INTEGER NOT NULL, "
               "embedding BLOB NOT NULL, PRIMARY KEY (chunk_id, window_index)) WITHOUT ROWID")
    db.execute("CREATE TABLE _edges_source(chunk_id TEXT, source_id TEXT)")
    db.execute("CREATE TABLE _coding_agent_source_visibility(source_id TEXT PRIMARY KEY, visible INTEGER)")
    db.executemany("INSERT INTO _coding_agent_source_visibility VALUES (?, ?)", [("seen", 1), ("unseen", 0)])
    ensure_vector_generations(db)
    for i in range(200):
        cid = f"c{i:03d}"
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?, ?, ?)", (cid, "x", vec() if i % 17 else None, 1000 + i))
        db.execute("INSERT INTO _edges_source VALUES (?, ?)", (cid, "unseen" if cid in HIDDEN else "seen"))
    for i in (5, 6):
        for w in range(3):
            db.execute("INSERT INTO _raw_chunk_windows VALUES (?, ?, ?)", (f"c{i:03d}", w, vec()))
    db.commit()
    return db


def literal_vector(blob: bytes) -> str:
    return f"vec_normalize(vec_slice(vec_f32(X'{blob.hex()}'), 0, 256))"


@pytest.fixture
def world(tmp_path, monkeypatch):
    src, store = str(tmp_path / "src.db"), str(tmp_path / "store.db")
    db = source(src)
    serving_store.build(store, src, "src")
    # After the build: a new row and a rewritten one, read from the source until the next apply.
    db.execute("INSERT INTO _raw_chunks VALUES ('new1', 'x', ?, 5)", (vec(),))
    db.execute("INSERT INTO _edges_source VALUES ('new1', 'seen')")
    db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = 'c001'", (vec(),))
    db.commit()
    db.close()
    from tests.serving_table import ServingTable
    conn = sqlite3.connect(src)
    sqlvec.load(conn)
    sqlvec.attach_serving(conn, store)
    table = ServingTable(conn, "src")
    store_sql.create_views(conn, store_sql.store_views(table.store(), table.ids))
    own = sqlite3.connect(src)
    sqlvec.load(own)
    tables = {r[0] for r in own.execute("SELECT name FROM sqlite_schema")}
    store_sql.create_views(own, store_sql.own_views(tables, 256))
    check = _check()
    return conn, own, table, check, monkeypatch


def _rows(conn, sql):
    return [(r[0], float(r[1])) for r in conn.execute(sql)]


def _same(a, b):
    assert [i for i, _ in a] == [i for i, _ in b]
    assert max((abs(x - y) for (_, x), (_, y) in zip(a, b)), default=0.0) <= 1e-6


@pytest.mark.parametrize("probe", ["c040", "c011", "c005", "new1", "c001"])
def test_plain_and_exact_forms_equal_flex_scoring(world, probe):
    conn, own, table, check, monkeypatch = world
    if probe == "c005":
        blob = conn.execute("SELECT embedding FROM _raw_chunk_windows WHERE chunk_id = 'c005' AND window_index = 1").fetchone()[0]
    else:
        blob = conn.execute("SELECT embedding FROM _raw_chunks WHERE id = ?", (probe,)).fetchone()[0]
    q = literal_vector(blob)
    monkeypatch.setattr(check, "_q", lambda text: q)
    expected = [(r[1], float(r[2])) for r in conn.execute(table.store().nearest(q, 10))]
    plain = _rows(conn, check.form_plain("x"))
    _same(plain, expected)
    _same(_rows(conn, check.form_exact("x")), expected)
    _same(_rows(own, check.form_plain("x")), expected)
    _same(_rows(own, check.form_exact("x")), expected)
    ids = [i for i, _ in plain]
    assert len(set(ids)) == len(ids)
    assert not HIDDEN & set(ids)
    if probe in ("c040", "c005", "new1", "c001"):
        assert ids[0] == probe


def test_a_read_only_engine_connection_gets_the_views_and_stays_read_only(world):
    conn, own, *_ = world
    for c in (conn, own):
        c.execute("PRAGMA query_only=ON")
        store_sql.create_views(c, [s for s in store_sql.own_views({"_raw_chunks"}, 256)])
        assert c.execute("PRAGMA query_only").fetchone()[0] == 1
        assert c.execute("SELECT count(*) FROM serving_rows").fetchone()[0] > 0
        with pytest.raises(sqlite3.OperationalError):
            c.execute("CREATE TABLE should_not_exist(x)")


def test_views_over_tables_kept_inside_the_database_equal_those_over_the_store_file(tmp_path):
    src, store = str(tmp_path / "src.db"), str(tmp_path / "store.db")
    db = source(src)
    serving_store.build(store, src, "src")
    serving_store.build(src, src, "src", inside=True)
    db.execute("INSERT INTO _raw_chunks VALUES ('new1', 'x', ?, 5)", (vec(),))
    db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = 'c001'", (vec(),))
    db.commit()
    from tests.serving_table import ServingTable, inside_table
    a = sqlite3.connect(src)
    sqlvec.load(a)
    sqlvec.attach_serving(a, store)
    t = ServingTable(a, "src")
    store_sql.create_views(a, store_sql.store_views(t.store(), t.ids))
    b = sqlite3.connect(src)
    sqlvec.load(b)
    t2 = inside_table(b)
    assert t2 is not None and t2.vectors == 'main."_srv"'
    store_sql.create_views(b, store_sql.store_views(t2.store(), t2.ids))
    for view in ("serving_rows", "serving_windows", "serving_hidden"):
        assert sorted(a.execute(f"SELECT id FROM {view}")) == sorted(b.execute(f"SELECT id FROM {view}")), view
    assert sorted(a.execute("SELECT n, id, live FROM serving_codes")) != [] and \
        {r[1:] for r in a.execute("SELECT n, id, live FROM serving_codes")} == {r[1:] for r in b.execute("SELECT n, id, live FROM serving_codes")}


def test_views_leave_out_hidden_sessions_and_list_them(world):
    conn, own, *_ = world
    for c in (conn, own):
        assert not HIDDEN & {r[0] for r in c.execute("SELECT id FROM serving_rows")}
        assert not HIDDEN & {r[0] for r in c.execute("SELECT id FROM serving_windows")}
        assert not HIDDEN & {r[0] for r in c.execute("SELECT id FROM serving_codes WHERE live")}
        assert HIDDEN <= {r[0] for r in c.execute("SELECT id FROM serving_hidden")}


def test_a_source_without_a_row_is_hidden_only_where_something_is(tmp_path):
    """A document database keeps the table and hides nothing; a document added after its last refresh is still found."""
    from flex.modules.claude_code.source_visibility import hidden_ids

    db = sqlite3.connect(tmp_path / "documents.db")
    db.executescript("""CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
        CREATE TABLE _raw_sources(source_id TEXT PRIMARY KEY); CREATE TABLE _edges_source(chunk_id TEXT, source_id TEXT);
        CREATE TABLE _coding_agent_source_visibility(source_id TEXT PRIMARY KEY, visible INTEGER, reason TEXT, basis TEXT DEFAULT '', generation INTEGER DEFAULT 0, updated_at INTEGER);
        INSERT INTO _raw_chunks(id) VALUES ('old1'), ('new1'); INSERT INTO _raw_sources VALUES ('old'), ('new');
        INSERT INTO _edges_source VALUES ('old1', 'old'), ('new1', 'new'); INSERT INTO _coding_agent_source_visibility(source_id, visible) VALUES ('old', 1);""")
    db.execute("CREATE INDEX idx_es_source ON _edges_source(source_id)")
    store = store_sql.Store("v", {"_edges_source", store_sql.VISIBILITY})
    stepped = store_sql.Store("v", {"_edges_source", store_sql.VISIBILITY, "idx_es_source"})      # the same rows, by the index
    assert "RECURSIVE" in stepped.hidden() and "RECURSIVE" not in store.hidden()

    def hidden():
        found = {r[0] for r in db.execute(store.hidden())}
        assert found == {r[0] for r in db.execute(stepped.hidden())}
        return found
    asked = lambda: (hidden(), {r[0] for r in db.execute(f"SELECT x.id FROM _raw_chunks AS x WHERE NOT ({store.visible_row('x')})")})
    assert asked() == (set(), set())
    db.execute("INSERT INTO _raw_sources VALUES ('kept back')")
    db.execute("INSERT INTO _coding_agent_source_visibility(source_id, visible) VALUES ('kept back', 0)")      # now there is a policy
    assert asked() == ({"new1"}, {"new1"})
    db.execute("DELETE FROM _coding_agent_source_visibility WHERE visible = 0")
    import flex.modules.claude_code.source_visibility as policy
    current, policy.source_visibility_is_current = policy.source_visibility_is_current, lambda conn: True
    try:
        assert hidden_ids(db) == set()
    finally:
        policy.source_visibility_is_current = current


def test_rows_embedded_since_the_store_are_read_from_the_source(world):
    conn, own, *_ = world
    store_rows = dict(conn.execute("SELECT id, v FROM serving_rows"))
    own_rows = dict(own.execute("SELECT id, v FROM serving_rows"))
    assert store_rows.keys() == own_rows.keys()
    assert "new1" in store_rows
    assert store_rows["c001"] == own_rows["c001"]
    assert conn.execute("SELECT count(*) FROM serving_codes WHERE n < 0").fetchone()[0] == 2
