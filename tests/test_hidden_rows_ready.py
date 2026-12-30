"""The rows of hidden sessions stand ready in a table, and it is right after any change by anyone."""
import random
import sqlite3

import pytest

from flex.modules.claude_code import source_visibility as sv
from flex.retrieve.store_sql import HIDDEN_KEEPERS, HIDDEN_ROWS, Store, own_views

VIS = sv.VISIBILITY_TABLE


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:", isolation_level=None)
    conn.executescript("""
        CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
        CREATE TABLE _edges_source (chunk_id TEXT NOT NULL, source_id TEXT NOT NULL, source_type TEXT, position INTEGER, PRIMARY KEY (chunk_id, source_id));
        CREATE INDEX idx_es_source ON _edges_source(source_id);""")
    sv.ensure_source_visibility_schema(conn)
    return conn


def _by_definition(conn):
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")} - {HIDDEN_ROWS}
    return set(conn.execute(f"SELECT c.rowid, c.id FROM _raw_chunks AS c WHERE c.id IN ({Store('', names, '_raw_chunks').hidden()})"))


def _kept(conn):
    return set(conn.execute(f"SELECT rid, id FROM {HIDDEN_ROWS}"))


@pytest.mark.parametrize("seed", range(40))
def test_it_equals_the_definition_after_every_change(db, seed):
    rng = random.Random(seed)
    chunk, source = (lambda: f"c{rng.randrange(14)}"), (lambda: f"s{rng.randrange(5)}")
    changes = [
        lambda: ("INSERT OR IGNORE INTO _raw_chunks(id, content) VALUES (?, 'x')", (chunk(),)),
        lambda: ("INSERT OR REPLACE INTO _raw_chunks(id, content) VALUES (?, 'y')", (chunk(),)),
        lambda: ("DELETE FROM _raw_chunks WHERE id = ?", (chunk(),)),
        lambda: ("UPDATE OR IGNORE _raw_chunks SET id = ? WHERE id = ?", (chunk(), chunk())),
        lambda: ("INSERT OR IGNORE INTO _edges_source(chunk_id, source_id) VALUES (?, ?)", (chunk(), source())),
        lambda: ("INSERT OR REPLACE INTO _edges_source(chunk_id, source_id) VALUES (?, ?)", (chunk(), source())),
        lambda: ("UPDATE OR IGNORE _edges_source SET source_id = ? WHERE chunk_id = ?", (source(), chunk())),
        lambda: ("DELETE FROM _edges_source WHERE source_id = ?", (source(),)),
        lambda: ("DELETE FROM _edges_source WHERE chunk_id = ?", (chunk(),)),
        lambda: (f"INSERT INTO {VIS}(source_id, visible, basis) VALUES (?, ?, 't') ON CONFLICT(source_id) DO UPDATE SET visible = excluded.visible",
                 (source(), rng.random() < 0.6)),
        lambda: (f"INSERT OR REPLACE INTO {VIS}(source_id, visible, basis) VALUES (?, ?, 't')", (source(), rng.random() < 0.6)),
        lambda: (f"UPDATE {VIS} SET visible = ? WHERE source_id = ?", (rng.random() < 0.6, source())),
        lambda: (f"UPDATE {VIS} SET visible = 1", ()),
        lambda: (f"DELETE FROM {VIS} WHERE source_id = ?", (source(),)),
    ]
    for _ in range(rng.randrange(40)):
        db.execute(*rng.choice(changes)())
    assert sv.ensure_hidden_rows(db) and not sv.ensure_hidden_rows(db)
    seen = 0
    for _ in range(400):
        statement = rng.choice(changes)()
        db.execute(*statement)
        assert _kept(db) == _by_definition(db), statement
        seen += bool(_kept(db))
    assert seen > 50


def test_a_change_taken_back_leaves_it_as_it_was(db):
    db.executescript(f"INSERT INTO _raw_chunks(id) VALUES ('a'); INSERT INTO _edges_source VALUES ('a', 's', '', 0);"
                     f"INSERT INTO {VIS}(source_id, visible, basis) VALUES ('s', 1, 't');")
    sv.ensure_hidden_rows(db)
    db.execute("BEGIN")
    db.execute(f"UPDATE {VIS} SET visible = 0")
    assert _kept(db)
    db.execute("ROLLBACK")
    assert not _kept(db)


def test_search_reads_it_only_while_someone_keeps_it(db):
    db.executescript(f"INSERT INTO _raw_chunks(id) VALUES ('a'), ('b'); INSERT INTO _edges_source VALUES ('a', 's', '', 0), ('b', 't', '', 0);"
                     f"INSERT INTO {VIS}(source_id, visible, basis) VALUES ('s', 0, 't'), ('t', 1, 't');")
    names = lambda: {r[0] for r in db.execute("SELECT name FROM sqlite_master")}
    hidden = lambda: own_views(names(), 256)[0]
    assert HIDDEN_ROWS not in hidden()
    sv.ensure_hidden_rows(db)
    assert HIDDEN_ROWS in hidden() and set(HIDDEN_KEEPERS) <= names()
    db.execute(hidden())
    assert db.execute("SELECT id, rid FROM serving_hidden").fetchall() == [("a", 1)]
    db.execute("DROP VIEW serving_hidden")
    db.execute("DROP TRIGGER hidden_by_edge_insert")
    assert HIDDEN_ROWS not in hidden()          # found as before
    db.execute(hidden())
    assert db.execute("SELECT id, rid FROM serving_hidden").fetchall() == [("a", 1)]
    db.execute("DROP VIEW serving_hidden")
    assert sv.ensure_hidden_rows(db) and HIDDEN_ROWS in hidden()


def test_rows_numbered_anew_are_noticed(db):
    db.executescript(f"INSERT INTO _raw_chunks(rowid, id) VALUES (1, 'a'), (2, 'b'); INSERT INTO _edges_source VALUES ('b', 's', '', 0);"
                     f"INSERT INTO {VIS}(source_id, visible, basis) VALUES ('s', 0, 't');")
    sv.ensure_hidden_rows(db)
    db.execute("DROP TRIGGER hidden_by_chunk_delete")
    db.execute("UPDATE _raw_chunks SET rowid = 9 WHERE id = 'b'")
    assert sv.ensure_hidden_rows(db) and _kept(db) == {(9, "b")}
    db.execute("UPDATE _raw_chunks SET rowid = 12 WHERE id = 'b'")       # every trigger there, and still wrong
    assert sv.ensure_hidden_rows(db) and _kept(db) == {(12, "b")}


def test_two_processes_make_it_at_once(tmp_path, db):
    from concurrent.futures import ThreadPoolExecutor
    for n in range(10):
        path = tmp_path / f"{n}.db"
        with sqlite3.connect(path) as copy:
            db.backup(copy)
        copy.close()

        def make(_):
            conn = sqlite3.connect(path, timeout=30, isolation_level=None)
            try:
                return sv.ensure_hidden_rows(conn)
            finally:
                conn.close()
        with ThreadPoolExecutor(2) as pool:
            assert sorted(pool.map(make, range(2))) == [False, True]
