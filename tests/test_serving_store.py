import os
import random
import sqlite3
import struct

import pytest

from flex.retrieve import serving_store, sqlvec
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
RNG = random.Random(5)


def vec(dim=768):
    x = [RNG.gauss(0, 1) for _ in range(dim)]
    n = sum(c * c for c in x) ** 0.5
    return struct.pack(f"{dim}f", *[c / n for c in x])


def source(path):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
    db.executemany("INSERT INTO _meta VALUES (?, ?)", [("vec:model", "nomic-v1.5-fp32"), ("vec:serve_dim", "256")])
    db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER)")
    db.execute("CREATE TABLE _raw_chunk_windows(chunk_id TEXT NOT NULL, window_index INTEGER NOT NULL, "
               "embedding BLOB NOT NULL, PRIMARY KEY (chunk_id, window_index)) WITHOUT ROWID")
    ensure_vector_generations(db)
    for i in range(300):
        db.execute("INSERT INTO _raw_chunks VALUES (?, ?, ?, ?)", (f"c{i:03d}", "x", vec() if i % 17 else None, 1000 + i))
    for i in (5, 6):
        for w in range(3):
            db.execute("INSERT INTO _raw_chunk_windows VALUES (?, ?, ?)", (f"c{i:03d}", w, vec()))
    db.commit()
    return db


def snapshot(store, t):
    con = sqlite3.connect(store)
    sqlvec.load(con)
    rows = {
        "vectors": sorted(con.execute(f"SELECT id, v FROM {t}")),
        "ids": sorted(con.execute(f"SELECT id, rid, ts FROM {t}_ids")),
        "codes": sorted(con.execute(f"SELECT m.id, k.q FROM {t}_i8 AS k JOIN {t}_ids AS m ON m.n = k.n")),
        "windows": sorted(con.execute(f"SELECT id, w, v FROM {t}_win")),
        "orphans": con.execute(f"SELECT count(*) FROM {t}_i8 WHERE n NOT IN (SELECT n FROM {t}_ids)").fetchone()[0],
    }
    con.close()
    return rows


def test_a_store_inside_the_database_equals_the_store_file(tmp_path):
    src_path, store = str(tmp_path / "src.db"), str(tmp_path / "s.db")
    db = source(src_path)
    serving_store.build(store, src_path, "src")
    serving_store.build(src_path, src_path, "src", inside=True)

    def inside(path):
        con = sqlite3.connect(path)
        sqlvec.load(con)
        out = {
            "vectors": sorted(con.execute("SELECT id, v FROM _srv")),
            "ids": sorted(con.execute("SELECT id, rid, ts FROM _srv_ids")),
            "codes": sorted(con.execute("SELECT m.id, k.q FROM _srv_i8 AS k JOIN _srv_ids AS m ON m.n = k.n")),
            "windows": sorted(con.execute("SELECT id, w, v FROM _srv_win")),
        }
        con.close()
        return out

    def same():
        want = snapshot(store, "src")
        got = inside(src_path)
        assert {k: want[k] for k in got} == got

    same()
    db.execute("INSERT INTO _raw_chunks VALUES ('new1', 'x', ?, 5)", (vec(),))
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c001'", (vec(),))
    db.execute("DELETE FROM _raw_chunks WHERE id='c003'")
    db.execute("UPDATE _raw_chunks SET embedding=NULL WHERE id='c004'")
    db.commit()
    assert serving_store.apply(store, src_path, "src")["mode"] == "apply"
    assert serving_store.apply(src_path, src_path, "src", inside=True)["mode"] == "apply"
    same()
    # The source's own tables are untouched: the change log holds only the writes above.
    assert db.execute("SELECT count(*) FROM _vector_changes").fetchone()[0] > 0
    names = {r[0] for r in db.execute("SELECT name FROM sqlite_schema")}
    assert {"_srv", "_srv_ids", "_srv_i8", "_srv_win", "_srv_meta"} <= names
    # An unchanged source is left alone.
    assert serving_store.apply(src_path, src_path, "src", inside=True)["changed"] == 0


def test_apply_equals_a_fresh_build(tmp_path):
    src_path, store, fresh = str(tmp_path / "src.db"), str(tmp_path / "s.db"), str(tmp_path / "f.db")
    db = source(src_path)
    first = serving_store.build(store, src_path, "src")
    assert first["mode"] == "build" and first["rows"] == 300 - len(range(0, 300, 17))

    db.execute("INSERT INTO _raw_chunks VALUES ('new1', 'x', ?, 5)", (vec(),))           # insert
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c001'", (vec(),))           # rewrite
    db.execute("UPDATE _raw_chunks SET id='c002-renamed' WHERE id='c002'")                # rename
    db.execute("DELETE FROM _raw_chunks WHERE id='c003'")                                 # delete
    db.execute("UPDATE _raw_chunks SET embedding=NULL WHERE id='c004'")                   # unembed
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c017'", (vec(),))           # late embedding
    db.execute("UPDATE _raw_chunks SET timestamp=99 WHERE id='c018'")                      # restamp
    db.execute("DELETE FROM _raw_chunk_windows WHERE chunk_id='c005'")
    db.execute("INSERT INTO _raw_chunk_windows VALUES ('c005', 0, ?)", (vec(),))
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c005'", (vec(),))           # windows rewritten with it
    db.commit()

    applied = serving_store.apply(store, src_path, "src")
    assert applied["mode"] == "apply" and applied["changed"] >= 6
    serving_store.build(fresh, src_path, "src")
    a, b = snapshot(store, "src"), snapshot(fresh, "src")
    assert a["orphans"] == 0
    for key in ("vectors", "ids", "codes", "windows"):
        assert a[key] == b[key], key


def _max_e(store, t="src"):
    con = sqlite3.connect(store)
    row = con.execute("SELECT value FROM _meta WHERE key = ?", (f"{t}:max_e",)).fetchone()
    con.close()
    return float(row[0]) if row else None


def test_the_largest_quantization_error_follows_the_codes_through_build_apply_and_fill(tmp_path):
    src_path, store, fresh = str(tmp_path / "src.db"), str(tmp_path / "s.db"), str(tmp_path / "f.db")
    db = source(src_path)
    serving_store.build(store, src_path, "src")
    con = sqlite3.connect(store)
    rows = con.execute("SELECT x.v, k.q FROM src_ids AS m JOIN src AS x ON x.id = m.id JOIN src_i8 AS k ON k.n = m.n").fetchall()
    con.close()
    want = max(serving_store.quantization_error(v, q) for v, q in rows)
    assert _max_e(store) == pytest.approx(want, rel=1e-9)        # the stored maximum is the largest row error, rounded up
    assert 0.02 < want < 16 / 255 * 1.0001                       # under the worst case, and not zero
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c001'", (vec(),))
    db.execute("DELETE FROM _raw_chunks WHERE id='c003'")
    db.execute("INSERT INTO _raw_chunks VALUES ('new1', 'x', ?, 5)", (vec(),))
    db.commit()
    before = _max_e(store)
    serving_store.apply(store, src_path, "src")
    serving_store.build(fresh, src_path, "src")
    assert _max_e(store) >= _max_e(fresh) - 1e-12 and _max_e(store) >= before - 1e-12   # apply only grows it
    # a table with no value keeps none through apply, and fill_max_error writes the exact maximum
    con = sqlite3.connect(store)
    con.execute("DELETE FROM _meta WHERE key = 'src:max_e'")
    con.commit()
    con.close()
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c002'", (vec(),))
    db.commit()
    serving_store.apply(store, src_path, "src")
    assert _max_e(store) is None
    serving_store.build(fresh, src_path, "src")
    assert serving_store.fill_max_error(store, src_path, "src")["max_e"] == pytest.approx(_max_e(fresh), rel=1e-9)
    assert _max_e(store) == pytest.approx(_max_e(fresh), rel=1e-9)


def test_apply_with_nothing_new_changes_nothing(tmp_path):
    src_path, store = str(tmp_path / "src.db"), str(tmp_path / "s.db")
    source(src_path)
    serving_store.build(store, src_path, "src")
    before = snapshot(store, "src")
    assert serving_store.apply(store, src_path, "src")["changed"] == 0
    assert snapshot(store, "src") == before


def test_contract_change_rebuilds(tmp_path):
    src_path, store = str(tmp_path / "src.db"), str(tmp_path / "s.db")
    db = source(src_path)
    serving_store.build(store, src_path, "src")
    db.execute("UPDATE _meta SET value='other-model' WHERE key='vec:model'")
    db.commit()
    assert serving_store.apply(store, src_path, "src")["mode"] == "build"


def test_unchanged_source_whose_log_starts_later_is_not_rebuilt(tmp_path):
    src_path, store = str(tmp_path / "src.db"), str(tmp_path / "s.db")
    db = source(src_path)
    # Triggers installed after the last write: the log's first generation is ahead.
    db.execute("UPDATE _vector_generations SET generation = generation + 2 WHERE relation = '_raw_chunks#changes'")
    db.commit()
    serving_store.build(store, src_path, "src")
    assert serving_store.apply(store, src_path, "src")["mode"] == "apply"
