import os
import sqlite3

import pytest

from flex.retrieve import sqlvec


def _available() -> bool:
    if os.environ.get("FLEX_SQLITE_VEC"):
        return True
    try:
        import sqlite_vec  # noqa: F401
    except ImportError:
        return False
    return True


pytestmark = pytest.mark.skipif(not _available(), reason="sqlite-vec not installed")


def test_load_and_score(tmp_path):
    store = tmp_path / "serving.db"
    s = sqlite3.connect(store)
    s.execute("CREATE TABLE t(id TEXT PRIMARY KEY, v BLOB)")
    s.execute("INSERT INTO t VALUES ('a', ?), ('b', ?)", (
        sqlite3.Binary(bytes(__import__('struct').pack('2f', 1.0, 0.0))),
        sqlite3.Binary(bytes(__import__('struct').pack('2f', 0.0, 1.0)))))
    s.commit(); s.close()
    c = sqlite3.connect(":memory:")
    assert sqlvec.load(c).startswith("v")
    sqlvec.attach_serving(c, str(store))
    rows = c.execute(
        "SELECT id, 1 - vec_distance_l2(v, vec_f32('[1,0]')) * vec_distance_l2(v, vec_f32('[1,0]')) / 2 AS s "
        "FROM serving.t ORDER BY s DESC").fetchall()
    assert [r[0] for r in rows] == ["a", "b"]
    assert abs(rows[0][1] - 1.0) < 1e-6


def test_missing_extension_names_the_remedy(monkeypatch, tmp_path):
    monkeypatch.delenv("FLEX_SQLITE_VEC", raising=False)
    monkeypatch.setitem(__import__('sys').modules, "sqlite_vec", None)
    monkeypatch.setattr(sqlvec, "CHECKOUT_BUILD", tmp_path / "absent.so")
    with pytest.raises(RuntimeError, match="FLEX_SQLITE_VEC"):
        sqlvec.load(sqlite3.connect(":memory:"))


def test_the_checkout_build_is_used_when_nothing_else_names_one(monkeypatch):
    named = os.environ.get("FLEX_SQLITE_VEC")
    if not named:
        pytest.skip("needs a build named by FLEX_SQLITE_VEC")
    from pathlib import Path
    monkeypatch.delenv("FLEX_SQLITE_VEC")
    monkeypatch.setitem(__import__('sys').modules, "sqlite_vec", None)
    monkeypatch.setattr(sqlvec, "CHECKOUT_BUILD", Path(named + ".so"))
    assert sqlvec.load(sqlite3.connect(":memory:")).startswith("v")
