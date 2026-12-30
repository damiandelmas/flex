"""SQL that comes from a file or a cell and runs while a cell is built may only read."""
import sqlite3

import pytest

from flex.mcp_core import search_authorizer


@pytest.fixture
def db():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE t(a)")
    db.execute("INSERT INTO t VALUES (1)")
    db.set_authorizer(search_authorizer)
    return db


def test_it_reads(db):
    assert db.execute("WITH x AS (SELECT a FROM t) SELECT count(*) FROM x").fetchone() == (1,)
    assert db.execute("PRAGMA table_info(t)").fetchone()[1] == "a"


@pytest.mark.parametrize("sql", ["DELETE FROM t", "CREATE TEMP TABLE x(a)", "ATTACH ':memory:' AS y", "PRAGMA query_only=OFF", "DROP TABLE t"])
def test_it_does_nothing_else(db, sql):
    with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
        db.execute(sql)
