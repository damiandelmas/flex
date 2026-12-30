"""bump_vector_generation is idempotent and non-committing; the generation triggers."""

import sqlite3

import numpy as np
import pytest

from flex.retrieve.vector_generation import (
    bump_vector_generation,
    ensure_vector_generations,
    vector_generation,
)


def _blob(x: float) -> bytes:
    v = np.full(8, x, dtype=np.float32)
    v[0] = 1.0
    return v.tobytes()


def _legacy_db(path):
    db = sqlite3.connect(str(path))
    db.execute(
        "CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, "
        "embedding BLOB, timestamp REAL)"
    )
    db.execute("INSERT INTO _raw_chunks VALUES ('c0','x',NULL,1)")
    db.commit()
    return db


def _triggers(db):
    return {r[0] for r in db.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger'")}


def test_legacy_cell_gets_triggers_and_generation_advances(tmp_path):
    db = _legacy_db(tmp_path / "c.db")
    assert _triggers(db) == set()
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c0'", (_blob(2),))
    gen = bump_vector_generation(db, "_raw_chunks")
    db.commit()
    assert gen == 1  # untriggered UPDATE + explicit bump
    assert _triggers(db) == {"flex_vec_chunks_ai", "flex_vec_chunks_ad", "flex_vec_chunks_au"}
    assert vector_generation(db, "_raw_chunks") == 1


def test_second_bump_in_one_transaction_no_commit_no_ddl(tmp_path):
    db = _legacy_db(tmp_path / "c.db")
    ensure_vector_generations(db)
    db.commit()
    cookie = db.execute("PRAGMA schema_version").fetchone()[0]

    stmts = []
    db.set_trace_callback(stmts.append)
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c0'", (_blob(2),))
    g1 = bump_vector_generation(db, "_raw_chunks")
    assert db.in_transaction
    stmts.clear()
    g2 = bump_vector_generation(db, "_raw_chunks")
    assert g2 == g1 + 1
    assert db.in_transaction  # nothing committed the caller's transaction
    joined = " ".join(stmts).upper()
    assert "CREATE TRIGGER" not in joined and "DROP TRIGGER" not in joined
    assert "COMMIT" not in joined
    db.set_trace_callback(None)

    db.rollback()  # atomic with the caller's batch: whole thing undoes
    assert vector_generation(db, "_raw_chunks") == 0
    assert db.execute("SELECT embedding FROM _raw_chunks").fetchone()[0] is None
    assert db.execute("PRAGMA schema_version").fetchone()[0] == cookie


def test_triggers_created_once_and_repaired_when_changed(tmp_path):
    db = _legacy_db(tmp_path / "c.db")
    stmts = []
    db.set_trace_callback(stmts.append)
    ensure_vector_generations(db)
    ensure_vector_generations(db)
    db.set_trace_callback(None)
    creates = [s for s in stmts if s.upper().lstrip().startswith("CREATE TRIGGER")]
    assert len(creates) == 3

    db.execute("DROP TRIGGER flex_vec_chunks_au")
    db.execute("DROP TRIGGER flex_vec_chunks_ad")
    db.execute("CREATE TRIGGER flex_vec_chunks_ad AFTER DELETE ON _raw_chunks BEGIN SELECT 1; END")
    ensure_vector_generations(db)
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c0'", (_blob(3),))
    assert vector_generation(db, "_raw_chunks") == 1  # au trigger restored
    db.execute("DELETE FROM _raw_chunks WHERE id='c0'")
    assert vector_generation(db, "_raw_chunks") == 2  # ad trigger restored


def test_trigger_swap_is_one_transaction_and_steady_state_is_silent(tmp_path):
    db = _legacy_db(tmp_path / "c.db")
    db.isolation_level = None  # no implicit transactions: we see the real BEGIN
    stmts = []
    db.set_trace_callback(stmts.append)
    ensure_vector_generations(db)
    joined = [s.strip().upper() for s in stmts]
    begin = next(i for i, s in enumerate(joined) if s.startswith("BEGIN IMMEDIATE"))
    commit = max(i for i, s in enumerate(joined) if s == "COMMIT")
    ddl = [i for i, s in enumerate(joined) if "TRIGGER" in s and s.split()[0] in {"DROP", "CREATE"}]
    assert ddl and all(begin < i < commit for i in ddl)
    assert not db.in_transaction
    stmts.clear()
    ensure_vector_generations(db)
    joined = " ".join(stmts).upper()
    assert "CREATE TRIGGER" not in joined and "DROP TRIGGER" not in joined
    assert "BEGIN IMMEDIATE" not in joined and "COMMIT" not in joined


def test_trigger_swap_inside_callers_transaction_does_not_commit(tmp_path):
    db = _legacy_db(tmp_path / "c.db")
    db.execute("UPDATE _raw_chunks SET content='y'")
    assert db.in_transaction
    stmts = []
    db.set_trace_callback(stmts.append)
    ensure_vector_generations(db)
    joined = " ".join(stmts).upper()
    assert "BEGIN IMMEDIATE" not in joined and "COMMIT" not in joined
    assert db.in_transaction
    db.rollback()
    assert _triggers(db) == set()
