"""A database that agents write into, such as the Ledger, gets vectors and nothing else."""
import sqlite3
import time
from types import SimpleNamespace

import numpy as np
import pytest

from flex import lifecycle_jobs, semantic_client
from flex.compile.embed import make_vectors
from flex.core import get_meta
from flex.lifecycle_worker import LocalLifecycle
from flex.modules.claude_code.compile import worker as w
from flex.modules.extension.ledger import install
from test_long_texts_in_pieces import LONG, Model


@pytest.fixture
def ledger(tmp_path, monkeypatch):
    monkeypatch.setattr(install, "list_cells", lambda: [{"id": "cc", "name": "claude_code"}])
    model = Model()
    monkeypatch.setenv("FLEX_EMBED_SERVICE_ONLY", "1")
    monkeypatch.setattr(w, "LONG_TEXT_CHARS", 10_000)
    monkeypatch.setattr(semantic_client, "encode_via_service", lambda texts, return_windows=False, **_:
                        model.encode(texts, matryoshka_dim=768, return_windows=return_windows))
    path = tmp_path / "ledger.db"
    db = sqlite3.connect(path)
    install.ensure_schema(db)
    lifecycle_jobs._ASKED.clear()
    return SimpleNamespace(db=db, path=path, model=model, turn=lambda: w._batch_embed_chunks(
        db, batch_size=64, quiet=True, deadline=time.time() + 30),
        cell={"name": "ledger", "cell_type": "ledger", "path": str(path), "lifecycle": "mutable", "active": 1})


def _note(db, n, text):
    db.execute("INSERT INTO annotations(target_cell_id, target_chunk_id, note, created_at) VALUES ('cc', ?, ?, ?)", (f"m{n}", text, n))
    db.commit()


def _state(db):
    return {r[0]: (r[1], r[2], r[3]) for r in db.execute(
        "SELECT a.target_chunk_id, c.content, c.embedding, (SELECT count(*) FROM _raw_chunk_windows x WHERE x.chunk_id = c.id) "
        "FROM annotations a JOIN _raw_chunks c ON c.id = a.annotation_id")}


def test_a_rewritten_note_loses_its_vector_and_gets_the_new_one(ledger):
    db = ledger.db
    for n, text in enumerate(("first note", LONG, "third note")):
        _note(db, n, text)
    make_vectors(db)
    assert ledger.turn() == 3
    before = _state(db)
    assert before["m1"][2] > 1 and all(s[1] for s in before.values())
    db.execute("UPDATE annotations SET note = 'said otherwise' WHERE target_chunk_id = 'm1'")
    db.execute("UPDATE annotations SET weight = 5 WHERE target_chunk_id = 'm2'")      # the words are the same
    db.commit()
    after = _state(db)
    assert after["m1"] == ("said otherwise", None, 0)
    assert after["m0"] == before["m0"] and after["m2"] == before["m2"]
    assert db.execute("SELECT note FROM annotation_history WHERE target_chunk_id = 'm1' AND is_current = 0").fetchone()[0] == LONG
    assert ledger.turn() == 1
    assert _state(db)["m1"][1] == ledger.model.encode(["said otherwise"], matryoshka_dim=768)[0].tobytes()


def test_a_summary_has_a_vector_for_its_description_and_for_the_rest(ledger):
    from flex import first_history as fh
    from flex.compile.windows import parts_of
    from test_first_history import Remote
    _note(ledger.db, 0, "Overview: what it was about\n\nThen the first thing.\n\nThen the second.")
    _note(ledger.db, 1, "a landmark is its own description")
    _note(ledger.db, 2, "## Overview\n\nunder a heading\n\nthe rest")
    make_vectors(ledger.db, parts=True)
    assert ledger.turn() == 3
    one = lambda text: ledger.model.encode([text], matryoshka_dim=768)[0]
    windows = lambda n: [np.frombuffer(r[0], np.float32) for r in ledger.db.execute(
        "SELECT x.embedding FROM _raw_chunk_windows x JOIN annotations a ON a.annotation_id = x.chunk_id "
        "WHERE a.target_chunk_id = ? ORDER BY window_index", (f"m{n}",))]
    made = windows(0)
    assert np.allclose(made[0], one("Overview: what it was about")) and np.allclose(made[1], one("Then the first thing.\n\nThen the second."), atol=1e-6)
    assert windows(1) == [] and len(windows(2)) >= 2
    assert parts_of("## Overview\n\nunder a heading\n\nthe rest") == ["## Overview\n\nunder a heading", "the rest"]
    assert parts_of("one paragraph") == ["one paragraph"] and parts_of("one\n\n") == ["one\n\n"]
    here = _state(ledger.db), windows(0)
    ledger.db.executescript("UPDATE _raw_chunks SET embedding = NULL; DELETE FROM _raw_chunk_windows;")
    fh_path, fh._path_of = fh._path_of, lambda name: ledger.path
    try:        # the Modal run makes the same
        fh.embed(5, remote=Remote(ledger.model), encode_here=lambda t, **k: ledger.model.encode(t, matryoshka_dim=768, **k), say=lambda line: None)
    finally:
        fh._path_of = fh_path
    for note, (text, vector, count) in _state(ledger.db).items():
        assert (text, count) == (here[0][note][0], here[0][note][2])
        assert np.allclose(np.frombuffer(vector, np.float32), np.frombuffer(here[0][note][1], np.float32), atol=1e-6)
    assert all(np.allclose(a, b, atol=1e-6) for a, b in zip(windows(0), here[1]))


def test_a_removed_note_leaves_nothing_behind(ledger):
    _note(ledger.db, 0, LONG)
    make_vectors(ledger.db)
    ledger.turn()
    ledger.db.execute("DELETE FROM annotations")
    assert ledger.db.execute("SELECT (SELECT count(*) FROM _raw_chunks) + (SELECT count(*) FROM _raw_chunk_windows)").fetchone()[0] == 0


def test_a_note_stored_as_bytes_holds_up_no_other(ledger):
    make_vectors(ledger.db, parts=True)
    _note(ledger.db, 0, "from a file\n\nand more".encode())
    _note(ledger.db, 1, "an ordinary one")
    assert ledger.turn() == 2


def test_a_note_put_in_the_place_of_another_keeps_none_of_its_windows(ledger):
    _note(ledger.db, 0, LONG)
    make_vectors(ledger.db)
    ledger.turn()
    ledger.db.execute("INSERT OR REPLACE INTO _raw_chunks(id, content, timestamp) SELECT id, 'other words', 5 FROM _raw_chunks")
    assert _state(ledger.db)["m0"] == ("other words", None, 0)


def test_turning_it_on_leaves_the_settings_where_they_are(ledger):
    make_vectors(ledger.db, parts=True)
    assert ledger.db.execute("SELECT type FROM sqlite_master WHERE name IN ('_meta', '_metadata')").fetchall() == [("table",)]
    ledger.db.execute("INSERT INTO _meta VALUES ('embed', 'x') ON CONFLICT(key) DO UPDATE SET value = 'true'")


def test_during_a_modal_run_the_worker_stands_aside(ledger, monkeypatch):
    from contextlib import nullcontext
    from flex import admission
    from flex.compile.embed import RUN_KEY
    from flex.core import set_meta
    monkeypatch.setattr(admission, "try_heavy_lease", lambda **k: nullcontext(SimpleNamespace(acquired=True)))
    _note(ledger.db, 0, "a note")
    make_vectors(ledger.db)
    set_meta(ledger.db, RUN_KEY, str(time.time()))
    assert "skipped" in lifecycle_jobs._semantic(ledger.cell)
    set_meta(ledger.db, RUN_KEY, "0")
    assert lifecycle_jobs._semantic(ledger.cell)["embedded"] == 1


def test_a_text_set_together_with_its_vector_keeps_it(ledger):
    _note(ledger.db, 0, "a note")
    make_vectors(ledger.db)
    ledger.turn()
    ledger.db.execute("UPDATE _raw_chunks SET content = 'b', embedding = ?", (np.ones(768, dtype=np.float32).tobytes(),))
    assert _state(ledger.db)["m0"][1] is not None


def test_turning_it_on_changes_no_note_and_an_upgrade_does_not_turn_it_off(ledger, monkeypatch):
    for n in range(20):
        _note(ledger.db, n, f"note {n}")
    whole = lambda: ledger.db.execute("SELECT * FROM annotation_history ORDER BY 1, 2").fetchall()
    before = whole()
    make_vectors(ledger.db)
    make_vectors(ledger.db)
    ledger.turn()
    assert whole() == before
    ledger.db.execute("UPDATE _meta SET value = '8' WHERE key = 'ledger_schema_version'")
    ledger.db.commit()
    install.ensure_schema(ledger.db)
    assert get_meta(ledger.db, "embed") == "true"
    assert whole() == before


def test_only_a_database_that_wants_vectors_is_taken_up(ledger, tmp_path):
    assert not lifecycle_jobs.only_vectors(ledger.cell)           # not turned on yet
    make_vectors(ledger.db)
    lifecycle_jobs._ASKED.clear()
    assert lifecycle_jobs.only_vectors(ledger.cell)
    other = tmp_path / "control.db"
    sqlite3.connect(other).execute("CREATE TABLE launches (id)")
    for cell in ({**ledger.cell, "lifecycle": "static"}, {**ledger.cell, "path": str(other)},
                 {**ledger.cell, "path": str(tmp_path / "none.db")}, {**ledger.cell, "path": None}):
        assert not lifecycle_jobs.only_vectors(cell)
    assert not (tmp_path / "none.db").exists()
    assert lifecycle_jobs.local_cells([ledger.cell, {**ledger.cell, "active": 0}]) == [ledger.cell]


def test_the_worker_only_makes_its_vectors(ledger):
    make_vectors(ledger.db)
    clock, ran = [0.0], []
    life = LocalLifecycle(None, run_job=lambda name, operation, paths: ran.append(operation) or {}, now=lambda: clock[0])
    try:
        for _ in range(100):
            life.step([ledger.cell])
            time.sleep(0.002)
            clock[0] += 10
    finally:
        life.close()
    assert set(ran) == {"semantic"} and 2 <= len(ran) <= 4


def test_turned_off_during_a_turn_it_is_not_read_as_a_source(ledger):
    make_vectors(ledger.db)
    clock, ran = [0.0], []
    life = LocalLifecycle(None, run_job=lambda name, operation, paths: ran.append(operation) or {}, now=lambda: clock[0])
    try:
        for n in range(60):
            life.step([ledger.cell])
            if n == 20:
                ledger.db.execute("UPDATE _meta SET value = 'false' WHERE key = 'embed'")
                ledger.db.commit()
                lifecycle_jobs._ASKED.clear()
            time.sleep(0.002)
            clock[0] += 10
    finally:
        life.close()
    assert "reconcile" not in ran


def test_a_new_ledger_has_its_vectors_made(tmp_path, monkeypatch):
    made = {}
    monkeypatch.setattr(install, "ledger_path", lambda: tmp_path / "new.db")
    monkeypatch.setattr(install, "resolve_cell", lambda name: None)
    monkeypatch.setattr(install, "list_cells", lambda: [])
    monkeypatch.setattr(install, "register_cell", lambda name, path, **row: made.update(row))
    db = install.open_ledger()
    assert made["lifecycle"] == "mutable" and get_meta(db, "embed") == "true"
