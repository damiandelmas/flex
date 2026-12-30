""".flexpresets.json: read, cascade, insert, and survive regeneration.

A cell preset lands after build AND after a rebuild that wipes and reinstalls
stock; stock is unaffected; a malformed file fails safe; a late-bind preset
referencing not-yet-existing _symbols installs fine."""
import sqlite3

import pytest

from flex.compile.flexpresets import install_flexpresets, _cascade_files


STOCK = [
    ("orient", "stock orient", "", "SELECT 1"),
    ("hubs", "stock hubs", "", "SELECT 2"),
]


def _cell_with_stock(tmp_path):
    """A cell with a _presets table carrying stock rows (source NULL, no source column)."""
    db = sqlite3.connect(tmp_path / "c.db")
    db.execute("CREATE TABLE _presets (name TEXT PRIMARY KEY, description TEXT, "
               "params TEXT DEFAULT '', sql TEXT)")  # OLD DDL, no source col
    db.executemany("INSERT INTO _presets (name, description, params, sql) VALUES (?,?,?,?)", STOCK)
    db.commit()
    return db


def _write_flexpresets(root, presets, version=1):
    import json
    (root / ".flexpresets.json").write_text(json.dumps({"version": version, "presets": presets}))


def test_cell_preset_installs_and_labels_source(tmp_path):
    db = _cell_with_stock(tmp_path)
    _write_flexpresets(tmp_path, [
        {"name": "summaries", "description": "window summaries", "params": "query",
         "sql": "SELECT c.source_id FROM chunks c WHERE c.source_id LIKE '%-summary.md'"},
    ])
    res = install_flexpresets(db, tmp_path)
    assert res["installed"] == 1 and res["skipped"] == 0
    rows = dict((n, s) for n, s in db.execute("SELECT name, source FROM _presets"))
    assert rows["summaries"] == "cell"
    assert rows["orient"] == "stock" and rows["hubs"] == "stock"  # backfilled


def test_late_bind_symbols_preset_installs(tmp_path):
    # A code-cell @callers preset references _symbols (built later) — must install.
    db = _cell_with_stock(tmp_path)
    _write_flexpresets(tmp_path, [
        {"name": "callers", "description": "who calls X", "params": "symbol",
         "sql": "SELECT e.caller_id FROM _edges_call e JOIN _symbols s ON s.name=e.callee_name "
                "WHERE e.callee_name=:symbol"},
    ])
    res = install_flexpresets(db, tmp_path)
    assert res["installed"] == 1, res
    assert db.execute("SELECT source FROM _presets WHERE name='callers'").fetchone()[0] == "cell"


def test_survives_regen(tmp_path):
    # Simulate a rebuild: wipe _presets, reinstall stock, reinstall flexpresets.
    db = _cell_with_stock(tmp_path)
    _write_flexpresets(tmp_path, [
        {"name": "mine", "description": "custom", "params": "", "sql": "SELECT 1"}])
    install_flexpresets(db, tmp_path)
    assert db.execute("SELECT 1 FROM _presets WHERE name='mine'").fetchone()
    # --- regen ---
    db.execute("DELETE FROM _presets")               # wipe
    db.executemany("INSERT INTO _presets (name, description, params, sql) VALUES (?,?,?,?)", STOCK)
    assert db.execute("SELECT 1 FROM _presets WHERE name='mine'").fetchone() is None  # wiped
    install_flexpresets(db, tmp_path)                # reinstall from .flexpresets.json
    assert db.execute("SELECT 1 FROM _presets WHERE name='mine'").fetchone()          # survives


def test_stock_shadow_and_malformed_fail_safe(tmp_path):
    db = _cell_with_stock(tmp_path)
    _write_flexpresets(tmp_path, [
        {"name": "orient", "description": "shadow attempt", "params": "", "sql": "SELECT 9"},  # shadow
        {"name": "evil", "description": "mutate", "params": "", "sql": "DELETE FROM _raw_chunks"},  # write
        {"name": "good", "description": "fine", "params": "", "sql": "SELECT 3"},
    ])
    res = install_flexpresets(db, tmp_path)
    assert res["installed"] == 1  # only 'good'
    assert res["skipped"] == 2
    # stock 'orient' unchanged (not shadowed)
    assert db.execute("SELECT sql FROM _presets WHERE name='orient'").fetchone()[0] == "SELECT 1"
    assert db.execute("SELECT 1 FROM _presets WHERE name='evil'").fetchone() is None


def test_absent_file_is_noop(tmp_path):
    db = _cell_with_stock(tmp_path)
    res = install_flexpresets(db, tmp_path)
    assert res == {"installed": 0, "skipped": 0, "warnings": []}


def test_broken_json_fails_safe(tmp_path):
    db = _cell_with_stock(tmp_path)
    (tmp_path / ".flexpresets.json").write_text("{ not valid json ]")
    res = install_flexpresets(db, tmp_path)  # must not raise
    assert res["installed"] == 0
    # stock intact
    assert db.execute("SELECT COUNT(*) FROM _presets").fetchone()[0] == len(STOCK)
