"""flex init and flex sync install Claude Code's own views, on claude_code only;
a stored stock @orient upgrades and an edited one does not."""
import argparse
import hashlib
import sqlite3
import sys

from flex.modules.claude_code.compile import worker

NATIVE = {"transcript", "tool_uses"}


def _views(path):
    with sqlite3.connect(path) as conn:
        return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='view'")}


def _isolate(monkeypatch, tmp_path):
    from flex import cli, registry

    home = tmp_path / ".flex"
    monkeypatch.setattr(registry, "FLEX_HOME", home)
    monkeypatch.setattr(registry, "CELLS_DIR", home / "cells")
    monkeypatch.setattr(registry, "REGISTRY_DB", home / "registry.db")
    monkeypatch.setattr(worker, "FLEX_HOME", home)
    monkeypatch.setattr(cli, "_find_view_dirs", lambda *_a: [worker._NATIVE_VIEW_DIR.parent / 'views'])
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "CLAUDE_JSON", tmp_path / "claude.json")
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: None)
    return cli


def _cell(path, raw_entries):
    conn = sqlite3.connect(path)
    worker._ensure_core_tables(conn)
    worker._ensure_content_tables(conn)
    if raw_entries:
        worker_ddl = (
            "CREATE TABLE _raw_entries (source_id TEXT, line_number INTEGER, entry_type TEXT,"
            " entry_uuid TEXT, parent_uuid TEXT, timestamp INTEGER, content TEXT,"
            " PRIMARY KEY (source_id, line_number))"
        )
        conn.execute(worker_ddl)
    conn.commit()
    conn.close()


def test_sync_installs_them_only_where_lines_are_kept(monkeypatch, tmp_path):
    cli = _isolate(monkeypatch, tmp_path)
    paths = {"claude_code": tmp_path / "cc.db", "codex": tmp_path / "codex.db"}
    _cell(paths["claude_code"], raw_entries=True)
    _cell(paths["codex"], raw_entries=False)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr("flex.cli._install_windows", lambda: True)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [
        {"name": "claude_code", "path": str(paths["claude_code"]), "cell_type": "claude-code"},
        {"name": "codex", "path": str(paths["codex"]), "cell_type": "codex"},
    ])
    monkeypatch.setattr("flex.registry.resolve_cell", lambda name: paths[name])
    monkeypatch.setattr(cli, "_check_fts", lambda *_a: None)

    cli.cmd_sync(argparse.Namespace(cell=None, full=False))

    assert NATIVE <= _views(paths["claude_code"])
    assert not NATIVE & _views(paths["codex"])


def test_a_fresh_init_has_them(monkeypatch, tmp_path):
    from rich.console import Console

    from flex.modules.claude_code import install
    from flex.registry import resolve_cell

    cli = _isolate(monkeypatch, tmp_path)
    monkeypatch.setattr(worker, "CLAUDE_PROJECTS", tmp_path / "no-sessions")
    monkeypatch.setattr(cli, "_install_claude_assets", lambda *_a: None)
    monkeypatch.setattr(cli, "_runtime_setup_enabled", lambda: False)

    install.run(argparse.Namespace(), Console(quiet=True))

    path = resolve_cell("claude_code")
    assert NATIVE <= _views(path)
    with sqlite3.connect(path) as conn:
        for view in NATIVE:
            conn.execute(f"SELECT * FROM {view}").fetchall()


def test_old_stock_orient_upgrades_and_an_edited_one_stays(monkeypatch):
    from flex.manage import install_presets

    old, current = "-- @name: orient\nSELECT 'old';", "-- @name: orient\nSELECT 'new';"
    monkeypatch.setattr(install_presets, "_expected_presets", lambda _t: {"orient": current})
    monkeypatch.setattr(install_presets, "_packaged_variants", lambda _t: {"orient": {current}})
    monkeypatch.setitem(
        install_presets.LEGACY_STOCK_SHA256, "orient", {hashlib.sha256(old.encode()).hexdigest()}
    )
    for stored, expected in ((old, current), (old + " -- mine", old + " -- mine")):
        db = sqlite3.connect(":memory:")
        db.execute("CREATE TABLE _presets(name TEXT PRIMARY KEY, description TEXT,"
                   " params TEXT, sql TEXT, source TEXT)")
        db.execute("INSERT INTO _presets(name, sql) VALUES ('orient', ?)", (stored,))
        install_presets.ensure_cell_presets(db, "claude-code")
        assert db.execute("SELECT sql FROM _presets").fetchone()[0] == expected
