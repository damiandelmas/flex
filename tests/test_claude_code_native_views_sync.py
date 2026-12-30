"""The worker installs the views over Claude Code's own records on claude_code.

They live in stock/native-views, apart from stock/views (inherited by other
coding-agent cells), and are logged under their own operation so the existing
install_views cutoff is not moved.
"""
import os
import sqlite3
import time

from flex.core import ensure_ops_table, log_op
from flex.modules.claude_code.compile import worker


def _db():
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE _raw_entries (
            source_id TEXT NOT NULL, line_number INTEGER NOT NULL, entry_type TEXT,
            entry_uuid TEXT, parent_uuid TEXT, timestamp INTEGER, content TEXT NOT NULL,
            PRIMARY KEY (source_id, line_number));
        CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY);
        """
    )
    ensure_ops_table(conn)
    return conn


def _views(conn):
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='view'")}


def _ops(conn, op):
    return conn.execute("SELECT COUNT(*), MAX(timestamp) FROM _ops WHERE operation=?", (op,)).fetchone()


def test_installs_once_then_only_when_a_file_changes(tmp_path, monkeypatch):
    src = worker._NATIVE_VIEW_DIR
    d = tmp_path / "native-views"
    d.mkdir()
    for f in src.glob("*.sql"):
        (d / f.name).write_text(f.read_text())
    old = time.time() - 100
    for f in d.glob("*.sql"):
        os.utime(f, (old, old))
    monkeypatch.setattr(worker, "_NATIVE_VIEW_DIR", d)
    conn = _db()

    assert worker.install_native_views(conn) is True
    assert {"entries", "compactions", "subagents"} <= _views(conn)
    assert _ops(conn, "install_native_views")[0] == 1

    assert worker.install_native_views(conn) is False
    assert _ops(conn, "install_native_views")[0] == 1

    new = time.time() + 100
    os.utime(d / "compactions.sql", (new, new))
    assert worker.install_native_views(conn) is True
    assert _ops(conn, "install_native_views")[0] == 2


def test_does_not_move_the_install_views_cutoff(tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "_NATIVE_VIEW_DIR", worker._NATIVE_VIEW_DIR)
    conn = _db()
    log_op(conn, "install_views", "_views", params={"views": ["messages"]})
    before = _ops(conn, "install_views")
    worker.install_native_views(conn, force=True)
    assert _ops(conn, "install_views") == before
    assert conn.execute("SELECT COUNT(*) FROM _views WHERE name='entries'").fetchone()[0] == 1


def test_the_daily_enrichment_installs_them(monkeypatch):
    """The daily enrichment installs them too, so a changed view reaches the database without a command."""
    import flex.cli as cli
    from flex.modules.claude_code.enrichment import run_enrichment

    monkeypatch.setattr(cli, "_find_view_dirs", lambda *_a: [])
    conn = _db()
    run_enrichment(conn)
    assert {"entries", "transcript", "subagents"} <= _views(conn)
