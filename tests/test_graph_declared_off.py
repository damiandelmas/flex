"""A database that declares graph = false is enriched without its session graph."""
import sqlite3

import pytest

from flex.modules.claude_code import enrichment


@pytest.mark.parametrize("declared, built", [(None, True), ("false", False)])
def test_the_session_graph_is_built_unless_declared_off(declared, built):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
    if declared:
        conn.execute("INSERT INTO _meta VALUES ('graph', ?)", (declared,))
    ran = []
    enrichment.run_enrichment(conn, progress_cb=ran.append)
    assert {"file graph", "repo attribution"} <= set(ran)
    assert {s in ran for s in ("source pooling", "source graph", "community labels", "fingerprints")} == {built}


def test_a_kept_rollup_is_not_rewritten_and_fingerprints_come_last():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
    first, second = [], []
    enrichment.run_enrichment(conn, progress_cb=first.append)
    conn.execute("CREATE TABLE IF NOT EXISTS _enrich_chunk_rollup(chunk_id TEXT PRIMARY KEY, type TEXT)")
    conn.execute("INSERT INTO _enrich_chunk_rollup(chunk_id, type) VALUES ('a', 'chunk')")
    enrichment.run_enrichment(conn, progress_cb=second.append)
    assert "chunk rollup" in first and "chunk rollup" not in second
    assert second.index("fingerprints") > second.index("repo attribution")


def test_a_path_that_may_not_be_read_is_passed_over(monkeypatch, tmp_path):
    from pathlib import Path

    from flex.modules.claude_code.manage import enrich_soma_repos as repos

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE _edges_tool_ops(target_file TEXT)")
    conn.executemany("INSERT INTO _edges_tool_ops VALUES (?)", [("/closed/x",), (str(tmp_path / "f.py"),)])
    real = Path.is_dir

    def is_dir(self):
        if str(self).startswith("/closed"):
            raise PermissionError(13, "Permission denied")
        return real(self)

    monkeypatch.setattr(Path, "is_dir", is_dir)
    monkeypatch.setattr(repos, "git_root_from_path", lambda d: d)
    assert repos._git_roots_from_cell(conn) == {str(tmp_path)}


def test_no_step_begins_with_the_last_ones_write_open(monkeypatch):
    from flex.modules.claude_code.manage import rebuild_all

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("CREATE TABLE log(x)")
    monkeypatch.setattr(rebuild_all, "rebuild_warmup_types", lambda c: c.execute("INSERT INTO log VALUES (1)"))
    open_at = []
    enrichment.run_enrichment(conn, progress_cb=lambda s: open_at.append((s, conn.in_transaction)))
    assert [s for s, is_open in open_at if is_open and s != "views"] == []
    assert conn.execute("SELECT count(*) FROM log").fetchone()[0] == 1
