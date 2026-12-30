"""Shared SOMA bridge tests for coding-agent modules."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest


pytestmark = [pytest.mark.unit, pytest.mark.soma]


def _cell() -> sqlite3.Connection:
    from flex.modules.soma.compile import ensure_tables

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            source_type TEXT,
            position INTEGER
        );
        CREATE TABLE _edges_tool_ops (
            chunk_id TEXT PRIMARY KEY,
            tool_name TEXT,
            target_file TEXT,
            success INTEGER,
            cwd TEXT,
            git_branch TEXT
        );
        """
    )
    ensure_tables(conn)
    return conn


def test_operation_to_chunk_resolves_relative_target_file(tmp_path: Path):
    from flex.modules.soma.coding_agent import operation_to_chunk

    chunk = operation_to_chunk(
        {
            "chunk_id": "c1",
            "tool_name": "Edit",
            "target_file": "src/app.py",
            "cwd": str(tmp_path),
            "source_id": "s1",
            "position": 7,
        }
    )

    assert chunk["id"] == "c1"
    assert chunk["tool"] == "Edit"
    assert chunk["file"] == str(tmp_path / "src" / "app.py")
    assert chunk["session"] == "s1"
    assert chunk["msg"] == 7


def test_backfill_tool_ops_uses_existing_soma_api(monkeypatch):
    from flex.modules.soma import coding_agent

    conn = _cell()
    conn.execute("INSERT INTO _edges_source VALUES ('c1', 's1', 'codex', 1)")
    conn.execute(
        "INSERT INTO _edges_tool_ops VALUES ('c1', 'Edit', 'app.py', 1, '/repo', NULL)"
    )
    conn.commit()

    def fake_enrich(chunk):
        assert chunk["file"] == "/repo/app.py"
        chunk["file_uuid"] = "file-1"
        chunk["repo_root"] = "repo-1"
        chunk["content_hash"] = "content-1"
        return chunk

    monkeypatch.setattr(coding_agent.soma_compile, "enrich", fake_enrich)

    stats = coding_agent.backfill_tool_ops(conn)

    assert stats == {"scanned": 1, "enriched": 1, "errors": 0}
    assert conn.execute("SELECT COUNT(*) FROM _edges_file_identity").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM _edges_repo_identity").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM _edges_content_identity").fetchone()[0] == 1


def test_backfill_tool_ops_dry_run_does_not_insert(monkeypatch):
    from flex.modules.soma import coding_agent

    conn = _cell()
    conn.execute("INSERT INTO _edges_source VALUES ('c1', 's1', 'codex', 1)")
    conn.execute(
        "INSERT INTO _edges_tool_ops VALUES ('c1', 'Edit', 'app.py', 1, '/repo', NULL)"
    )
    conn.commit()
    monkeypatch.setattr(
        coding_agent.soma_compile,
        "enrich",
        lambda chunk: {**chunk, "file_uuid": "file-1"},
    )

    stats = coding_agent.backfill_tool_ops(conn, dry_run=True)

    assert stats == {"scanned": 1, "enriched": 0, "errors": 0}
    assert conn.execute("SELECT COUNT(*) FROM _edges_file_identity").fetchone()[0] == 0
