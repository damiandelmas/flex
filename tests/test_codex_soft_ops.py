"""Codex soft file-op provenance tests.

The Codex transpiler reuses Claude Code's `insert_chunk_atom`, which gates
soft-op detection on tool_name == 'Bash', while Codex chunks carry
tool_name=None. So the transpiler runs detect_file_ops() on exec_command and
local_shell cmd text itself and batch-inserts the results into _edges_soft_ops.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import _ensure_content_tables, _ensure_core_tables
from flex.modules.codex.compile.worker import ensure_codex_tables, _sync_session_jsonl
from flex.modules.soma.compile import ensure_tables as ensure_soma_tables


pytestmark = [pytest.mark.unit, pytest.mark.sync]


def _cell(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(tmp_path / "codex-soft.db")
    conn.row_factory = sqlite3.Row
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    ensure_codex_tables(conn)
    ensure_soma_tables(conn)
    return conn


def _rollout(tmp_path: Path, session_id: str, cmd: str, repo: Path) -> Path:
    rollout = tmp_path / "rollout-soft.jsonl"
    rollout.write_text(
        "\n".join(
            json.dumps(entry)
            for entry in [
                {
                    "type": "session_meta",
                    "timestamp": "2026-05-12T19:32:04Z",
                    "payload": {"id": session_id, "cwd": str(repo)},
                },
                {
                    "type": "turn_context",
                    "payload": {"turn_id": "turn-1", "cwd": str(repo)},
                },
                {
                    "type": "response_item",
                    "timestamp": "2026-05-12T19:32:05Z",
                    "payload": {
                        "type": "function_call",
                        "call_id": "exec-1",
                        "name": "exec_command",
                        "arguments": json.dumps({"cmd": cmd}),
                    },
                },
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return rollout


def test_codex_exec_command_populates_soft_ops(tmp_path: Path):
    session_id = "44444444-4444-4444-4444-444444444444"
    repo = tmp_path / "repo"
    repo.mkdir()
    rollout = _rollout(tmp_path, session_id, "cat > notes.md <<'EOF'\nhi\nEOF", repo)

    conn = _cell(tmp_path)
    inserted = _sync_session_jsonl(rollout, conn, thread_meta={})

    assert inserted == 1
    rows = conn.execute(
        "SELECT file_path, inferred_op, confidence FROM _edges_soft_ops"
    ).fetchall()
    assert rows, "expected at least one soft-op row for `cat > notes.md`"
    ops = {r["inferred_op"] for r in rows}
    assert "write" in ops
    assert any(r["file_path"].endswith("notes.md") for r in rows)


def test_codex_readonly_command_emits_no_write(tmp_path: Path):
    """A read-only sed range is recorded as a read, never a mutation."""
    session_id = "55555555-5555-5555-5555-555555555555"
    repo = tmp_path / "repo"
    repo.mkdir()
    rollout = _rollout(tmp_path, session_id, "sed -n '1,20p' README.md", repo)

    conn = _cell(tmp_path)
    _sync_session_jsonl(rollout, conn, thread_meta={})

    writes = conn.execute(
        "SELECT COUNT(*) FROM _edges_soft_ops WHERE inferred_op IN ('write','delete','move')"
    ).fetchone()[0]
    assert writes == 0
    reads = conn.execute(
        "SELECT file_path, confidence FROM _edges_soft_ops WHERE inferred_op='read'"
    ).fetchall()
    assert [(Path(row["file_path"]).name, row["confidence"]) for row in reads] == [
        ("README.md", "high")
    ]
