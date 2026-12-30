"""Codex SOMA bridge tests."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import _ensure_content_tables, _ensure_core_tables
from flex.modules.codex.compile import worker as codex_worker
from flex.modules.codex.compile.worker import ensure_codex_tables, _sync_session_jsonl
from flex.modules.soma.compile import ensure_tables as ensure_soma_tables


pytestmark = [pytest.mark.unit, pytest.mark.sync]


def _cell(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(tmp_path / "codex-soma.db")
    conn.row_factory = sqlite3.Row
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    ensure_codex_tables(conn)
    ensure_soma_tables(conn)
    return conn


def test_codex_tool_ops_call_shared_soma_bridge(tmp_path: Path, monkeypatch):
    session_id = "33333333-3333-3333-3333-333333333333"
    repo = tmp_path / "repo"
    repo.mkdir()
    target = repo / "image.png"
    target.write_bytes(b"png")
    rollout = tmp_path / "rollout-test.jsonl"
    rollout.write_text(
        "\n".join(
            json.dumps(entry)
            for entry in [
                {
                    "type": "session_meta",
                    "timestamp": "2026-04-27T12:00:00Z",
                    "payload": {"id": session_id, "cwd": str(repo)},
                },
                {
                    "type": "turn_context",
                    "payload": {"turn_id": "turn-1", "cwd": str(repo)},
                },
                {
                    "type": "response_item",
                    "timestamp": "2026-04-27T12:00:01Z",
                    "payload": {
                        "type": "function_call",
                        "call_id": "img-1",
                        "name": "view_image",
                        "arguments": json.dumps({"path": str(target)}),
                    },
                },
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    seen: list[dict] = []

    def fake_soma(conn: sqlite3.Connection, op: dict) -> bool:
        seen.append(op)
        conn.execute(
            "INSERT OR IGNORE INTO _edges_file_identity (chunk_id, file_uuid) VALUES (?, ?)",
            (op["chunk_id"], "file-codex"),
        )
        return True

    monkeypatch.setattr(codex_worker, "soma_enrich_operation", fake_soma)
    conn = _cell(tmp_path)

    inserted = _sync_session_jsonl(rollout, conn, thread_meta={})

    assert inserted == 1
    assert seen == [
        {
            "chunk_id": f"{session_id}_3",
            "tool_name": "Read",
            "target_file": str(target),
            "cwd": str(repo),
            "source_id": session_id,
        }
    ]
    assert conn.execute("SELECT COUNT(*) FROM _edges_file_identity").fetchone()[0] == 1
