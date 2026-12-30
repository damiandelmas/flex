"""Codex rollout transpiler parity tests."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import (
    _ensure_content_tables,
    _ensure_core_tables,
)
from flex.modules.codex.compile.worker import (
    ensure_codex_tables, _sync_session_jsonl, sync_rollout_path,
)
from flex.modules.codex.compile import worker as codex_worker
from flex.modules.codex.sources import CodexSource


pytestmark = [pytest.mark.unit, pytest.mark.sync]


def _cell(tmp_path):
    conn = sqlite3.connect(tmp_path / "codex.db")
    conn.row_factory = sqlite3.Row
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    ensure_codex_tables(conn)
    return conn


def _write_rollout(tmp_path, entries):
    path = tmp_path / "rollout-test.jsonl"
    path.write_text(
        "\n".join(json.dumps(entry) for entry in entries) + "\n",
        encoding="utf-8",
    )
    return path


def test_codex_preserves_responses_tool_variants_and_turn_state(tmp_path):
    session_id = "11111111-1111-1111-1111-111111111111"
    entries = [
        {
            "type": "session_meta",
            "timestamp": "2026-04-27T12:00:00Z",
            "payload": {"id": session_id, "cwd": "/repo"},
        },
        {
            "type": "turn_context",
            "payload": {
                "turn_id": "turn-1",
                "model": "gpt-5.4",
                "effort": "high",
                "cwd": "/repo/subdir",
                "personality": "codex",
                "approval_policy": "never",
                "sandbox_policy": {"mode": "danger-full-access"},
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-04-27T12:00:01Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "audit codex"}],
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-04-27T12:00:02Z",
            "payload": {
                "type": "web_search_call",
                "action": {"query": "Codex rollout docs"},
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-04-27T12:00:03Z",
            "payload": {
                "type": "tool_search_call",
                "call_id": "ts-1",
                "arguments": {"query": "github"},
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-04-27T12:00:04Z",
            "payload": {
                "type": "tool_search_output",
                "call_id": "ts-1",
                "tools": [{"name": "github.read_pull_request"}],
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-04-27T12:00:05Z",
            "payload": {
                "type": "function_call",
                "call_id": "exec-1",
                "name": "exec_command",
                "arguments": json.dumps({"cmd": "rg codex flex/modules"}),
            },
        },
        {
            "type": "event_msg",
            "timestamp": "2026-04-27T12:00:06Z",
            "payload": {
                "type": "exec_command_end",
                "call_id": "exec-1",
                "exit_code": 0,
                "duration": 10,
                "command": "rg codex flex/modules",
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-04-27T12:00:07Z",
            "payload": {
                "type": "function_call_output",
                "call_id": "exec-1",
                "output": "flex/modules/codex/install.py",
            },
        },
        {
            "type": "compacted",
            "timestamp": "2026-04-27T12:00:08Z",
            "payload": {"message": "compacted summary"},
        },
    ]
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, entries)

    inserted = _sync_session_jsonl(
        path,
        conn,
        thread_meta={session_id: {"title": "Codex Test", "model": "gpt-test"}},
        spawn_edges={},
        session_memories={},
        job_items={},
    )

    assert inserted == 7
    source = conn.execute(
        "SELECT source, model, primary_cwd FROM _raw_sources WHERE source_id = ?",
        (session_id,),
    ).fetchone()
    assert dict(source) == {
        "source": f"codex:{session_id}",
        "model": "gpt-test",
        "primary_cwd": "/repo",
    }
    source_types = {
        row[0]
        for row in conn.execute(
            "SELECT DISTINCT source_type FROM _edges_source WHERE source_id = ?",
            (session_id,),
        ).fetchall()
    }
    assert source_types == {"codex"}

    tools = {
        row[0]
        for row in conn.execute(
            "SELECT tool_name FROM _edges_tool_ops ORDER BY tool_name"
        ).fetchall()
    }
    assert {"Bash", "WebSearch", "tool_search"} <= tools

    raw_tools = {
        row[0]
        for row in conn.execute(
            "SELECT DISTINCT tool_name FROM _raw_content ORDER BY tool_name"
        ).fetchall()
    }
    assert {"exec_command", "exec_command_end", "tool_search", "web_search", "_compacted"} <= raw_tools

    contents = "\n".join(
        row[0] for row in conn.execute("SELECT content FROM _raw_chunks").fetchall()
    )
    assert "WebSearch: Codex rollout docs" in contents
    assert "tool_search: github" in contents
    assert "Bash: rg codex flex/modules" in contents
    assert "compacted summary" in contents

    turn_rows = conn.execute("SELECT COUNT(*) FROM _types_codex_turn").fetchone()[0]
    assert turn_rows == 6


def test_codex_unknown_response_item_is_preserved(tmp_path):
    session_id = "22222222-2222-2222-2222-222222222222"
    conn = _cell(tmp_path)
    path = _write_rollout(
        tmp_path,
        [
            {
                "type": "session_meta",
                "timestamp": "2026-04-27T12:00:00Z",
                "payload": {"id": session_id, "cwd": "/repo"},
            },
            {
                "type": "response_item",
                "timestamp": "2026-04-27T12:00:01Z",
                "payload": {"type": "future_new_item", "value": {"k": "v"}},
            },
        ],
    )

    inserted = _sync_session_jsonl(path, conn, thread_meta={})

    assert inserted == 1
    chunk = conn.execute("SELECT content FROM _raw_chunks").fetchone()[0]
    assert "future_new_item" in chunk
    raw = conn.execute("SELECT tool_name, content FROM _raw_content").fetchone()
    assert raw["tool_name"] == "_future_new_item"
    assert '"k":"v"' in raw["content"]


def test_resync_is_idempotent_and_receipted_per_rollout(tmp_path):
    """A directory refresh may revisit a rollout; it must not inflate source stats."""
    session_id = "33333333-3333-3333-3333-333333333333"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
        {"type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
         "payload": {"type": "message", "role": "user",
                     "content": [{"type": "input_text", "text": "first"}]}},
    ])

    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 1

    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "type": "response_item", "timestamp": "2026-04-27T12:00:02Z",
            "payload": {"type": "message", "role": "assistant",
                        "content": [{"type": "output_text", "text": "second"}]},
        }) + "\n")
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 2


def test_stable_rollout_growth_reads_only_committed_append(tmp_path, monkeypatch):
    """Active capture resumes at its durable byte/line receipt, not byte zero."""
    session_id = "34343434-3434-3434-3434-343434343434"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
        {"type": "turn_context", "payload": {"turn_id": "turn-1", "cwd": "/repo"}},
        {"type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
         "payload": {"type": "message", "role": "user",
                     "content": [{"type": "input_text", "text": "first"}]}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    before = conn.execute(
        "SELECT committed_offset,committed_lines,source_generation,parser_state "
        "FROM _codex_source_state"
    ).fetchone()
    assert before[0] == path.stat().st_size
    assert before[1] == 3
    assert before[2]
    assert json.loads(before[3])["session_id"] == session_id

    observed_offsets = []
    real_sync = codex_worker._sync_session_jsonl

    def observe_sync(*args, **kwargs):
        observed_offsets.append(kwargs.get("read_offset", 0))
        return real_sync(*args, **kwargs)

    monkeypatch.setattr(codex_worker, "_sync_session_jsonl", observe_sync)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "type": "response_item", "timestamp": "2026-04-27T12:00:02Z",
            "payload": {"type": "message", "role": "assistant",
                        "content": [{"type": "output_text", "text": "second"}]},
        }) + "\n")

    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    assert observed_offsets == [before[0]]
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 2


def test_append_waits_for_complete_jsonl_line_and_recovers_on_rotation(tmp_path, monkeypatch):
    """A writer tail is never receipted; a replaced source falls back to repair."""
    session_id = "35353535-3535-3535-3535-353535353535"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    first_offset = conn.execute(
        "SELECT committed_offset FROM _codex_source_state"
    ).fetchone()[0]
    partial = json.dumps({
        "type": "response_item", "timestamp": "2026-04-27T12:00:02Z",
        "payload": {"type": "message", "role": "assistant",
                    "content": [{"type": "output_text", "text": "tail"}]},
    })
    with path.open("a", encoding="utf-8") as handle:
        handle.write(partial[:30])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    assert conn.execute(
        "SELECT committed_offset FROM _codex_source_state"
    ).fetchone()[0] == first_offset
    with path.open("a", encoding="utf-8") as handle:
        handle.write(partial[30:] + "\n")
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1

    offsets = []
    real_sync = codex_worker._sync_session_jsonl
    def observe_sync(*args, **kwargs):
        offsets.append(kwargs.get("read_offset", 0))
        return real_sync(*args, **kwargs)
    monkeypatch.setattr(codex_worker, "_sync_session_jsonl", observe_sync)
    path.write_text(
        json.dumps({"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
                    "payload": {"id": session_id, "cwd": "/replacement"}}) + "\n",
        encoding="utf-8",
    )
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    assert offsets == [0]
    assert conn.execute(
        "SELECT COUNT(*) FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 1   # an empty session keeps its source row


def test_replaced_rollout_does_not_erase_sibling_with_shared_session_id(tmp_path):
    session_id = "35353535-3535-3535-3535-353535353536"
    conn = _cell(tmp_path)
    meta = {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
            "payload": {"id": session_id, "cwd": "/repo"}}
    first = _write_rollout(tmp_path, [
        meta,
        {"type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
         "payload": {"type": "message", "role": "user",
                     "content": [{"type": "input_text", "text": "first rollout"}]}},
    ])
    sibling = tmp_path / "rollout-sibling.jsonl"
    sibling.write_text("\n".join(json.dumps(item) for item in [
        meta,
        {"type": "turn_context", "payload": {"turn_id": "turn-2"}},
        {"type": "response_item", "timestamp": "2026-04-27T12:00:02Z",
         "payload": {"type": "message", "role": "user",
                     "content": [{"type": "input_text", "text": "sibling rollout"}]}},
    ]) + "\n", encoding="utf-8")

    assert sync_rollout_path(conn, first, state_db=tmp_path / "missing.db") == 1
    # Simulate a pre-guard cell that had already registered both rollout paths.
    assert codex_worker._sync_session_jsonl(sibling, conn, {}) == 1
    sibling_stat = sibling.stat()
    conn.execute(
        "INSERT INTO _codex_source_state(source_path,size_bytes,mtime_ns,session_id) "
        "VALUES (?,?,?,?)",
        (str(sibling.resolve()), sibling_stat.st_size, sibling_stat.st_mtime_ns,
         session_id),
    )
    conn.commit()
    before = list(conn.execute(
        "SELECT id,content FROM _raw_chunks WHERE id LIKE ? ORDER BY id",
        (f"{session_id}_%",),
    ))
    assert [row[1] for row in before] == ["first rollout", "sibling rollout"]
    receipt = conn.execute(
        "SELECT committed_offset,source_generation FROM _codex_source_state "
        "WHERE source_path=?", (str(first.resolve()),)
    ).fetchone()

    replacement = tmp_path / "replacement.jsonl"
    replacement.write_text(first.read_text().replace("first rollout", "new first rollout"),
                           encoding="utf-8")
    replacement.replace(first)
    with pytest.raises(codex_worker.CodexSessionCollision, match="preserving indexed history"):
        sync_rollout_path(conn, first, state_db=tmp_path / "missing.db")
    assert sync_rollout_path(conn, sibling, state_db=tmp_path / "missing.db") == 0
    assert conn.execute(
        "SELECT committed_offset,source_generation FROM _codex_source_state "
        "WHERE source_path=?", (str(first.resolve()),)
    ).fetchone() == receipt
    assert list(conn.execute(
        "SELECT id,content FROM _raw_chunks WHERE id LIKE ? ORDER BY id",
        (f"{session_id}_%",),
    )) == before


def test_new_rollout_with_existing_session_id_fails_before_receipting(tmp_path):
    session_id = "35353535-3535-3535-3535-353535353537"
    conn = _cell(tmp_path)
    entries = [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
        {"type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
         "payload": {"type": "message", "role": "user",
                     "content": [{"type": "input_text", "text": "first rollout"}]}},
    ]
    first = _write_rollout(tmp_path, entries)
    sibling = tmp_path / "rollout-sibling.jsonl"
    sibling.write_text(first.read_text().replace("first rollout", "resumed rollout"),
                       encoding="utf-8")

    assert sync_rollout_path(conn, first, state_db=tmp_path / "missing.db") == 1
    # The specific type is the contract: sync loops catch it and skip this
    # one path instead of failing the whole job.
    with pytest.raises(codex_worker.CodexSessionCollision, match="preserving indexed history"):
        sync_rollout_path(conn, sibling, state_db=tmp_path / "missing.db")
    assert conn.execute(
        "SELECT COUNT(*) FROM _codex_source_state WHERE source_path=?",
        (str(sibling.resolve()),),
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT content FROM _raw_chunks WHERE id=?", (f"{session_id}_2",)
    ).fetchone()[0] == "first rollout"


def test_active_append_admission_is_byte_bounded(tmp_path, monkeypatch):
    """One active tick admits a bounded stable prefix, leaving the rest receipted."""
    session_id = "36363636-3636-3636-3636-363636363636"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    monkeypatch.setenv("FLEX_CODEX_APPEND_MAX_BYTES", "1024")
    with path.open("a", encoding="utf-8") as handle:
        for n in range(3):
            handle.write(json.dumps({
                "type": "response_item", "timestamp": f"2026-04-27T12:00:0{n + 1}Z",
                "payload": {"type": "message", "role": "assistant",
                            "content": [{"type": "output_text", "text": "x" * 600}]},
            }) + "\n")
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    first_offset = conn.execute(
        "SELECT committed_offset FROM _codex_source_state"
    ).fetchone()[0]
    assert 0 < first_offset < path.stat().st_size
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 3


def test_active_append_admits_one_atomic_record_larger_than_batch(tmp_path, monkeypatch):
    """A valid long JSONL record cannot permanently park an append cursor."""
    session_id = "36363636-3636-3636-3636-363636363637"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    monkeypatch.setenv("FLEX_CODEX_APPEND_MAX_BYTES", "1024")
    monkeypatch.setenv("FLEX_CODEX_APPEND_MAX_RECORD_BYTES", "8192")
    with path.open("a", encoding="utf-8") as handle:
        for text in ("x" * 4096, "after oversized record"):
            handle.write(json.dumps({
                "type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
                "payload": {"type": "message", "role": "assistant",
                            "content": [{"type": "output_text", "text": text}]},
            }) + "\n")

    before = conn.execute(
        "SELECT committed_offset FROM _codex_source_state"
    ).fetchone()[0]
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    after = conn.execute(
        "SELECT committed_offset FROM _codex_source_state"
    ).fetchone()[0]
    assert after - before > 1024
    assert after < path.stat().st_size
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 1

    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 2


def test_admitted_append_finishes_after_scheduler_deadline(tmp_path, monkeypatch):
    """The scheduler clock gates admission, not an already-started transaction."""
    session_id = "36363636-3636-3636-3636-363636363638"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
            "payload": {"type": "message", "role": "assistant",
                        "content": [{"type": "output_text", "text": "atomic"}]},
        }) + "\n")

    clock = {"now": 0.0}
    observed_deadlines = []
    real_sync = codex_worker._sync_session_jsonl

    def finish_after_deadline(*args, **kwargs):
        observed_deadlines.append(kwargs.get("deadline"))
        clock["now"] = 20.0
        return real_sync(*args, **kwargs)

    monkeypatch.setattr(codex_worker.time, "time", lambda: clock["now"])
    monkeypatch.setattr(codex_worker, "_sync_session_jsonl", finish_after_deadline)
    assert sync_rollout_path(
        conn, path, state_db=tmp_path / "missing.db", deadline=10.0,
    ) == 1
    assert observed_deadlines == [None]
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 1


def test_active_append_receipt_correlates_late_exec_completion(tmp_path):
    """A later event updates its prior call without reopening the rollout prefix."""
    session_id = "37373737-3737-3737-3737-373737373737"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
        {"type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
         "payload": {"type": "function_call", "call_id": "exec-late",
                     "name": "exec_command", "arguments": '{"cmd":"false"}'}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    assert conn.execute("SELECT success FROM _edges_tool_ops").fetchone()[0] == 1
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "type": "event_msg", "timestamp": "2026-04-27T12:00:02Z",
            "payload": {"type": "exec_command_end", "call_id": "exec-late", "exit_code": 1},
        }) + "\n")
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    assert conn.execute("SELECT success FROM _edges_tool_ops").fetchone()[0] == 0


def test_append_failure_preserves_last_good_receipt(tmp_path, monkeypatch):
    """Deferred enrichment lets active publication retain a real savepoint."""
    session_id = "38383838-3838-3838-3838-383838383838"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
        {"type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
         "payload": {"type": "message", "role": "user",
                     "content": [{"type": "input_text", "text": "before"}]}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    prior = tuple(conn.execute(
        "SELECT committed_offset,parser_state FROM _codex_source_state"
    ).fetchone())
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "type": "response_item", "timestamp": "2026-04-27T12:00:02Z",
            "payload": {"type": "message", "role": "assistant",
                        "content": [{"type": "output_text", "text": "after"}]},
        }) + "\n")
    monkeypatch.setattr(
        codex_worker, "_sync_session_jsonl",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("fixture failure")),
    )
    with pytest.raises(RuntimeError, match="fixture failure"):
        sync_rollout_path(conn, path, state_db=tmp_path / "missing.db")
    assert tuple(conn.execute(
        "SELECT committed_offset,parser_state FROM _codex_source_state"
    ).fetchone()) == prior
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 1


def test_active_lane_defers_legacy_reconciliation_instead_of_full_rescan(tmp_path):
    session_id = "39393939-3939-3939-3939-393939393939"
    conn = _cell(tmp_path)
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "timestamp": "2026-04-27T12:00:00Z",
         "payload": {"id": session_id, "cwd": "/repo"}},
        {"type": "response_item", "timestamp": "2026-04-27T12:00:01Z",
         "payload": {"type": "message", "role": "user",
                     "content": [{"type": "input_text", "text": "legacy"}]}},
    ])
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 1
    conn.execute(
        "UPDATE _codex_source_state SET committed_offset=NULL, committed_lines=NULL, "
        "source_generation=NULL, session_id=NULL, parser_state=NULL"
    )
    conn.commit()
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "type": "response_item", "timestamp": "2026-04-27T12:00:02Z",
            "payload": {"type": "message", "role": "assistant",
                        "content": [{"type": "output_text", "text": "must wait"}]},
        }) + "\n")
    assert sync_rollout_path(
        conn, path, state_db=tmp_path / "missing.db", allow_reconcile=False,
    ) == 0
    assert conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id=?", (session_id,)
    ).fetchone()[0] == 1


def test_event_publication_is_structural_when_semantic_lane_is_busy(
    tmp_path, monkeypatch,
):
    """Messages and FTS publish now; vectors may converge on a later sweep."""
    from types import SimpleNamespace

    import flex.modules.engines as engines
    import flex.registry as registry

    session_id = "44444444-4444-4444-4444-444444444444"
    conn = _cell(tmp_path)
    cell_path = tmp_path / "codex.db"
    conn.close()
    rollout = _write_rollout(tmp_path, [
        {
            "type": "session_meta",
            "timestamp": "2026-08-04T12:00:00Z",
            "payload": {"id": session_id, "cwd": "/repo"},
        },
        {
            "type": "response_item",
            "timestamp": "2026-08-04T12:00:01Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{
                    "type": "input_text",
                    "text": "structural publication is immediate",
                }],
            },
        },
    ])
    source = CodexSource(
        codex_home=tmp_path,
        sessions_dir=tmp_path,
        state_db=tmp_path / "missing-state.db",
        source_kind="test",
        source_field="test",
        source_order=0,
    )
    cell = {
        "name": "codex-test",
        "path": str(cell_path),
        "cell_type": "codex",
        "lifecycle": "watch",
        "active": 1,
        "refresh_pending": 0,
        "reconciliation_required": 0,
    }
    committed = []
    monkeypatch.setattr(registry, "list_cells", lambda: [cell])
    monkeypatch.setattr(registry, "mark_refresh_started", lambda *_a, **_k: None)
    monkeypatch.setattr(registry, "mark_refresh_failed", lambda *_a, **_k: None)
    monkeypatch.setattr(registry, "update_refresh_status", lambda *_a, **_k: None)
    monkeypatch.setattr(
        registry,
        "mark_refresh_committed",
        lambda name, **kwargs: committed.append((name, kwargs)),
    )
    monkeypatch.setattr(
        "flex.modules.codex.sources.resolve_sources", lambda _conn: [source],
    )
    monkeypatch.setattr(
        codex_worker,
        "_batch_embed_chunks",
        lambda *_a, **_k: pytest.fail("event publication must not embed inline"),
    )

    stats = engines.drain_corpus_paths(
        [SimpleNamespace(
            cell_name="codex-test",
            source_path=rollout,
            observed_at=1.0,
        )],
        semantic_allowed=False,
    )

    assert stats == {"indexed": 1, "skipped": 0, "failed": 0, "deferred": [], "failed_events": []}
    conn = sqlite3.connect(cell_path)
    row = conn.execute(
        "SELECT content, embedding FROM _raw_chunks WHERE content LIKE ?",
        ("%structural publication%",),
    ).fetchone()
    assert row == ("structural publication is immediate", None)
    assert conn.execute(
        "SELECT COUNT(*) FROM chunks_fts WHERE chunks_fts MATCH 'structural'"
    ).fetchone() == (1,)
    assert conn.execute(
        "SELECT COUNT(*) FROM _edges_source WHERE source_id=?",
        (session_id,),
    ).fetchone() == (1,)
    assert conn.execute("SELECT COUNT(*) FROM _codex_source_state").fetchone() == (1,)
    conn.close()
    assert committed and committed[-1][0] == "codex-test"

    with rollout.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "type": "response_item",
            "timestamp": "2026-08-04T12:00:02Z",
            "payload": {
                "type": "message",
                "role": "assistant",
                "content": [{
                    "type": "output_text",
                    "text": "known active rollout publishes without discovery",
                }],
            },
        }) + "\n")
    fast = codex_worker.scan_codex_cells(
        deadline=codex_worker.time.time() + 10,
        embed=False,
        discover=False,
    )
    assert fast["indexed"] == 1
    conn = sqlite3.connect(cell_path)
    assert conn.execute(
        "SELECT embedding FROM _raw_chunks WHERE content LIKE ?",
        ("%known active rollout%",),
    ).fetchone() == (None,)
    conn.close()


def test_watched_rollout_drain_commits_only_completed_cursor_before_deadline(
    tmp_path, monkeypatch,
):
    """An expired drain resumes untouched rollouts instead of skipping its batch."""
    cell_path = tmp_path / "codex.db"
    conn = _cell(tmp_path)
    conn.close()
    sessions_dir = tmp_path / "codex-home" / "sessions" / "2026" / "07" / "30"
    sessions_dir.mkdir(parents=True)
    rollouts: list[Path] = []
    for suffix, session_id in enumerate(("a", "b", "c"), start=1):
        rollout = sessions_dir / f"rollout-{session_id}.jsonl"
        rollout.write_text(
            "\n".join(json.dumps(entry) for entry in [
                {
                    "type": "session_meta",
                    "timestamp": "2026-07-30T12:00:00Z",
                    "payload": {
                        "id": f"00000000-0000-0000-0000-00000000000{suffix}",
                        "cwd": "/repo",
                    },
                },
                {
                    "type": "response_item",
                    "timestamp": "2026-07-30T12:00:01Z",
                    "payload": {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": session_id}],
                    },
                },
            ]) + "\n",
            encoding="utf-8",
        )
        rollouts.append(rollout.resolve())

    source = CodexSource(
        codex_home=sessions_dir.parents[3],
        sessions_dir=sessions_dir.parents[3] / "sessions",
        state_db=tmp_path / "codex-home" / "state_5.sqlite",
        source_kind="test",
        source_field="test",
        source_order=0,
    )
    clock = {"now": 0.0}
    synced: list[str] = []
    embed_calls: list[object] = []
    real_sync = codex_worker.sync_rollout_path

    def sync_then_expire(*args, **kwargs):
        result = real_sync(*args, **kwargs)
        synced.append(Path(args[1]).name)
        if len(synced) == 1:
            clock["now"] = 10.0
        return result

    monkeypatch.setattr(
        "flex.registry.list_cells",
        lambda: [{
            "name": "codex-test", "path": str(cell_path), "cell_type": "codex",
            "lifecycle": "watch", "active": 1,
        }],
    )
    monkeypatch.setattr("flex.registry.update_refresh_status", lambda *_args: None)
    monkeypatch.setattr(
        "flex.modules.codex.sources.resolve_sources", lambda _conn: [source],
    )
    monkeypatch.setattr(codex_worker, "backfill_exec_command_wrappers", lambda *_a, **_k: 0)
    monkeypatch.setattr(codex_worker, "sync_rollout_path", sync_then_expire)
    monkeypatch.setattr(
        codex_worker,
        "_batch_embed_chunks",
        lambda *_args, **_kwargs: embed_calls.append(True) or 0,
    )
    monkeypatch.setattr(codex_worker.time, "time", lambda: clock["now"])
    monkeypatch.setenv("FLEX_DRAIN_FILES_PER_CELL", "3")

    first = codex_worker.scan_codex_cells(deadline=10.0)

    conn = sqlite3.connect(cell_path)
    assert first["indexed"] == 1
    assert first["deadline_hit"] == 1
    assert synced == ["rollout-a.jsonl"]
    assert embed_calls == []
    assert conn.execute("SELECT COUNT(*) FROM _codex_source_state").fetchone()[0] == 1
    assert conn.execute(
        "SELECT value FROM _meta WHERE key=?", (codex_worker._CODEX_DRAIN_CURSOR_KEY,),
    ).fetchone() == (str(rollouts[0]),)
    conn.close()

    clock["now"] = 0.0
    second = codex_worker.scan_codex_cells(deadline=10.0)

    conn = sqlite3.connect(cell_path)
    assert second["indexed"] == 2
    assert synced == ["rollout-a.jsonl", "rollout-b.jsonl", "rollout-c.jsonl"]
    assert conn.execute("SELECT COUNT(*) FROM _codex_source_state").fetchone()[0] == 3
    assert conn.execute(
        "SELECT value FROM _meta WHERE key=?", (codex_worker._CODEX_DRAIN_CURSOR_KEY,),
    ).fetchone() == (str(rollouts[2]),)
    conn.close()


def test_rollout_generation_survives_device_renumbering(tmp_path):
    path = _write_rollout(tmp_path, [
        {"type": "session_meta", "payload": {"id": "remount-session"}},
        {"type": "response_item", "payload": {"type": "message", "role": "user",
         "content": [{"type": "input_text", "text": "before remount"}]}},
    ])
    conn = _cell(tmp_path)
    sync_rollout_path(conn, path, state_db=tmp_path / "missing.db")
    conn.execute("UPDATE _codex_source_state SET source_generation=?,size_bytes=0",
                 (f"99999:{path.stat().st_ino}",))
    conn.commit()
    assert sync_rollout_path(conn, path, state_db=tmp_path / "missing.db") == 0
    generation = conn.execute("SELECT source_generation FROM _codex_source_state").fetchone()[0]
    assert generation.startswith("fs:")
    assert conn.execute("SELECT count(*) FROM _raw_chunks").fetchone()[0] == 1


def _scan_harness(tmp_path, monkeypatch):
    """Wire _scan_codex_cells to a tmp cell; returns (cell_path, sessions_dir, calls)."""
    cell_path = tmp_path / "codex.db"
    _cell(tmp_path).close()
    sessions = tmp_path / "home" / "sessions"
    sessions.mkdir(parents=True)
    source = CodexSource(
        codex_home=tmp_path / "home", sessions_dir=sessions,
        state_db=tmp_path / "home" / "state_5.sqlite",
        source_kind="test", source_field="test", source_order=0,
    )
    calls = {"ensure": 0, "synced": []}
    real_ensure = codex_worker.ensure_codex_tables
    real_sync = codex_worker.sync_rollout_path

    def counting_ensure(conn):
        calls["ensure"] += 1
        return real_ensure(conn)

    def recording_sync(conn, path, **kwargs):
        calls["synced"].append(Path(path).name)
        assert kwargs.get("ensure_schema") is False
        return real_sync(conn, path, **kwargs)

    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "codex-test", "path": str(cell_path), "cell_type": "codex",
        "lifecycle": "watch", "active": 1,
    }])
    monkeypatch.setattr("flex.registry.update_refresh_status", lambda *_a: None)
    monkeypatch.setattr("flex.registry.mark_refresh_started", lambda *_a, **_k: None)
    monkeypatch.setattr("flex.modules.codex.sources.resolve_sources", lambda _c: [source])
    monkeypatch.setattr(codex_worker, "backfill_exec_command_wrappers", lambda *_a, **_k: 0)
    monkeypatch.setattr(codex_worker, "_batch_embed_chunks", lambda *_a, **_k: 0)
    monkeypatch.setattr(codex_worker, "ensure_codex_tables", counting_ensure)
    monkeypatch.setattr(codex_worker, "sync_rollout_path", recording_sync)
    return cell_path, sessions, calls


def _session_rollout(sessions, name, session_id, text):
    path = sessions / f"rollout-{name}.jsonl"
    path.write_text(
        "\n".join(json.dumps(e) for e in [
            {"type": "session_meta", "timestamp": "2026-07-30T12:00:00Z",
             "payload": {"id": session_id, "cwd": "/repo"}},
            {"type": "response_item", "timestamp": "2026-07-30T12:00:01Z",
             "payload": {"type": "message", "role": "user",
                         "content": [{"type": "input_text", "text": text}]}},
        ]) + "\n", encoding="utf-8",
    )
    return path.resolve()


def test_scan_skips_unchanged_receipts_and_ensures_schema_once(tmp_path, monkeypatch):
    cell_path, sessions, calls = _scan_harness(tmp_path, monkeypatch)
    # More receipts than a LIMIT max(limit*4, 256) recency slice would hold.
    monkeypatch.setenv("FLEX_DRAIN_FILES_PER_CELL", "10")
    for i in range(300):
        _session_rollout(sessions, f"r{i:03d}", f"00000000-0000-0000-0000-{i:012d}", f"m{i}")
    conn = sqlite3.connect(cell_path)
    for p in sorted(sessions.glob("rollout-*.jsonl")):
        sync_rollout_path(conn, p, state_db=tmp_path / "missing.db")
    conn.close()
    calls["ensure"] = 0
    calls["synced"].clear()

    stats = codex_worker.scan_codex_cells(deadline=codex_worker.time.time() + 30)

    assert calls["synced"] == []
    assert calls["ensure"] == 1
    assert stats["indexed"] == 0 and stats["skipped"] == 0


def test_scan_admits_changed_new_and_lagging_rollouts(tmp_path, monkeypatch):
    cell_path, sessions, calls = _scan_harness(tmp_path, monkeypatch)
    monkeypatch.setenv("FLEX_DRAIN_FILES_PER_CELL", "50")
    lag = _session_rollout(sessions, "lag", "00000000-0000-0000-0000-0000000000a1", "lag")
    _session_rollout(sessions, "calm", "00000000-0000-0000-0000-0000000000a2", "calm")
    conn = sqlite3.connect(cell_path)
    for p in sorted(sessions.glob("rollout-*.jsonl")):
        sync_rollout_path(conn, p, state_db=tmp_path / "missing.db")
    # Receipt cursor lags the file while (size, mtime_ns) still match.
    conn.execute(
        "UPDATE _codex_source_state SET committed_offset=committed_offset-5 "
        "WHERE source_path=?", (str(lag),),
    )
    conn.commit()
    conn.close()
    new = _session_rollout(sessions, "new", "00000000-0000-0000-0000-0000000000a3", "new")
    calls["synced"].clear()

    codex_worker.scan_codex_cells(deadline=codex_worker.time.time() + 30)

    assert sorted(calls["synced"]) == ["rollout-lag.jsonl", "rollout-new.jsonl"]
    conn = sqlite3.connect(cell_path)
    assert conn.execute(
        "SELECT committed_offset=size_bytes FROM _codex_source_state WHERE source_path=?",
        (str(lag),),
    ).fetchone() == (1,)
    assert conn.execute(
        "SELECT COUNT(*) FROM _codex_source_state WHERE source_path=?", (str(new),),
    ).fetchone() == (1,)
    conn.close()


def test_scan_skips_collision_once_until_the_file_changes(tmp_path, monkeypatch):
    cell_path, sessions, calls = _scan_harness(tmp_path, monkeypatch)
    sid = "00000000-0000-0000-0000-0000000000b1"
    parent = _session_rollout(sessions, "parent", sid, "parent")
    dup = _session_rollout(sessions, "dup", sid, "dup")
    conn = sqlite3.connect(cell_path)
    sync_rollout_path(conn, parent, state_db=tmp_path / "missing.db")
    conn.close()
    calls["synced"].clear()

    codex_worker.scan_codex_cells(deadline=codex_worker.time.time() + 30)
    assert calls["synced"] == ["rollout-dup.jsonl"]
    conn = sqlite3.connect(cell_path)
    # No receipt row: it must never look like a sibling of the parent session.
    assert conn.execute(
        "SELECT COUNT(*) FROM _codex_source_state WHERE source_path=?", (str(dup),),
    ).fetchone() == (0,)
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks WHERE content='dup'").fetchone() == (0,)
    conn.close()

    calls["synced"].clear()
    codex_worker.scan_codex_cells(deadline=codex_worker.time.time() + 30)
    assert calls["synced"] == []

    with dup.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"type": "response_item", "payload": {
            "type": "message", "role": "user",
            "content": [{"type": "input_text", "text": "more"}]}}) + "\n")
    codex_worker.scan_codex_cells(deadline=codex_worker.time.time() + 30)
    assert calls["synced"] == ["rollout-dup.jsonl"]
    conn = sqlite3.connect(cell_path)
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks WHERE content='dup'").fetchone() == (0,)
    conn.close()
