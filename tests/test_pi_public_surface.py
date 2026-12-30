"""Pi coding-agent provider projection tests."""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import _ensure_content_tables, _ensure_core_tables
from flex.modules.pi import install as pi_install
from flex.modules.pi import refresh as pi_refresh
from flex.modules.pi import semantic as pi_semantic
from flex.modules.pi.compile.worker import (
    DEFAULT_PI_SESSIONS,
    _read_entries,
    _source_files,
    compute_source_signature,
    ensure_pi_tables,
    replace_session,
    transpile,
)


pytestmark = pytest.mark.unit


def _cell(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    ensure_pi_tables(conn)
    return conn


def _usage(input_tokens: int, output_tokens: int, cost: float, reasoning: int = 0) -> dict:
    return {
        "input": input_tokens,
        "output": output_tokens,
        "cacheRead": 0,
        "cacheWrite": 0,
        "reasoning": reasoning,
        "totalTokens": input_tokens + output_tokens,
        "cost": {
            "input": cost,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "total": cost,
        },
    }


def _write_session(root: Path) -> Path:
    path = root / "--repo--" / "2026-08-21T00-00-00-000Z_pi-fixture.jsonl"
    path.parent.mkdir(parents=True)
    entries = [
        {
            "type": "session",
            "version": 3,
            "id": "pi-fixture",
            "timestamp": "2026-08-21T00:00:00.000Z",
            "cwd": "/repo",
        },
        {
            "type": "model_change",
            "id": "model001",
            "parentId": None,
            "timestamp": "2026-08-21T00:00:01.000Z",
            "provider": "openai-codex",
            "modelId": "gpt-5.6-sol",
        },
        {
            "type": "thinking_level_change",
            "id": "think001",
            "parentId": "model001",
            "timestamp": "2026-08-21T00:00:02.000Z",
            "thinkingLevel": "high",
        },
        {
            "type": "message",
            "id": "user0001",
            "parentId": "think001",
            "timestamp": "2026-08-21T00:00:03.000Z",
            "message": {
                "role": "user",
                "content": [
                    {"type": "text", "text": "inspect app.py"},
                    {"type": "image", "data": "AA==", "mimeType": "image/png"},
                ],
                "timestamp": 1_776_902_403_000,
            },
        },
        {
            "type": "message",
            "id": "assist01",
            "parentId": "user0001",
            "timestamp": "2026-08-21T00:00:04.000Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "I should inspect the file."},
                    {"type": "text", "text": "I will update it."},
                    {
                        "type": "toolCall",
                        "id": "call-write",
                        "name": "write",
                        "arguments": {"path": "/repo/app.py", "content": "print('ok')\n"},
                    },
                ],
                "api": "openai-codex-responses",
                "provider": "openai-codex",
                "model": "gpt-5.6-sol",
                "usage": _usage(10, 5, 0.01, reasoning=2),
                "stopReason": "toolUse",
                "timestamp": 1_776_902_404_000,
            },
        },
        {
            "type": "message",
            "id": "result01",
            "parentId": "assist01",
            "timestamp": "2026-08-21T00:00:05.000Z",
            "message": {
                "role": "toolResult",
                "toolCallId": "call-write",
                "toolName": "write",
                "content": [{"type": "text", "text": "wrote app.py"}],
                "usage": _usage(2, 1, 0.002),
                "isError": False,
                "timestamp": 1_776_902_405_000,
            },
        },
        {
            "type": "branch_summary",
            "id": "branch01",
            "parentId": "user0001",
            "timestamp": "2026-08-21T00:00:06.000Z",
            "fromId": "result01",
            "summary": "The write approach was abandoned.",
            "usage": _usage(3, 1, 0.003),
        },
        {
            "type": "message",
            "id": "user0002",
            "parentId": "branch01",
            "timestamp": "2026-08-21T00:00:07.000Z",
            "message": {
                "role": "user",
                "content": "read only instead",
                "timestamp": 1_776_902_407_000,
            },
        },
        {
            "type": "custom_message",
            "id": "custom01",
            "parentId": "user0002",
            "timestamp": "2026-08-21T00:00:08.000Z",
            "customType": "fixture-context",
            "content": "extension supplied context",
            "display": False,
        },
        {
            "type": "compaction",
            "id": "compact1",
            "parentId": "custom01",
            "timestamp": "2026-08-21T00:00:09.000Z",
            "summary": "Earlier work was summarized.",
            "firstKeptEntryId": "user0001",
            "tokensBefore": 100,
            "usage": _usage(4, 2, 0.004),
        },
        {
            "type": "session_info",
            "id": "session1",
            "parentId": "compact1",
            "timestamp": "2026-08-21T00:00:10.000Z",
            "name": "Pi fixture session",
        },
        {
            "type": "custom",
            "id": "state001",
            "parentId": "session1",
            "timestamp": "2026-08-21T00:00:11.000Z",
            "customType": "fixture-state",
            "data": {"count": 1},
        },
    ]
    path.write_text("\n".join(json.dumps(entry) for entry in entries) + "\n", encoding="utf-8")
    return path


def test_public_module_spec_is_discoverable():
    assert pi_install.MODULE["cell_type"] == "pi"
    assert pi_install.MODULE["source_arg"] == "--pi-sessions-dir"
    assert pi_install.MODULE["instructions_from"] == ("pi", "claude_code")
    assert pi_install.MODULE["skill"] == "flex:sessions:pi"


def test_discovery_requires_native_session_header(tmp_path: Path):
    canonical = _write_session(tmp_path)
    transcript = tmp_path / "--repo--" / "subagent-artifacts" / "child_transcript.jsonl"
    transcript.parent.mkdir()
    transcript.write_text(
        json.dumps({"recordType": "message", "role": "assistant", "text": "derivative"}) + "\n",
        encoding="utf-8",
    )

    assert _source_files(tmp_path) == [canonical]


def test_pi_event_uses_targeted_writer(monkeypatch, tmp_path: Path):
    from types import SimpleNamespace

    import flex.registry as registry
    from flex.modules.engines import drain_corpus_paths

    source = tmp_path / "sessions"
    path = _write_session(source)
    db_path = tmp_path / "pi.db"
    conn = _cell(db_path)
    conn.execute(
        "INSERT OR REPLACE INTO _meta(key,value) VALUES('pi_source_path',?)",
        (str(source),),
    )
    conn.commit()
    conn.close()
    monkeypatch.setattr(registry, "list_cells", lambda: [{
        "name": "pi", "cell_type": "pi", "path": str(db_path),
        "watch_path": str(source), "active": 1,
    }])
    for name in ("mark_refresh_started", "mark_refresh_committed", "mark_refresh_failed"):
        monkeypatch.setattr(registry, name, lambda *args, **kwargs: None)

    event = SimpleNamespace(cell_name="pi", source_path=path)
    assert drain_corpus_paths([event])["indexed"] > 0
    with sqlite3.connect(db_path) as check:
        assert check.execute(
            "SELECT COUNT(*) FROM _types_pi_entry WHERE source_id='pi-fixture'"
        ).fetchone()[0] == 11


def test_pi_event_runs_before_older_failing_filesystem_event(monkeypatch, tmp_path: Path):
    from types import SimpleNamespace

    import flex.registry as registry
    from flex.modules.engines import drain_corpus_paths

    source = tmp_path / "sessions"
    path = _write_session(source)
    pi_db = tmp_path / "pi.db"
    conn = _cell(pi_db)
    conn.execute(
        "INSERT OR REPLACE INTO _meta(key,value) VALUES('pi_source_path',?)",
        (str(source),),
    )
    conn.commit()
    conn.close()
    broken_db = tmp_path / "broken.db"
    sqlite3.connect(broken_db).close()
    cells = [
        {"name": "documents", "cell_type": "filesystem", "path": str(broken_db),
         "watch_path": str(tmp_path), "active": 1},
        {"name": "pi", "cell_type": "pi", "path": str(pi_db),
         "watch_path": str(source), "active": 1},
    ]
    monkeypatch.setattr(registry, "list_cells", lambda: cells)
    started = []
    monkeypatch.setattr(registry, "mark_refresh_started",
                        lambda name, **_kw: started.append(name))
    monkeypatch.setattr(registry, "mark_refresh_committed", lambda *_a, **_kw: None)
    monkeypatch.setattr(registry, "mark_refresh_failed", lambda *_a, **_kw: None)
    bad = SimpleNamespace(cell_name="documents", source_path=tmp_path / "broken.md",
                          observed_at=1.0)
    good = SimpleNamespace(cell_name="pi", source_path=path, observed_at=2.0)

    result = drain_corpus_paths([bad, good])

    assert started[:2] == ["pi", "documents"]
    assert result["indexed"] > 0
    assert result["failed"] == 1
    assert result["failed_events"] == [bad]
    assert result["deferred"] == []


def test_transpile_preserves_tree_usage_and_shared_projection(tmp_path: Path):
    source = tmp_path / "sessions"
    _write_session(source)
    conn = _cell(tmp_path / "pi.db")

    stats = transpile(source, conn)

    assert stats == {"sessions": 1, "chunks": 11, "entries": 11}
    sidecar = conn.execute(
        """
        SELECT session_version, latest_leaf_id, entry_count, active_entry_count,
               message_count, branch_point_count, orphan_count, session_title,
               provider, model, thinking_level, last_stop_reason, errored,
               usage_input, usage_output, reasoning_tokens, total_tokens,
               ROUND(total_cost, 3)
        FROM _types_pi_session
        """
    ).fetchone()
    assert tuple(sidecar) == (
        3,
        "state001",
        11,
        9,
        4,
        1,
        0,
        "Pi fixture session",
        "openai-codex",
        "gpt-5.6-sol",
        "high",
        None,
        0,
        19,
        9,
        2,
        28,
        0.019,
    )
    assert conn.execute("SELECT COUNT(*) FROM _types_pi_entry").fetchone()[0] == 11
    assert tuple(
        conn.execute(
            "SELECT is_active_branch, child_count FROM _types_pi_entry WHERE native_entry_id = 'user0001'"
        ).fetchone()
    ) == (1, 2)
    assert conn.execute(
        "SELECT is_active_branch FROM _types_pi_entry WHERE native_entry_id = 'assist01'"
    ).fetchone()[0] == 0
    assert json.loads(
        conn.execute(
            "SELECT payload_json FROM _types_pi_entry WHERE native_entry_id = 'state001'"
        ).fetchone()[0]
    )["data"] == {"count": 1}

    source_row = conn.execute(
        "SELECT source, title, model FROM _raw_sources"
    ).fetchone()
    assert tuple(source_row) == ("pi:pi-fixture", "Pi fixture session", "gpt-5.6-sol")
    assert conn.execute("SELECT DISTINCT source_type FROM _edges_source").fetchone()[0] == "pi"
    types = {row[0] for row in conn.execute("SELECT type FROM _types_message")}
    assert {
        "user_prompt",
        "agent_thought",
        "assistant",
        "tool_call",
        "tool_result",
        "agent_context",
        "agent_config",
    } <= types
    tool_ops = [
        tuple(row)
        for row in conn.execute(
            "SELECT tool_name, target_file, success FROM _edges_tool_ops ORDER BY rowid"
        )
    ]
    assert ("write", "/repo/app.py", None) in tool_ops
    assert ("write", "/repo/app.py", 1) in tool_ops
    assert conn.execute(
        "SELECT COUNT(*) FROM chunks_fts WHERE chunks_fts MATCH 'inspect'"
    ).fetchone()[0] >= 1
    conn.close()


def test_transpile_rebuild_is_idempotent(tmp_path: Path):
    source = tmp_path / "sessions"
    _write_session(source)
    conn = _cell(tmp_path / "pi.db")

    first = transpile(source, conn)
    second = transpile(source, conn)

    assert first == second
    assert conn.execute(
        "SELECT COUNT(*) FROM _edges_source WHERE source_type='pi'"
    ).fetchone()[0] == first["chunks"]
    assert conn.execute("SELECT COUNT(*) FROM _types_pi_entry").fetchone()[0] == first["entries"]
    # the write call body and its short result: no 50-character floor
    assert conn.execute("SELECT COUNT(*) FROM _types_file_body").fetchone()[0] == 2
    conn.close()


def test_session_replacement_preserves_other_sessions_and_vectors(tmp_path: Path):
    source = tmp_path / "sessions"
    path = _write_session(source)
    other = path.with_name("other.jsonl")
    other_entries = [json.loads(line) for line in path.read_text().splitlines()]
    other_entries[0]["id"] = "other-session"
    other.write_text("\n".join(json.dumps(entry) for entry in other_entries) + "\n")
    conn = _cell(tmp_path / "pi.db")
    transpile(source, conn)
    other_before = conn.execute(
        "SELECT COUNT(*) FROM _types_pi_entry WHERE source_id='other-session'"
    ).fetchone()[0]
    stable_id = "pi-fixture:user0001:0"
    conn.execute("UPDATE _raw_chunks SET embedding=? WHERE id=?", (b"stable", stable_id))
    conn.commit()

    tail = {
        "type": "message", "id": "assist02", "parentId": "state001",
        "timestamp": "2026-08-21T00:00:12.000Z",
        "message": {"role": "assistant", "content": "new tail"},
    }
    with path.open("a") as handle:
        handle.write(json.dumps(tail) + "\n")

    counters = {}
    session_id, _chunks, entries = replace_session(path, conn, stats=counters)

    assert session_id == "pi-fixture"
    assert entries == 12
    assert counters["reused_embeddings"] >= 1
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_pi_entry WHERE source_id='other-session'"
    ).fetchone()[0] == other_before
    assert conn.execute(
        "SELECT embedding FROM _raw_chunks WHERE id=?", (stable_id,)
    ).fetchone()[0] == b"stable"
    assert conn.execute(
        "SELECT content FROM _raw_chunks WHERE id='pi-fixture:assist02:0'"
    ).fetchone()[0] == "new tail"
    assert conn.execute(
        "SELECT size_bytes FROM _pi_source_state WHERE source_path=?", (str(path.resolve()),)
    ).fetchone()[0] == path.stat().st_size

    # A leaf redirect changes the active branch without removing its old entries.
    with path.open("a") as handle:
        handle.write(json.dumps({
            "type": "leaf", "id": "leaf0002", "parentId": "assist02",
            "targetId": "user0001",
        }) + "\n")
    replace_session(path, conn)
    assert conn.execute(
        "SELECT latest_leaf_id FROM _types_pi_session WHERE source_id='pi-fixture'"
    ).fetchone()[0] == "user0001"
    assert conn.execute(
        "SELECT is_active_branch FROM _types_pi_entry "
        "WHERE source_id='pi-fixture' AND native_entry_id='assist02'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_pi_entry WHERE source_id='pi-fixture'"
    ).fetchone()[0] == 13
    conn.close()


def test_failed_session_replacement_keeps_previous_rows(tmp_path: Path, monkeypatch):
    source = tmp_path / "sessions"
    path = _write_session(source)
    conn = _cell(tmp_path / "pi.db")
    transpile(source, conn)
    before = conn.execute(
        "SELECT COUNT(*) FROM _types_pi_entry WHERE source_id='pi-fixture'"
    ).fetchone()[0]

    def fail_after_clear(*_args):
        raise RuntimeError("parser failed")

    monkeypatch.setattr(
        "flex.modules.pi.compile.worker._transpile_session", fail_after_clear
    )
    with pytest.raises(RuntimeError, match="parser failed"):
        replace_session(path, conn)

    assert conn.execute(
        "SELECT COUNT(*) FROM _types_pi_entry WHERE source_id='pi-fixture'"
    ).fetchone()[0] == before
    assert conn.execute(
        "SELECT COUNT(*) FROM chunks_fts WHERE chunks_fts MATCH 'inspect'"
    ).fetchone()[0] >= 1
    conn.close()


def test_refresh_updates_only_changed_session(tmp_path: Path):
    source = tmp_path / "sessions"
    path = _write_session(source)
    conn = _cell(tmp_path / "pi.db")
    transpile(source, conn)
    signature, size = compute_source_signature(source)
    pi_refresh._record_source_state(conn, source, signature, size)
    conn.close()

    with path.open("a") as handle:
        handle.write(json.dumps({
            "type": "message", "id": "assist02", "parentId": "state001",
            "message": {"role": "assistant", "content": "new tail"},
        }) + "\n")
    stats = pi_refresh.refresh(str(tmp_path / "pi.db"))

    assert stats["sources"] == 1
    assert stats["pending"] == 0
    conn = sqlite3.connect(tmp_path / "pi.db")
    assert conn.execute(
        "SELECT content FROM _raw_chunks WHERE id='pi-fixture:assist02:0'"
    ).fetchone()[0] == "new tail"
    conn.close()


def test_refresh_removes_only_deleted_session(tmp_path: Path):
    source = tmp_path / "sessions"
    path = _write_session(source)
    other = path.with_name("other.jsonl")
    other_entries = [json.loads(line) for line in path.read_text().splitlines()]
    other_entries[0]["id"] = "other-session"
    other.write_text("\n".join(json.dumps(entry) for entry in other_entries) + "\n")
    conn = _cell(tmp_path / "pi.db")
    transpile(source, conn)
    signature, size = compute_source_signature(source)
    pi_refresh._record_source_state(conn, source, signature, size)
    conn.close()

    other.unlink()
    stats = pi_refresh.refresh(str(tmp_path / "pi.db"))

    assert stats["pending"] == 0
    conn = sqlite3.connect(tmp_path / "pi.db")
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_pi_session WHERE source_id='other-session'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_pi_session WHERE source_id='pi-fixture'"
    ).fetchone()[0] == 1
    conn.close()


def test_polled_refresh_reports_committed_pending_work(monkeypatch):
    import flex.registry as registry

    calls = []
    monkeypatch.setattr(registry, "get_cell_metadata",
                        lambda _name: {"active": 1, "path": "/tmp/pi-cell.db"})
    monkeypatch.setattr("flex.lifecycle_jobs.execute_job",
                        lambda name: calls.append(name) or {"sources": 20, "pending": 3})
    monkeypatch.setattr(pi_refresh, "refresh",
                        lambda *_a, **_k: pytest.fail("CLI must use common admission"))

    assert pi_refresh.main() == 0
    assert calls == ["pi"]


def test_polled_refresh_exits_nonzero_on_failure(monkeypatch):
    import flex.registry as registry

    monkeypatch.setattr(registry, "get_cell_metadata",
                        lambda _name: {"active": 1, "path": "/tmp/pi-cell.db"})
    monkeypatch.setattr("flex.lifecycle_jobs.execute_job",
                        lambda name: (_ for _ in ()).throw(RuntimeError("database is locked")))
    monkeypatch.setattr(registry, "mark_refresh_committed",
                        lambda *_a, **_kw: pytest.fail("CLI must not duplicate job receipts"))

    assert pi_refresh.main() == 1


def test_semantic_catchup_uses_admission_and_drains_null_vectors(tmp_path, monkeypatch):
    database = tmp_path / "pi.db"
    conn = sqlite3.connect(database)
    conn.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY,content TEXT,embedding BLOB)")
    conn.execute("INSERT INTO _raw_chunks VALUES('one','content',NULL)")
    conn.commit()
    conn.close()
    enriched = []

    class Lease:
        acquired = True

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    monkeypatch.setattr(pi_semantic, "resolve_cell", lambda _name: database)
    monkeypatch.setattr(pi_semantic, "try_heavy_lease", lambda **_kwargs: Lease())

    def embed(conn, **_kwargs):
        conn.execute("UPDATE _raw_chunks SET embedding=x'00000000' WHERE embedding IS NULL")
        conn.commit()
        return 1

    monkeypatch.setattr(pi_semantic, "_batch_embed_chunks", embed)
    monkeypatch.setattr(
        pi_semantic, "run_enrichment",
        lambda _conn, cell_type: enriched.append(cell_type),
    )

    assert pi_semantic.run(wait_seconds=0) == 0
    assert enriched == ["pi"]


def test_transpile_replays_durable_leaf_redirect(tmp_path: Path):
    source = tmp_path / "sessions"
    path = _write_session(source)
    leaf = {
        "type": "leaf",
        "id": "leaf0001",
        "parentId": "state001",
        "timestamp": "2026-08-21T00:00:12.000Z",
        "targetId": "user0001",
    }
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(leaf) + "\n")
    conn = _cell(tmp_path / "pi.db")

    stats = transpile(source, conn)

    assert stats == {"sessions": 1, "chunks": 11, "entries": 12}
    sidecar = conn.execute(
        """
        SELECT latest_leaf_id,active_entry_count,branch_point_count,orphan_count
        FROM _types_pi_session WHERE source_id='pi-fixture'
        """
    ).fetchone()
    assert tuple(sidecar) == ("user0001", 3, 1, 0)
    leaf_row = conn.execute(
        """
        SELECT target_id,is_active_branch
        FROM _types_pi_entry WHERE native_entry_id='leaf0001'
        """
    ).fetchone()
    assert tuple(leaf_row) == ("user0001", 0)
    assert conn.execute(
        "SELECT is_active_branch FROM _types_pi_entry WHERE native_entry_id='user0001'"
    ).fetchone()[0] == 1
    assert conn.execute(
        "SELECT is_active_branch FROM _types_pi_entry WHERE native_entry_id='state001'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT DISTINCT branch_id FROM _types_message WHERE entry_uuid='assist01'"
    ).fetchone()[0] == 1
    conn.close()


def test_real_local_pi_corpus_is_source_faithful(tmp_path: Path):
    # Opt-in: it transpiles the whole local Pi corpus into
    # tmp_path, writing tens of GB and running for hours, enough
    # to fill a disk.
    if os.environ.get("FLEX_TEST_REAL_PI") != "1":
        pytest.skip("set FLEX_TEST_REAL_PI=1 to transpile the real local Pi corpus")
    if not DEFAULT_PI_SESSIONS.is_dir():
        pytest.skip("local Pi session corpus is unavailable")
    paths = _source_files(DEFAULT_PI_SESSIONS)
    if not paths:
        pytest.skip("local Pi session corpus has no canonical sessions")
    assert all("subagent-artifacts" not in path.parts for path in paths)

    conn = _cell(tmp_path / "pi-real.db")
    stats = transpile(DEFAULT_PI_SESSIONS, conn)

    assert conn.execute("SELECT COUNT(*) FROM _types_pi_session").fetchone()[0] == stats["sessions"]
    assert conn.execute("SELECT COUNT(*) FROM _types_pi_entry").fetchone()[0] == stats["entries"]
    assert conn.execute(
        "SELECT COALESCE(SUM(entry_count), 0) FROM _types_pi_session"
    ).fetchone()[0] == stats["entries"]
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_pi_entry WHERE json_valid(payload_json) = 0"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_message WHERE type = 'agent_thought'"
    ).fetchone()[0] > 0
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_message WHERE type IN ('tool_call', 'agent_delegation')"
    ).fetchone()[0] > 0
    assert conn.execute(
        "SELECT COUNT(*) FROM _types_pi_session WHERE model IS NOT NULL"
    ).fetchone()[0] > 0
    conn.close()
