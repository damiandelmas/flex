"""Codex multi-source ingestion tests."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import _ensure_content_tables, _ensure_core_tables
from flex.modules.codex import refresh as codex_refresh
from flex.modules.codex.compile.worker import (
    backfill_codex_source_provenance,
    ensure_codex_tables,
    transpile,
)
from flex.modules.codex.sources import CodexSource, resolve_sources


pytestmark = [pytest.mark.unit, pytest.mark.sync]


def _cell(tmp_path: Path, source: Path) -> Path:
    cell = tmp_path / "codex-cell.db"
    conn = sqlite3.connect(cell)
    conn.row_factory = sqlite3.Row
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    ensure_codex_tables(conn)
    conn.execute(
        "INSERT OR REPLACE INTO _meta (key, value) VALUES ('codex_source_path', ?)",
        (str(source),),
    )
    conn.commit()
    conn.close()
    return cell


def _write_rollout(sessions_dir: Path, session_id: str, prompt: str = "hello") -> Path:
    sessions_dir.mkdir(parents=True, exist_ok=True)
    path = sessions_dir / f"rollout-test-{session_id}.jsonl"
    path.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "session_meta",
                        "timestamp": "2026-04-27T12:00:00Z",
                        "payload": {"id": session_id, "cwd": "/repo"},
                    }
                ),
                json.dumps(
                    {
                        "type": "response_item",
                        "timestamp": "2026-04-27T12:00:01Z",
                        "payload": {
                            "type": "message",
                            "role": "user",
                            "content": [{"type": "input_text", "text": prompt}],
                        },
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _write_state_db(
    codex_home: Path, session_id: str, title: str, model: str = "gpt-test",
    *, source: str = "cli", agent_role: str | None = None,
    agent_nickname: str | None = None,
) -> Path:
    codex_home.mkdir(parents=True, exist_ok=True)
    db = codex_home / "state_5.sqlite"
    conn = sqlite3.connect(db)
    conn.execute(
        """
        CREATE TABLE threads (
            id TEXT PRIMARY KEY,
            title TEXT,
            git_branch TEXT,
            git_sha TEXT,
            git_origin_url TEXT,
            model TEXT,
            agent_role TEXT,
            agent_nickname TEXT,
            source TEXT,
            cli_version TEXT
        )
        """
    )
    conn.execute(
        """INSERT INTO threads (
             id, title, model, source, agent_role, agent_nickname
           ) VALUES (?, ?, ?, ?, ?, ?)""",
        (session_id, title, model, source, agent_role, agent_nickname),
    )
    conn.commit()
    conn.close()
    return db


def test_codex_homes_are_read_beside_the_first(tmp_path: Path, monkeypatch, set_setting):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    first, folder, apart = (tmp_path / n for n in ("global", "folder", "apart"))
    set_setting("codex_homes", [str(folder), {"sessions_dir": str(apart / "logs"), "state_db": str(apart / "s.db")}])
    conn = sqlite3.connect(_cell(tmp_path, first / "sessions"))

    sources = resolve_sources(conn)
    assert [s.sessions_dir for s in sources] == [first / "sessions", folder / "sessions", apart / "logs"]
    assert sources[2].state_db == apart / "s.db"


def test_resolve_sources_does_not_discover_unregistered_codex_homes(tmp_path: Path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    primary_sessions = tmp_path / "primary" / ".codex" / "sessions"
    stray_home = home / "agents" / "other-a" / ".codex"
    _write_rollout(primary_sessions, "11111111-1111-1111-1111-111111111111")
    _write_rollout(stray_home / "sessions", "22222222-2222-2222-2222-222222222222")
    cell = _cell(tmp_path, primary_sessions)

    conn = sqlite3.connect(cell)
    sources = resolve_sources(conn)
    conn.close()

    homes = {str(source.codex_home) for source in sources}
    assert str(stray_home) not in homes


def test_transpile_uses_source_specific_state_db_and_records_provenance(tmp_path: Path):
    session_id = "22222222-2222-2222-2222-222222222222"
    codex_home = tmp_path / "boxed" / ".codex"
    sessions = codex_home / "sessions"
    _write_rollout(sessions, session_id)
    state_db = _write_state_db(
        codex_home, session_id, "Boxed Title",
        source="cli", agent_role="manager", agent_nickname="Darwin",
    )
    cell = _cell(tmp_path, sessions)
    conn = sqlite3.connect(cell)
    conn.row_factory = sqlite3.Row

    stats = transpile(
        sessions,
        conn,
        state_db=state_db,
        source_meta={
            "source_kind": "explicit",
            "codex_home": str(codex_home),
            "sessions_dir": str(sessions),
            "state_db": str(state_db),
        },
    )

    assert stats["sessions"] == 1
    source = conn.execute(
        "SELECT title, model FROM _raw_sources WHERE source_id = ?", (session_id,)
    ).fetchone()
    assert dict(source) == {"title": "Boxed Title", "model": "gpt-test"}
    provenance = conn.execute(
        """SELECT source_kind, codex_home, thread_source, agent_role, agent_nickname
           FROM _types_codex_source WHERE session_id = ?""",
        (session_id,),
    ).fetchone()
    assert dict(provenance) == {
        "source_kind": "explicit", "codex_home": str(codex_home),
        "thread_source": "cli", "agent_role": "manager",
        "agent_nickname": "Darwin",
    }

    # Invocation provenance belongs to state_5 and is repaired even when the
    # rollout bytes themselves do not change.
    state = sqlite3.connect(state_db)
    state.execute(
        "UPDATE threads SET source='exec',agent_role='worker' WHERE id=?",
        (session_id,),
    )
    state.commit()
    state.close()
    ensure_codex_tables(conn)
    repaired = conn.execute(
        "SELECT thread_source,agent_role FROM _types_codex_source WHERE session_id=?",
        (session_id,),
    ).fetchone()
    assert tuple(repaired) == ("exec", "worker")

    conn.execute("DELETE FROM _types_codex_source WHERE session_id=?", (session_id,))
    conn.commit()
    repaired_count = backfill_codex_source_provenance(
        conn,
        [CodexSource(
            codex_home=codex_home,
            sessions_dir=sessions,
            state_db=state_db,
            source_kind="explicit",
            source_field="test",
            source_order=0,
        )],
    )
    assert repaired_count > 0
    restored = conn.execute(
        "SELECT thread_source,agent_role FROM _types_codex_source WHERE session_id=?",
        (session_id,),
    ).fetchone()
    assert tuple(restored) == ("exec", "worker")


def test_refresh_indexes_extra_source_and_records_provenance(tmp_path: Path, monkeypatch, set_setting):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    primary_id = "33333333-3333-3333-3333-333333333333"
    extra_id = "44444444-4444-4444-4444-444444444444"
    global_sessions = tmp_path / "global" / ".codex" / "sessions"
    extra_home = tmp_path / "extra" / ".codex"
    _write_rollout(global_sessions, primary_id, prompt="global")
    _write_rollout(extra_home / "sessions", extra_id, prompt="extra")
    cell = _cell(tmp_path, global_sessions)
    set_setting("codex_homes", [str(extra_home)])
    monkeypatch.setattr(codex_refresh, "_embed_and_enrich", lambda *args, **kwargs: None)

    result = codex_refresh.refresh(str(cell))

    assert result["sources"] == 2
    conn = sqlite3.connect(cell)
    homes = {
        row[0]
        for row in conn.execute(
            "SELECT codex_home FROM _types_codex_source WHERE session_id IN (?, ?)",
            (primary_id, extra_id),
        )
    }
    conn.close()
    assert str(global_sessions.parent) in homes
    assert str(extra_home) in homes
