"""Codex refresh tests."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import _ensure_content_tables, _ensure_core_tables
from flex.modules.codex import refresh as codex_refresh
from flex.modules.codex.compile.worker import ensure_codex_tables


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


def _write_rollout(source: Path) -> None:
    source.mkdir()
    (source / "rollout-test.jsonl").write_text(
        '{"type":"session_meta","timestamp":"2026-04-27T12:00:00Z","payload":{"id":"11111111-1111-1111-1111-111111111111","cwd":"/repo"}}\n'
        '{"type":"response_item","timestamp":"2026-04-27T12:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}}\n',
        encoding="utf-8",
    )


def test_codex_refresh_dry_run_detects_signature_change(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    source = tmp_path / "sessions"
    _write_rollout(source)
    cell = _cell(tmp_path, source)

    result = codex_refresh.refresh(str(cell), dry_run=True)

    assert result == {
        "dry_run": True,
        "needs_resync": True,
        "sources": 1,
        "source_candidates": 1,
    }


def test_codex_refresh_records_source_signature_and_short_circuits(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    source = tmp_path / "sessions"
    _write_rollout(source)
    cell = _cell(tmp_path, source)
    monkeypatch.setattr(codex_refresh, "_transpile_source", lambda *args, **kwargs: {"sessions": 1, "chunks": 1})
    monkeypatch.setattr(codex_refresh, "_embed_and_enrich", lambda *args, **kwargs: None)

    first = codex_refresh.refresh(str(cell))
    second = codex_refresh.refresh(str(cell))

    assert first["sources"] == 1
    assert first["chunks"] == 1
    assert first["source_candidates"] == 1
    assert second == {"chunks": 0, "sources": 0, "skipped": "signature unchanged"}

    conn = sqlite3.connect(cell)
    source_row = conn.execute(
        "SELECT value FROM _meta WHERE key = 'codex_source_path'"
    ).fetchone()
    conn.close()
    assert source_row == (str(source),)


def test_codex_refresh_repairs_wrappers_before_unchanged_signature_short_circuit(
    tmp_path: Path, monkeypatch,
):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    source = tmp_path / "sessions"
    _write_rollout(source)
    cell = _cell(tmp_path, source)
    monkeypatch.setattr(
        codex_refresh,
        "_transpile_source",
        lambda *args, **kwargs: {"sessions": 1, "chunks": 1},
    )
    monkeypatch.setattr(codex_refresh, "_embed_and_enrich", lambda *args, **kwargs: None)
    repairs = iter((0, 1))
    monkeypatch.setattr(codex_refresh, "_backfill_exec_wrappers", lambda _conn: next(repairs))

    codex_refresh.refresh(str(cell))
    second = codex_refresh.refresh(str(cell))

    assert second == {
        "chunks": 0,
        "sources": 0,
        "skipped": "signature unchanged",
        "repaired": 1,
    }


def test_codex_refresh_dry_run_detects_extra_source_change(tmp_path: Path, monkeypatch, set_setting):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    source = tmp_path / "sessions"
    extra_home = tmp_path / "extra-codex"
    _write_rollout(source)
    cell = _cell(tmp_path, source)

    set_setting("codex_homes", [str(extra_home)])

    result = codex_refresh.refresh(str(cell), dry_run=True)

    assert result["dry_run"] is True
    assert result["needs_resync"] is True
    assert result["sources"] == 1
    assert result["source_candidates"] == 2


def test_codex_refresh_dry_run_does_not_create_codex_tables(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    source = tmp_path / "sessions"
    _write_rollout(source)
    cell = tmp_path / "codex-cell.db"
    conn = sqlite3.connect(cell)
    conn.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute(
        "INSERT INTO _meta (key, value) VALUES ('codex_source_path', ?)",
        (str(source),),
    )
    conn.commit()
    conn.close()

    result = codex_refresh.refresh(str(cell), dry_run=True)

    assert result["dry_run"] is True
    conn = sqlite3.connect(cell)
    created = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = '_types_codex_source'"
    ).fetchone()
    conn.close()
    assert created is None


def test_codex_refresh_treats_null_vectors_as_independent_debt(
    tmp_path: Path, monkeypatch,
):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    source = tmp_path / "sessions"
    _write_rollout(source)
    cell = _cell(tmp_path, source)
    transpiles = []
    embeddings = []
    monkeypatch.setattr(
        codex_refresh,
        "_transpile_source",
        lambda *args, **kwargs: transpiles.append(True) or {"sessions": 0, "chunks": 0},
    )
    monkeypatch.setattr(
        codex_refresh,
        "_embed_and_enrich",
        lambda _conn: embeddings.append(True),
    )

    codex_refresh.refresh(str(cell))  # records the unchanged-source receipt
    conn = sqlite3.connect(cell)
    conn.execute(
        "INSERT INTO _raw_chunks(id,content,embedding,timestamp) VALUES('debt','x',NULL,0)"
    )
    conn.commit()
    conn.close()

    assert codex_refresh.refresh(str(cell), dry_run=True)["needs_resync"] is True
    result = codex_refresh.refresh(str(cell))

    assert len(transpiles) == 1
    assert embeddings == [True]
    assert result["chunks"] == 0
