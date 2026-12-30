import sqlite3
import pytest


pytestmark = pytest.mark.unit


def test_soft_detect_leaves_unknown_tilde_user_tokens_literal():
    from flex.modules.claude_code.compile.soft_detect import detect_file_ops

    ops = detect_file_ops("tail ~100MB")

    assert len(ops) == 1
    assert ops[0].file_path == "~100MB"
    assert ops[0].inferred_op == "read"


def test_soft_detect_expands_home_relative_paths(monkeypatch, tmp_path):
    from flex.modules.claude_code.compile.soft_detect import detect_file_ops

    monkeypatch.setenv("HOME", str(tmp_path))

    ops = detect_file_ops("cat ~/notes.md")

    assert len(ops) == 1
    assert ops[0].file_path == str(tmp_path / "notes.md")


def test_scan_sessions_backs_off_unchanged_failing_session(monkeypatch, tmp_path):
    from flex.modules.claude_code.compile import worker

    projects = tmp_path / "projects"
    projects.mkdir()
    jsonl = projects / "agent-bad.jsonl"
    jsonl.write_text('{"type":"user"}\n', encoding="utf-8")
    attempts = {"n": 0}

    def fail_sync(_session_id, _conn, skip_embed=False, **_others):
        # Mirrors the real signature (cf. _boom in test_unified_sync.py). The daemon
        # passes skip_embed — capture parses, the bounded sweep embeds — so a
        # 2-arg stub raises TypeError at CALL time and never runs its own body.
        attempts["n"] += 1
        attempts["skip_embed"] = skip_embed
        raise RuntimeError("bad session")

    monkeypatch.setattr(worker, "CLAUDE_PROJECTS", projects)
    monkeypatch.setattr(worker, "sync_session_messages", fail_sync)
    monkeypatch.setattr(worker, "_update_warmup", lambda *_args: None)
    monkeypatch.setattr(worker.time, "monotonic", lambda: 100.0)

    size_cache = {}
    error_cache = {}
    conn = sqlite3.connect(":memory:")
    worker.scan_sessions(conn, size_cache, error_cache)
    worker.scan_sessions(conn, size_cache, error_cache)

    assert attempts["n"] == 1
    assert error_cache["agent-bad"]["retry_after"] == 105.0
    # Capture must not embed inline: that call would hold the single tick loop for as
    # long as the CPU takes, starving the sweep, the corpus reconcile and enrichment.
    assert attempts["skip_embed"] is True
