"""
E2E test for `flex init` — simulates a new user on a clean machine.

Patches:
  FLEX_HOME        → isolated tmp dir (no ~/.flex/ pollution)
  CLAUDE_DIR/JSON  → isolated tmp dirs
  CLAUDE_PROJECTS  → tmp dir with 2 mock JSONL sessions
  model_ready      → True (uses existing model at ~/.flex/models/)
  _install_systemd → no-op (avoids actual systemd calls in CI)

Asserts full invariant set a new user would expect after `flex init`:
  - cell registered + db on disk
  - MCP entry in claude.json
  - chunks and FTS published before semantic convergence
  - tool_ops extracted
  - message types classified
  - the database query catalog contains the specialized orientation
  - messages / sessions views present
"""

import argparse
import json
import sqlite3

import pytest
from pathlib import Path

from tests.through_flexsql import run_preset


# ---------------------------------------------------------------------------
# Guard: skip if flex is not importable
# ---------------------------------------------------------------------------

def _can_import():
    try:
        import flex.cli
        import flex.modules.claude_code.compile.worker
        return True
    except ImportError:
        return False


pytestmark = [
    pytest.mark.skipif(not _can_import(), reason="flex not importable"),
    pytest.mark.pipeline,
]


# ---------------------------------------------------------------------------
# Mock JSONL session data — minimal but realistic
# ---------------------------------------------------------------------------

_SESSION_A = "aaaaaaaa-0000-0000-0000-000000000001"
_SESSION_B = "aaaaaaaa-0000-0000-0000-000000000002"


def _make_sessions(sessions_dir: Path) -> None:
    """Write 2 mock JSONL sessions under a fake project dir."""
    proj_dir = sessions_dir / "-home-testuser-projects-myapp"
    proj_dir.mkdir(parents=True, exist_ok=True)

    # Session A: user asks → assistant reads + edits a file
    session_a = [
        {
            "type": "user",
            "uuid": "uuid-a001",
            "timestamp": "2026-02-19T10:00:00Z",
            "message": {"role": "user", "content": "Please fix the auth bug"},
            "cwd": "/home/testuser/projects/myapp",
            "parentUuid": None,
        },
        {
            "type": "assistant",
            "uuid": "uuid-a002",
            "timestamp": "2026-02-19T10:00:05Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "I'll look at auth.py and fix it."},
                    {
                        "type": "tool_use",
                        "id": "toolu_0001",
                        "name": "Read",
                        "input": {"file_path": "/home/testuser/projects/myapp/auth.py"},
                    },
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_0001",
                        "content": "def auth(u, p):\n    return u == 'admin'\n",
                    },
                    {
                        "type": "tool_use",
                        "id": "toolu_0002",
                        "name": "Edit",
                        "input": {
                            "file_path": "/home/testuser/projects/myapp/auth.py",
                            "old_string": "return u == 'admin'",
                            "new_string": "return check_password(u, p)",
                        },
                    },
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_0002",
                        "content": "File edited successfully.",
                    },
                ],
            },
            "cwd": "/home/testuser/projects/myapp",
        },
    ]

    # Session B: user asks → assistant writes a new file
    session_b = [
        {
            "type": "user",
            "uuid": "uuid-b001",
            "timestamp": "2026-02-20T09:00:00Z",
            "message": {"role": "user", "content": "Create a utils module"},
            "cwd": "/home/testuser/projects/myapp",
            "parentUuid": None,
        },
        {
            "type": "assistant",
            "uuid": "uuid-b002",
            "timestamp": "2026-02-20T09:00:10Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "I'll create utils.py for you."},
                    {
                        "type": "tool_use",
                        "id": "toolu_0003",
                        "name": "Write",
                        "input": {
                            "file_path": "/home/testuser/projects/myapp/utils.py",
                            "content": "def helper():\n    pass\n",
                        },
                    },
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_0003",
                        "content": "File written successfully.",
                    },
                ],
            },
            "cwd": "/home/testuser/projects/myapp",
        },
    ]

    for sid, entries in [(_SESSION_A, session_a), (_SESSION_B, session_b)]:
        path = proj_dir / f"{sid}.jsonl"
        with open(path, "w") as f:
            for entry in entries:
                f.write(json.dumps(entry) + "\n")


# ---------------------------------------------------------------------------
# Fixture: isolated environment + run flex init
# ---------------------------------------------------------------------------

@pytest.fixture
def initialized_env(tmp_path, monkeypatch):
    """
    Patch all module globals to isolated tmp dirs, create mock sessions,
    run cmd_init, and return a dict with env paths + open cell connection.
    """
    flex_home = tmp_path / "flex"
    flex_home.mkdir()
    (flex_home / "cells").mkdir()

    claude_dir = tmp_path / "claude"
    claude_dir.mkdir()
    claude_json = tmp_path / "claude.json"

    sessions_dir = tmp_path / "sessions"
    sessions_dir.mkdir()
    _make_sessions(sessions_dir)

    # --- patch cli.py module globals ---
    import flex.cli as cli_mod
    monkeypatch.setattr(cli_mod, "FLEX_HOME", flex_home)
    monkeypatch.setattr(cli_mod, "CLAUDE_DIR", claude_dir)
    monkeypatch.setattr(cli_mod, "CLAUDE_JSON", claude_json)
    monkeypatch.delenv("FLEX_SKILL_MODE", raising=False)
    # --- patch registry.py module globals ---
    import flex.registry as reg_mod
    monkeypatch.setattr(reg_mod, "FLEX_HOME", flex_home)
    monkeypatch.setattr(reg_mod, "CELLS_DIR", flex_home / "cells")
    monkeypatch.setattr(reg_mod, "REGISTRY_DB", flex_home / "registry.db")

    # --- patch worker.py module globals ---
    import flex.modules.claude_code.compile.worker as worker_mod
    monkeypatch.setattr(worker_mod, "FLEX_HOME", flex_home)
    monkeypatch.setattr(worker_mod, "CLAUDE_PROJECTS", sessions_dir)

    # --- model: claim ready (real model at ~/.flex/models/ — embedder finds it) ---
    import flex.onnx.fetch as fetch_mod
    monkeypatch.setattr(fetch_mod, "model_ready", lambda: True)

    # --- services: no-op (mock as successful) ---
    monkeypatch.setattr(cli_mod, "_install_systemd", lambda: True)
    monkeypatch.setattr(cli_mod, "_install_launchd", lambda: False)
    # --- kill: no-op. The pkill -f fallback in _kill_pid_services() matches by
    # command line system-wide, so it could kill the real flex services ---
    monkeypatch.setattr(cli_mod, "_kill_pid_services", lambda: None)
    # --- start: no-op. A real start detaches from pytest's session, so the
    # daemon would outlive the test and hold the real ~/.flex/daemon.lock ---
    monkeypatch.setattr(cli_mod, "_start_services_direct", lambda: None)

    # --- run flex init --module claude-code ---
    from flex.cli import cmd_init
    args = argparse.Namespace(command="init", module="claude-code")
    cmd_init(args)

    # --- resolve cell for assertions ---
    from flex.registry import resolve_cell
    cell_path = resolve_cell("claude_code")

    # init loads nothing itself: the worker it starts does. Run the worker's loading step here in its place.
    loading = sqlite3.connect(str(cell_path), timeout=30)
    loading.row_factory = sqlite3.Row
    try:
        worker_mod.initial_backfill(loading, quiet_embed=True, skip_embed=True)
        loading.commit()
    finally:
        loading.close()

    yield {
        "flex_home": flex_home,
        "claude_dir": claude_dir,
        "claude_json": claude_json,
        "sessions_dir": sessions_dir,
        "cell_path": cell_path,
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _open(cell_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(cell_path))
    conn.row_factory = sqlite3.Row
    return conn


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestFlexInitE2E:
    """End-to-end invariants after `flex init` on a clean machine."""

    def test_flex_home_created(self, initialized_env):
        assert initialized_env["flex_home"].exists()
        assert (initialized_env["flex_home"] / "cells").exists()

    def test_registry_has_cell(self, initialized_env):
        assert (initialized_env["flex_home"] / "registry.db").exists()
        cell_path = initialized_env["cell_path"]
        assert cell_path is not None, "claude_code cell not registered"
        assert cell_path.exists(), f"cell db not on disk: {cell_path}"

    def test_claude_json_has_mcp(self, initialized_env):
        claude_json = initialized_env["claude_json"]
        assert claude_json.exists(), "claude.json not created"
        data = json.loads(claude_json.read_text())
        assert "mcpServers" in data
        assert "flex" in data["mcpServers"]
        assert data["mcpServers"]["flex"]["type"] == "http"
        assert "localhost:7134" in data["mcpServers"]["flex"]["url"]
        assert "/mcp" in data["mcpServers"]["flex"]["url"]

    def test_public_flex_skills_installed(self, initialized_env):
        claude_dir = initialized_env["claude_dir"]
        assert (claude_dir / "skills" / "flex-sessions-claudecode" / "SKILL.md").exists()
        assert not (claude_dir / "skills" / "flex" / "SKILL.md").exists()
        assert not (
            claude_dir / "skills" / "flex" / "reference" / "flex-primitives.md"
        ).exists()
        assert not (claude_dir / "skills" / "flex-sessions" / "SKILL.md").exists()
        assert not (claude_dir / "skills" / "flex-sessions-codex" / "SKILL.md").exists()
        assert not (claude_dir / "skills" / "flex-cli" / "SKILL.md").exists()

    def test_sessions_indexed(self, initialized_env):
        conn = _open(initialized_env["cell_path"])
        try:
            chunk_count = conn.execute(
                "SELECT COUNT(*) FROM _raw_chunks"
            ).fetchone()[0]
            session_count = conn.execute(
                "SELECT COUNT(*) FROM _raw_sources"
            ).fetchone()[0]
        finally:
            conn.close()

        assert chunk_count > 0, "No chunks indexed"
        assert session_count == 2, f"Expected 2 sessions, got {session_count}"

    def test_semantic_work_is_durably_queued(self, initialized_env):
        conn = _open(initialized_env["cell_path"])
        try:
            embedded = conn.execute(
                "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NOT NULL"
            ).fetchone()[0]
            meta = dict(conn.execute(
                "SELECT key,value FROM _meta "
                "WHERE key IN ('semantic_status','semantic_pending')"
            ).fetchall())
        finally:
            conn.close()
        assert embedded == 0
        assert meta == {"semantic_pending": "1", "semantic_status": "pending"}

    def test_tool_ops_extracted(self, initialized_env):
        conn = _open(initialized_env["cell_path"])
        try:
            ops = {
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT tool_name FROM _edges_tool_ops"
                ).fetchall()
            }
        finally:
            conn.close()
        expected = {"Read", "Edit", "Write"}
        assert ops & expected, (
            f"Expected at least one of {expected} in tool_ops. Got: {ops}"
        )

    def test_message_types_classified(self, initialized_env):
        conn = _open(initialized_env["cell_path"])
        try:
            types = {
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT type FROM _types_message"
                ).fetchall()
            }
        finally:
            conn.close()
        assert "user_prompt" in types or "tool_call" in types, (
            f"Expected user_prompt or tool_call in types. Got: {types}"
        )

    def test_orient_preset_installed(self, initialized_env):
        from flex.retrieve.presets import PresetLoader

        conn = _open(initialized_env["cell_path"])
        try:
            presets = set(PresetLoader(
                conn, cell_name="claude_code"
            ).list_presets())
            legacy_count = conn.execute("SELECT COUNT(*) FROM _presets").fetchone()[0]
        finally:
            conn.close()
        assert "orient" in presets, (
            f"@orient preset missing. Resolved: {sorted(presets)}"
        )
        assert legacy_count > 0

    def test_views_generated(self, initialized_env):
        conn = _open(initialized_env["cell_path"])
        try:
            views = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='view'"
                ).fetchall()
            }
        finally:
            conn.close()
        assert len(views) > 0, "No views installed"
        # messages + sessions are the canonical query surface
        assert "messages" in views, f"messages view missing. Got: {views}"
        assert "sessions" in views, f"sessions view missing. Got: {views}"

    def test_orient_query_executes(self, initialized_env):
        """@orient must execute without error — the AI entry point."""
        from flex.retrieve.presets import PresetLoader

        conn = _open(initialized_env["cell_path"])
        try:
            loader = PresetLoader(conn, cell_name="claude_code")
            preset = loader.load("orient")
            expected = (
                Path(__file__).resolve().parents[1]
                / "flex/modules/claude_code/stock/native-presets/orient.sql"
            ).read_text()
            assert conn.execute(
                "SELECT sql FROM _presets WHERE name='orient'"
            ).fetchone()[0] == expected
            result = run_preset(conn, "orient")
            assert result
            assert not [block for block in result if "error" in block]
        finally:
            conn.close()

    def test_init_idempotent(self, initialized_env, monkeypatch):
        """Running flex init a second time must not duplicate sessions."""
        import flex.cli as cli_mod
        import flex.registry as reg_mod
        import flex.modules.claude_code.compile.worker as worker_mod
        import flex.onnx.fetch as fetch_mod

        env = initialized_env

        # Re-apply patches (new monkeypatch scope in this test)
        monkeypatch.setattr(cli_mod, "FLEX_HOME", env["flex_home"])
        monkeypatch.setattr(cli_mod, "CLAUDE_DIR", env["claude_dir"])
        monkeypatch.setattr(cli_mod, "CLAUDE_JSON", env["claude_json"])
        monkeypatch.setattr(reg_mod, "FLEX_HOME", env["flex_home"])
        monkeypatch.setattr(reg_mod, "CELLS_DIR", env["flex_home"] / "cells")
        monkeypatch.setattr(reg_mod, "REGISTRY_DB", env["flex_home"] / "registry.db")
        monkeypatch.setattr(worker_mod, "FLEX_HOME", env["flex_home"])
        monkeypatch.setattr(worker_mod, "CLAUDE_PROJECTS", env["sessions_dir"])
        monkeypatch.setattr(fetch_mod, "model_ready", lambda: True)
        monkeypatch.setattr(cli_mod, "_install_systemd", lambda: True)

        conn = _open(env["cell_path"])
        count_before = conn.execute(
            "SELECT COUNT(*) FROM _raw_sources"
        ).fetchone()[0]
        conn.close()

        from flex.cli import cmd_init
        args = argparse.Namespace(command="init")
        cmd_init(args)

        conn = _open(env["cell_path"])
        count_after = conn.execute(
            "SELECT COUNT(*) FROM _raw_sources"
        ).fetchone()[0]
        conn.close()

        assert count_before == count_after, (
            f"Second init duplicated sessions: {count_before} → {count_after}"
        )
