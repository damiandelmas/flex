import argparse
from pathlib import Path
import re
import os
import json
import sqlite3
import subprocess
import sys

import pytest


pytestmark = pytest.mark.unit


def test_sdk_registers_compile_as_the_source_to_cell_command():
    from flex import sdk

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    sdk._register_extra_commands(sub)

    args = parser.parse_args([
        "compile", "/tmp/source", "--name", "example", "--exclude", "*.tmp"
    ])

    assert args.command == "compile"
    assert args.path == "/tmp/source"
    assert args.name == "example"
    assert args.exclude == ["*.tmp"]
    assert callable(args.func)


def test_legacy_index_spelling_rewrites_to_compile(capsys):
    from flex.cli import _rewrite_legacy_index_command

    rewritten = _rewrite_legacy_index_command(
        ["index", "/tmp/source", "--name", "example"]
    )

    assert rewritten == ["compile", "/tmp/source", "--name", "example"]
    warning = capsys.readouterr().err
    assert "flex compile PATH" in warning
    assert "@index" in warning


# ─────────────────────────────────────────────────────────────────────────
# Daemon filesystem-watcher composition — config parsing and explicit
# disablement, without starting any long-running service/thread.
# ─────────────────────────────────────────────────────────────────────────

class TestWatchConfigInvalidValuesDocumentedFallback:
    """Invalid timing/debounce env values must not crash daemon startup —
    they fall back to documented defaults with a clear stderr warning."""

    def test_invalid_quiet_window_falls_back(self, monkeypatch, capsys):
        from flex.watch import DEFAULT_QUIET_WINDOW_S, load_watch_config

        monkeypatch.setenv("FLEX_WATCH_QUIET_WINDOW_MS", "not-a-number")
        config = load_watch_config()

        assert config.quiet_window == DEFAULT_QUIET_WINDOW_S
        err = capsys.readouterr().err
        assert "FLEX_WATCH_QUIET_WINDOW_MS" in err
        assert "default" in err.lower()

    def test_negative_max_latency_falls_back(self, monkeypatch, capsys):
        from flex.watch import DEFAULT_MAX_LATENCY_S, load_watch_config

        monkeypatch.setenv("FLEX_WATCH_MAX_LATENCY_MS", "-1000")
        config = load_watch_config()

        assert config.max_latency == DEFAULT_MAX_LATENCY_S
        assert "FLEX_WATCH_MAX_LATENCY_MS" in capsys.readouterr().err

    def test_non_integer_queue_max_falls_back(self, monkeypatch, capsys):
        from flex.watch import DEFAULT_QUEUE_MAX, load_watch_config

        monkeypatch.setenv("FLEX_WATCH_QUEUE_MAX", "lots")
        config = load_watch_config()

        assert config.queue_max == DEFAULT_QUEUE_MAX

    def test_valid_values_are_honored(self, monkeypatch):
        from flex.watch import load_watch_config

        monkeypatch.setenv("FLEX_WATCH_QUIET_WINDOW_MS", "100")
        monkeypatch.setenv("FLEX_WATCH_MAX_LATENCY_MS", "3000")
        config = load_watch_config()

        assert config.quiet_window == 0.1
        assert config.max_latency == 3.0



def test_coding_agent_specs_drive_shared_assets():
    from flex import cli
    from flex.manage.install_presets import _preset_dirs_for
    from flex.modules.claude_code import ENRICHMENT_STUBS

    for cell_type in ("codex", "pi"):
        view_dirs = cli._find_view_dirs(cell_type, cell_type)
        assert view_dirs[0].parent.parent.name == "claude_code"
        assert cli._ENRICHMENT_STUBS.get(cell_type) == ENRICHMENT_STUBS

        preset_dirs = _preset_dirs_for(cell_type)
        names = [p.parent.parent.name for p in preset_dirs if "modules" in p.parts]
        assert names == ["claude_code", "soma"]


def test_claude_code_legacy_presets_still_include_soma():
    from flex.manage.install_presets import _preset_dirs_for

    preset_dirs = _preset_dirs_for("claude-code")
    names = [p.parent.parent.name for p in preset_dirs if "modules" in p.parts]
    assert names == ["claude_code", "soma"]


def test_docpac_presets_include_docpac_specific_orient():
    from flex.manage.install_presets import _preset_dirs_for

    preset_dirs = _preset_dirs_for("docpac")
    names = [p.parent.parent.name for p in preset_dirs if "modules" in p.parts]
    assert "docpac" in names
    assert any((p / "orient.sql").exists() for p in preset_dirs)


def test_ledger_has_no_bespoke_cli_command(monkeypatch, capsys):
    """Ledger is a cell contract: presets and SQL, never a second CLI API."""
    from flex import cli

    monkeypatch.setattr(sys, "argv", ["flex", "ledger", "recall"])
    monkeypatch.setattr("flex.registry.load_plugins", lambda: None)

    with pytest.raises(SystemExit) as exc:
        cli.main()

    assert exc.value.code == 2
    assert "invalid choice: 'ledger'" in capsys.readouterr().err


def test_core_search_dispatches_existing_handler(monkeypatch):
    from flex import cli

    seen = {}
    monkeypatch.setattr(sys, "argv", ["flex", "core", "search", "--cell", "demo", "SELECT 1"])
    monkeypatch.setattr("flex.registry.load_plugins", lambda: None)
    monkeypatch.setattr(cli, "cmd_search", lambda args: seen.update(cell=args.cell, query=args.query))

    cli.main()

    assert seen == {"cell": "demo", "query": "SELECT 1"}


def test_top_level_search_dispatches_existing_handler(monkeypatch):
    from flex import cli

    seen = {}
    monkeypatch.setattr(sys, "argv", ["flex", "search", "--cell", "demo", "@orient"])
    monkeypatch.setattr("flex.registry.load_plugins", lambda: None)
    monkeypatch.setattr(cli, "cmd_search", lambda args: seen.update(cell=args.cell, query=args.query))

    cli.main()

    assert seen == {"cell": "demo", "query": "@orient"}


@pytest.mark.parametrize(
    ("effective_mb", "mcp_max", "worker_max"),
    [(4096, 4096, 768), (6144, 4096, 768), (8192, 4096, 1024), (16384, 4096, 2048), (65536, 4096, 6144)],
)
def test_service_memory_limits_scale_with_machine(
    monkeypatch, effective_mb, mcp_max, worker_max,
):
    from flex import cli

    monkeypatch.delenv("FLEX_MEMORY_BUDGET_MB", raising=False)
    limits = cli._service_memory_limits(effective_mb)

    assert limits["mcp_max"] == mcp_max
    assert limits["worker_max"] == worker_max
    assert limits["mcp_high"] >= 2700, "the model takes that much, and held below it no message ever gets a vector"
    assert limits["mcp_high"] < limits["mcp_max"]
    assert limits["worker_high"] < limits["worker_max"]


def test_service_memory_override_is_explicit(monkeypatch):
    from flex import cli

    monkeypatch.setenv("FLEX_MEMORY_BUDGET_MB", "3072")

    limits = cli._service_memory_limits(8192)

    assert limits["mcp_max"] == 3072
    assert limits["worker_max"] == 1536


def test_unknown_top_level_word_reports_core_escape_hatch(monkeypatch, tmp_path, capsys):
    from flex import cli

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["flex", "context", "@orient"])

    with pytest.raises(SystemExit) as exc:
        cli.main()

    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "`flex context` project commands are deprecated" in err
    assert "Use the Flex MCP tool" in err
    assert "flex search --database <name>" in err


def test_status_json_includes_operational_state(monkeypatch, tmp_path, capsys):
    from flex import cli

    cell_path = tmp_path / "cell.db"
    db = sqlite3.connect(cell_path)
    db.execute("CREATE TABLE _raw_chunks (id TEXT)")
    db.execute("CREATE TABLE _raw_sources (source_id TEXT)")
    db.execute("INSERT INTO _raw_chunks VALUES ('c1')")
    db.execute("INSERT INTO _raw_sources VALUES ('s1')")
    db.commit()
    db.close()

    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "path": str(cell_path),
        "cell_type": "docpac",
        "lifecycle": "refresh",
        "refresh_interval": 1800,
        "refresh_status": None,
        "last_refresh_at": None,
        "active": 0,
        "unlisted": 1,
        "refresh_module": "flex.modules.demo.refresh",
        "refresh_script": None,
    }])

    cli.cmd_status(argparse.Namespace(json=True, all=True))
    data = json.loads(capsys.readouterr().out)

    assert data[0]["name"] == "demo"
    assert data[0]["active"] is False
    assert data[0]["unlisted"] is True
    assert data[0]["discoverable"] is False
    assert data[0]["warm_on_startup"] is False
    assert data[0]["refresh_due"] is True
    assert data[0]["refresh_never_run"] is True
    assert data[0]["refresh_overdue"] is False
    assert data[0]["refresh_stale"] is False
    assert data[0]["effective_refresh_status"] == "never-run"
    assert data[0]["chunks"] == 1
    assert data[0]["sources"] == 1


def test_status_json_includes_watch_state(monkeypatch, tmp_path, capsys):
    from flex import cli

    cell_path = tmp_path / "watch.db"
    db = sqlite3.connect(cell_path)
    db.execute("CREATE TABLE _raw_chunks (id TEXT)")
    db.execute("CREATE TABLE _raw_sources (source_id TEXT)")
    db.commit()
    db.close()

    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "codex",
        "path": str(cell_path),
        "cell_type": "codex",
        "lifecycle": "watch",
        "refresh_status": "running",
        "refresh_stale_after_s": 600,  # staleness is declared by the cell
        "last_refresh_at": "2000-01-01T00:00:00+00:00",
        "watch_path": str(tmp_path / "sessions"),
        "watch_pattern": "**/rollout-*.jsonl",
        "active": 1,
        "unlisted": 0,
        "refresh_module": "flex.modules.codex.refresh",
        "refresh_script": None,
    }])

    cli.cmd_status(argparse.Namespace(json=True, all=False, problems=False))
    data = json.loads(capsys.readouterr().out)

    assert data[0]["name"] == "codex"
    assert data[0]["lifecycle"] == "watch"
    assert data[0]["watch_path"].endswith("sessions")
    assert data[0]["watch_pattern"] == "**/rollout-*.jsonl"
    assert data[0]["watch_problem"] == "watch-stale-running"


def test_status_default_hides_inactive_and_unlisted_cells(monkeypatch, tmp_path, capsys):
    from flex import cli

    paths = {}
    for name in ("listed", "hidden", "inactive"):
        path = tmp_path / f"{name}.db"
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE _raw_chunks (id TEXT)")
        db.execute("CREATE TABLE _raw_sources (source_id TEXT)")
        db.commit()
        db.close()
        paths[name] = str(path)

    monkeypatch.setattr("flex.registry.list_cells", lambda: [
        {
            "name": "listed",
            "path": paths["listed"],
            "cell_type": "docpac",
            "lifecycle": "static",
            "active": 1,
            "unlisted": 0,
        },
        {
            "name": "hidden",
            "path": paths["hidden"],
            "cell_type": "docpac",
            "lifecycle": "static",
            "active": 1,
            "unlisted": 1,
        },
        {
            "name": "inactive",
            "path": paths["inactive"],
            "cell_type": "docpac",
            "lifecycle": "static",
            "active": 0,
            "unlisted": 0,
        },
    ])

    cli.cmd_status(argparse.Namespace(json=True, all=False, problems=False))
    data = json.loads(capsys.readouterr().out)

    assert [cell["name"] for cell in data] == ["listed"]
    assert data[0]["discoverable"] is True


def test_status_problems_json(monkeypatch, tmp_path, capsys):
    from flex import cli

    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "path": str(cell_path),
        "cell_type": "docpac",
        "lifecycle": "refresh",
        "refresh_interval": 1800,
        "refresh_status": None,
        "last_refresh_at": None,
        "active": 1,
        "unlisted": 0,
    }])

    cli.cmd_status(argparse.Namespace(json=True, all=False, problems=True))
    data = json.loads(capsys.readouterr().out)

    assert data[0]["cell"] == "demo"
    assert data[0]["status"] == "never-run"
    assert data[0]["severity"] == "warning"


def test_health_json_degrades_when_watch_worker_dead(monkeypatch, tmp_path, capsys):
    from flex import cli

    cell_path = tmp_path / "watch.db"
    cell_path.write_bytes(b"")
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "codex",
        "path": str(cell_path),
        "cell_type": "codex",
        "lifecycle": "watch",
        "watch_path": str(tmp_path / "sessions"),
        "watch_pattern": "**/rollout-*.jsonl",
        "refresh_status": "ok",
        "last_refresh_at": None,
        "active": 1,
        "unlisted": 0,
    }])
    monkeypatch.setattr("flex.health.local_worker_state", lambda: {
        "known": True,
        "active": False,
        "state": "inactive",
        "manager": "systemd",
        "service": "flex-worker.service",
        "next": "systemctl --user restart flex-worker.service",
    })

    cli.cmd_health(argparse.Namespace(json=True, all=False))
    data = json.loads(capsys.readouterr().out)

    assert data["status"] == "degraded"
    assert data["refresh"]["status"] == "ok"
    assert data["watch"]["status"] == "degraded"
    assert data["watch"]["counts"] == {"worker-dead": 1}
    assert data["problems"][0]["problem"] == "worker-dead"
    assert data["problems"][0]["affected"] == ["codex"]


def test_health_text_prints_watch_problem(monkeypatch, tmp_path, capsys):
    from flex import cli

    cell_path = tmp_path / "watch.db"
    cell_path.write_bytes(b"")
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "codex",
        "path": str(cell_path),
        "cell_type": "codex",
        "lifecycle": "watch",
        "watch_path": str(tmp_path / "sessions"),
        "watch_pattern": "**/rollout-*.jsonl",
        "refresh_status": "ok",
        "last_refresh_at": None,
        "active": 1,
        "unlisted": 0,
    }])
    monkeypatch.setattr("flex.health.local_worker_state", lambda: {
        "known": True,
        "active": False,
        "state": "inactive",
        "manager": "systemd",
        "service": "flex-worker.service",
        "next": "systemctl --user restart flex-worker.service",
    })

    cli.cmd_health(argparse.Namespace(json=False, all=False))

    out = capsys.readouterr().out
    assert "status: degraded" in out
    assert "codex" in out
    assert "worker-dead" in out


def test_status_problems_text_prints_watch_problem(monkeypatch, tmp_path, capsys):
    from flex import cli

    cell_path = tmp_path / "watch.db"
    cell_path.write_bytes(b"")
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "codex",
        "path": str(cell_path),
        "cell_type": "codex",
        "lifecycle": "watch",
        "watch_path": str(tmp_path / "sessions"),
        "watch_pattern": "**/rollout-*.jsonl",
        "refresh_status": "ok",
        "last_refresh_at": None,
        "active": 1,
        "unlisted": 0,
    }])
    monkeypatch.setattr("flex.health.local_worker_state", lambda: {
        "known": True,
        "active": False,
        "state": "inactive",
        "manager": "systemd",
        "service": "flex-worker.service",
        "next": "systemctl --user restart flex-worker.service",
    })

    cli.cmd_status(argparse.Namespace(json=False, all=False, problems=True))

    out = capsys.readouterr().out
    assert "codex" in out
    assert "worker-dead" in out


def test_systemd_units_split_local_worker_from_refresh_scheduler(monkeypatch, tmp_path):
    from flex import cli

    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout=b"", stderr=b"")

    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(cli, "SYSTEMD_DIR", tmp_path)
    monkeypatch.setattr(cli.subprocess, "run", fake_run)

    assert cli._install_systemd() is True

    worker = (tmp_path / "flex-worker.service").read_text()
    refresh_service = (tmp_path / "flex-refresh.service").read_text()
    refresh_timer = (tmp_path / "flex-refresh.timer").read_text()

    assert "ExecStart=" in worker
    assert "flex.daemon --no-refresh --no-background" in worker
    assert "flex.refresh" not in worker
    assert "Environment=FLEX_EMBED_SERVICE_ONLY=1" in worker
    assert "MemoryHigh=" in worker and "MemoryMax=" in worker
    assert "MemoryMax=24G" not in worker
    assert "Type=oneshot" in refresh_service
    assert "flex.refresh --due" in refresh_service
    assert "Environment=FLEX_EMBED_SERVICE_ONLY=1" in refresh_service
    assert "OnActiveSec=30min" in refresh_timer
    assert "OnUnitActiveSec=30min" in refresh_timer
    assert ["systemctl", "--user", "enable", "--now", "flex-worker", "flex-mcp", "flex-refresh.timer"] in calls
    # A start that was asked for does not count towards systemd's limit on a service that keeps crashing.
    assert calls.index(["systemctl", "--user", "reset-failed", "flex-worker", "flex-mcp"]) < calls.index(
        ["systemctl", "--user", "enable", "--now", "flex-worker", "flex-mcp", "flex-refresh.timer"])


def test_launchd_units_split_local_worker_from_refresh_scheduler(monkeypatch, tmp_path):
    from flex import cli

    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        if cmd[:2] == ["launchctl", "print"]:
            return subprocess.CompletedProcess(cmd, 1, stdout=b"", stderr=b"")
        return subprocess.CompletedProcess(cmd, 0, stdout=b"", stderr=b"")

    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(cli, "LAUNCHD_DIR", tmp_path)
    monkeypatch.setattr(cli.os, "getuid", lambda: 501)
    monkeypatch.setattr(cli.subprocess, "run", fake_run)

    assert cli._install_launchd() is True

    worker = (tmp_path / "dev.getflex.worker.plist").read_text()
    refresh = (tmp_path / "dev.getflex.refresh.plist").read_text()

    assert "<string>flex.daemon</string>" in worker
    assert "<string>--no-refresh</string>" in worker
    assert "<string>--no-background</string>" in worker
    assert "<key>FLEX_EMBED_SERVICE_ONLY</key>" in worker
    assert "<string>flex.refresh</string>" in refresh
    assert "<string>--due</string>" in refresh
    assert "<key>FLEX_EMBED_SERVICE_ONLY</key>" in refresh
    assert "<key>StartInterval</key>" in refresh
    assert "<integer>1800</integer>" in refresh
    assert "<key>RunAtLoad</key>\n    <false/>" in refresh
    assert any("dev.getflex.refresh.plist" in part for cmd in calls for part in cmd)


def test_direct_start_worker_is_local_only(monkeypatch, tmp_path):
    from flex import cli

    launches = []

    class FakeProc:
        pid = 12345

    def fake_popen(cmd, **kwargs):
        launches.append((cmd, kwargs))
        return FakeProc()

    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(cli, "FLEX_HOME", tmp_path)
    monkeypatch.setattr(cli, "_is_worker_alive", lambda: False)
    monkeypatch.setattr(cli, "_is_port_open", lambda _port: True)
    monkeypatch.setattr(cli.subprocess, "Popen", fake_popen)

    cli._start_services_direct()

    assert launches[0][0] == [
        sys.executable, "-P", "-m", "flex.daemon", "--no-refresh", "--no-background",
    ]
    assert launches[0][1]["env"]["MALLOC_ARENA_MAX"] == "2"


def test_sync_does_not_overwrite_custom_systemd_worker_when_refresh_timer_missing(
    monkeypatch, tmp_path
):
    from flex import cli

    (tmp_path / "flex-worker.service").write_text(
        "[Service]\nExecStart=/opt/custom/flex-worker\n"
    )
    restarted = []

    def fake_run(cmd, **kwargs):
        if cmd[:3] == ["systemctl", "--user", "restart"]:
            restarted.append(cmd[-1])
        return subprocess.CompletedProcess(cmd, 0, stdout=b"", stderr=b"")

    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(cli, "SYSTEMD_DIR", tmp_path)
    monkeypatch.setattr(cli, "_install_systemd", lambda: (_ for _ in ()).throw(AssertionError("install called")))
    monkeypatch.setattr(cli.subprocess, "run", fake_run)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "path": str(tmp_path / "cell.db"),
        "cell_type": "docpac",
    }])
    monkeypatch.setattr("flex.registry.resolve_cell", lambda _name: tmp_path / "cell.db")
    monkeypatch.setattr("flex.manage.install_presets.install_cell", lambda _name: None)

    db = sqlite3.connect(tmp_path / "cell.db")
    db.execute("CREATE TABLE _raw_chunks (id TEXT)")
    db.execute("CREATE TABLE _raw_content (hash TEXT, content TEXT)")
    db.commit()
    db.close()

    monkeypatch.setattr("flex.views.regenerate_views", lambda _conn: None)
    monkeypatch.setattr("flex.views.install_views", lambda _conn, _dir: None)
    monkeypatch.setattr(cli, "_find_view_dirs", lambda *_args: [])
    monkeypatch.setattr(cli, "_check_fts", lambda *_args: None)
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli.time, "sleep", lambda _seconds: None)

    cli.cmd_sync(argparse.Namespace(cell=None, full=False))

    assert (tmp_path / "flex-worker.service").read_text() == "[Service]\nExecStart=/opt/custom/flex-worker\n"
    assert "flex-worker" in restarted
    assert "flex-mcp" in restarted


def test_sync_does_not_create_a_static_instruction_mirror(monkeypatch, tmp_path):
    from flex import cli, registry

    flex_home = tmp_path / ".flex"
    monkeypatch.setattr(registry, "FLEX_HOME", flex_home)
    monkeypatch.setattr(registry, "CELLS_DIR", flex_home / "cells")
    monkeypatch.setattr(registry, "REGISTRY_DB", flex_home / "registry.db")

    cli.cmd_sync(argparse.Namespace(cell="instructions", full=False))

    assert not (flex_home / "cells" / "instructions.db").exists()


def test_sync_full_rebuild_failure_resumes_services_and_exits_nonzero(
    monkeypatch, tmp_path, capsys
):
    """A failed exclusive rebuild is never reported as a successful sync."""
    from flex import cli

    events = []
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr("flex.cli._install_windows", lambda: True)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [])
    monkeypatch.setattr(cli, "CLAUDE_JSON", tmp_path / "claude.json")
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: events.append("wire"))
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "_quiesce_services_for_exclusive_work", lambda: events.append("pause") or {
        "stopped": ["flex-worker"], "direct": False,
    })
    monkeypatch.setattr(
        cli, "_resume_services_after_exclusive_work",
        lambda _receipt: events.append("resume"),
    )
    monkeypatch.setattr(
        cli.subprocess, "run",
        lambda *_args, **_kwargs: events.append("rebuild") or subprocess.CompletedProcess(
            _args[0], 1, "", "synthetic rebuild failure"
        ),
    )

    with pytest.raises(SystemExit) as exc:
        cli.cmd_sync(argparse.Namespace(cell=None, full=True))

    assert exc.value.code == 1
    assert events == ["wire", "pause", "rebuild", "resume"]
    out = capsys.readouterr().out
    assert "FAILED (exit 1)" in out
    assert "Sync complete." not in out
    assert "Sync failed (1 phase error(s))" in out


def test_sync_full_success_restores_services_and_reports_completion(
    monkeypatch, tmp_path, capsys
):
    """The truthful failure receipt must not turn a successful rebuild into failure."""
    from flex import cli

    events = []
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr("flex.cli._install_windows", lambda: True)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [])
    monkeypatch.setattr(cli, "CLAUDE_JSON", tmp_path / "claude.json")
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: events.append("wire"))
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "_quiesce_services_for_exclusive_work", lambda: events.append("pause") or {
        "stopped": ["flex-worker"], "direct": False,
    })
    monkeypatch.setattr(
        cli, "_resume_services_after_exclusive_work",
        lambda _receipt: events.append("resume"),
    )
    monkeypatch.setattr(
        cli.subprocess, "run",
        lambda *_args, **_kwargs: events.append("rebuild") or subprocess.CompletedProcess(
            _args[0], 0, "rebuilt", ""
        ),
    )

    cli.cmd_sync(argparse.Namespace(cell=None, full=True))

    assert events == ["wire", "pause", "rebuild", "resume"]
    out = capsys.readouterr().out
    assert "Sync complete." in out
    assert "Sync failed" not in out


def test_sync_full_timeout_resumes_services_and_exits_nonzero(
    monkeypatch, tmp_path, capsys
):
    """Timeout follows the same exclusive-work cleanup and failure contract."""
    from flex import cli

    events = []
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr("flex.cli._install_windows", lambda: True)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [])
    monkeypatch.setattr(cli, "CLAUDE_JSON", tmp_path / "claude.json")
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: None)
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "_quiesce_services_for_exclusive_work", lambda: events.append("pause") or {
        "stopped": ["flex-worker"], "direct": False,
    })
    monkeypatch.setattr(
        cli, "_resume_services_after_exclusive_work",
        lambda _receipt: events.append("resume"),
    )

    def timeout(*_args, **_kwargs):
        events.append("rebuild")
        raise subprocess.TimeoutExpired("rebuild_all", 600)

    monkeypatch.setattr(cli.subprocess, "run", timeout)

    with pytest.raises(SystemExit) as exc:
        cli.cmd_sync(argparse.Namespace(cell=None, full=True))

    assert exc.value.code == 1
    assert events == ["pause", "rebuild", "resume"]
    out = capsys.readouterr().out
    assert "TIMEOUT (>600s)" in out
    assert "Sync complete." not in out


def test_sync_full_restore_failure_exits_nonzero(monkeypatch, tmp_path, capsys):
    """A failed restoration cannot leave a successful terminal receipt behind."""
    from flex import cli

    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr("flex.cli._install_windows", lambda: True)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [])
    monkeypatch.setattr(cli, "CLAUDE_JSON", tmp_path / "claude.json")
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: None)
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "_quiesce_services_for_exclusive_work", lambda: {
        "stopped": ["flex-worker"], "direct": False,
    })
    monkeypatch.setattr(
        cli,
        "_resume_services_after_exclusive_work",
        lambda _receipt: (_ for _ in ()).throw(RuntimeError("worker did not restart")),
    )
    monkeypatch.setattr(
        cli.subprocess,
        "run",
        lambda *_args, **_kwargs: subprocess.CompletedProcess(_args[0], 0, "rebuilt", ""),
    )

    with pytest.raises(SystemExit) as exc:
        cli.cmd_sync(argparse.Namespace(cell=None, full=True))

    assert exc.value.code == 1
    out = capsys.readouterr().out
    assert "done in" in out
    assert "services were not restored: worker did not restart" in out
    assert "Sync complete." not in out


def test_sync_phase_failure_runs_later_phases_and_exits_nonzero(
    monkeypatch, tmp_path, capsys
):
    """Sync stays best-effort while its process result reports partial failure."""
    from flex import cli

    cell_path = tmp_path / "cell.db"
    sqlite3.connect(cell_path).close()
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr("flex.cli._install_windows", lambda: True)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo", "path": str(cell_path), "cell_type": "docpac",
    }])
    monkeypatch.setattr("flex.registry.resolve_cell", lambda _name: cell_path)
    monkeypatch.setattr(
        "flex.manage.install_presets.ensure_cell_presets",
        lambda *_args: (_ for _ in ()).throw(sqlite3.OperationalError("preset failure")),
    )
    monkeypatch.setattr(cli, "_find_view_dirs", lambda *_args: [])
    monkeypatch.setattr(cli, "_check_fts", lambda *_args: None)
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "CLAUDE_JSON", tmp_path / "claude.json")
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: None)

    with pytest.raises(SystemExit) as exc:
        cli.cmd_sync(argparse.Namespace(cell=None, full=False))

    assert exc.value.code == 1
    out = capsys.readouterr().out
    assert "demo: FAILED (preset failure)" in out
    assert "[4/5] MCP wiring" in out
    assert "Sync complete." not in out
    assert "query catalogs: demo: preset failure" in out


# ─────────────────────────────────────────────────────────────────────────
# _kill_pid_services step-2 fallback must be SCOPED to this FLEX_HOME.
# A bare `pkill -f flex.daemon` kills
# every flex.daemon on the computer. A `flex init` under an isolated FLEX_HOME must
# NOT kill a daemon belonging to a different FLEX_HOME.
# ─────────────────────────────────────────────────────────────────────────

@pytest.mark.skipif(not __import__("os").path.isdir("/proc"),
                    reason="scoped-kill integration test uses /proc (Linux/WSL)")
class TestKillPidServicesScoping:
    def _spawn_fake_daemon(self, flex_home):
        """A harmless long sleeper whose argv contains 'flex.daemon' (so pgrep
        -f matches) and whose environ carries FLEX_HOME=<flex_home>."""
        import os
        env = {**os.environ, "FLEX_HOME": str(flex_home)}
        # argv tail 'flex.daemon' makes `pgrep -f flex.daemon` match this PID.
        return subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)", "flex.daemon"],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

    def _alive(self, proc):
        import time
        for _ in range(20):  # up to ~2s for a SIGTERM to land
            if proc.poll() is not None:
                return False
            time.sleep(0.1)
        return True

    def test_other_home_daemon_survives(self, monkeypatch, tmp_path):
        from flex import cli
        import os

        ours = tmp_path / "ours"; ours.mkdir()
        other = tmp_path / "other"; other.mkdir()

        monkeypatch.setattr(cli, "FLEX_HOME", ours)
        monkeypatch.setattr(cli, "_is_port_open", lambda port: False)  # skip the 5s wait

        victim = self._spawn_fake_daemon(other)
        try:
            cli._kill_pid_services()
            # A bare `pkill -f flex.daemon` would kill this too.
            assert self._alive(victim), "a daemon from a DIFFERENT FLEX_HOME was killed"
        finally:
            victim.kill(); victim.wait()

    def test_same_home_orphan_is_reaped(self, monkeypatch, tmp_path):
        from flex import cli

        ours = tmp_path / "ours"; ours.mkdir()
        monkeypatch.setattr(cli, "FLEX_HOME", ours)
        monkeypatch.setattr(cli, "_is_port_open", lambda port: False)

        orphan = self._spawn_fake_daemon(ours)  # no PID file → only step-2 can catch it
        try:
            cli._kill_pid_services()
            assert not self._alive(orphan), "an orphan from OUR FLEX_HOME was not reaped"
        finally:
            if orphan.poll() is None:
                orphan.kill(); orphan.wait()


def test_a_script_in_the_folder_a_service_starts_in_is_not_loaded(tmp_path):
    """systemd starts flex in the home folder, where people keep a json.py or a queue.py of their own."""
    import subprocess

    from flex import cli

    for name in ("json", "queue", "calendar", "mcp", "logging"):
        (tmp_path / f"{name}.py").write_text("raise SystemExit('the wrong file was loaded')\n")
    env = {**os.environ, "PYTHONPATH": str(Path(cli.__file__).parents[1]), "HOME": str(tmp_path), "FLEX_HOME": str(tmp_path / ".flex")}
    for words in (cli.WORKER_DAEMON_ARGS[:3], cli.REFRESH_DAEMON_ARGS[:3], ["-P", "-m", "flex.serve"], ["-P", "-m", "flex.setup_steps"]):
        done = subprocess.run([sys.executable, *words, "--help"], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=120)
        assert done.returncode == 0, (words, done.stderr[-400:])


def test_nothing_of_flex_starts_python_from_the_current_folder():
    """Every service entry and every child process: python -P -m, and never python -m."""
    from flex import cli

    root = Path(cli.__file__).parent
    for file in root.rglob("*.py"):
        text = file.read_text(encoding="utf-8")
        assert not re.search(r"sys\.executable, ['\"]-m|python, \"-m|\{python\} -m|<string>\{python\}</string>\s*<string>-m", text), file
    assert "-P -X utf8 -m" in (root / "windows_tasks.py").read_text()
    for name in ("install.sh", "install.ps1"):
        assert re.search(r"python -P [^\n]*-m flex\.setup_steps", (root.parent / name).read_text(encoding="utf-8")), name


@pytest.mark.parametrize("typed, words", [
    ("why is there no server", '"why" "is" "there" "no" "server"'),
    ("what's the plan?", '"what\'\'s" "the" "plan"'),
    ("select the best lamp", '"select" "the" "best" "lamp"'),
    ("SELECT 1", None), ("select id from messages", None), ("  -- note\nWITH a AS (SELECT 1) SELECT * FROM a", None),
    ("@orient", None), ("PRAGMA table_info('x')", None), ("keyword('a')", None), ("", None), ("???", None),
])
def test_plain_words_are_told_from_sql(typed, words):
    from flex import cli

    said = cli._plain_words(typed)
    assert (words in said if words else said is None), said


@pytest.mark.parametrize("answer, code", [('{"error": "no such table"}', 1), ('[{"error": "a column of that name"}]', 0), ("[]", 0), ("not json", 0)])
def test_a_search_that_failed_does_not_end_with_0(monkeypatch, capsys, answer, code):
    from flex import cli

    monkeypatch.setattr("flex.mcp_server._execute_cell_query", lambda *a, **k: answer)
    ended = 0
    try:
        cli.cmd_search(argparse.Namespace(cell="demo", query="SELECT 1", json=False))
    except SystemExit as stop:
        ended = stop.code
    assert ended == code and answer in capsys.readouterr().out


def test_an_interrupted_command_is_named_whole(monkeypatch, capsys):
    from flex import cli

    monkeypatch.setattr(sys, "argv", ["flex", "init", "--module", "codex"])
    monkeypatch.setattr(cli, "cmd_init", lambda args: (_ for _ in ()).throw(KeyboardInterrupt))
    with pytest.raises(SystemExit):
        cli.main()
    assert "flex init --module codex" in capsys.readouterr().out


def test_health_says_when_the_server_does_not_answer(monkeypatch, capsys):
    import http.server
    import threading

    from flex import cli, health

    monkeypatch.setattr("flex.registry.list_cells", lambda: [])
    monkeypatch.setattr("flex.health.local_worker_state", lambda: {"known": True, "active": True, "state": "active", "service": "w", "next": ""})

    class Answers(http.server.BaseHTTPRequestHandler):
        code = 200

        def do_GET(self):
            self.send_response(self.code)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Answers)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port, real = server.server_port, health.server_state
    try:
        assert real(port) == {"answers": True}
        Answers.code = 500
        assert not real(port)["answers"]
    finally:
        server.shutdown()
        server.server_close()
    monkeypatch.setattr(health, "server_state", lambda: real(port))
    cli.cmd_health(argparse.Namespace(json=False, all=False))
    said = capsys.readouterr().out
    assert "status: degraded" in said and "does not answer" in said
