"""Container/runtime-ownership contract for module installers."""
from __future__ import annotations

from pathlib import Path

import pytest

from flex import cli

pytestmark = pytest.mark.unit


def test_runtime_setup_defaults_to_native_owner(monkeypatch):
    monkeypatch.delenv("FLEX_RUNTIME_OWNER", raising=False)
    assert cli._runtime_setup_enabled() is True


@pytest.mark.parametrize("value", ["external", "EXTERNAL", " external "])
def test_external_runtime_owner_disables_machine_setup(monkeypatch, value):
    monkeypatch.setenv("FLEX_RUNTIME_OWNER", value)
    assert cli._runtime_setup_enabled() is False


def test_unknown_runtime_owner_preserves_native_behavior(monkeypatch):
    monkeypatch.setenv("FLEX_RUNTIME_OWNER", "something-else")
    assert cli._runtime_setup_enabled() is True


def test_external_init_does_not_stop_existing_runtime(monkeypatch):
    calls = []
    monkeypatch.setenv("FLEX_RUNTIME_OWNER", "external")
    monkeypatch.setattr(cli, "_kill_pid_services", lambda: calls.append("kill"))
    cli._quiesce_runtime_for_init("claude-code")
    assert calls == []


def test_native_init_still_quiesces_existing_runtime(monkeypatch):
    calls = []
    monkeypatch.delenv("FLEX_RUNTIME_OWNER", raising=False)
    monkeypatch.setattr(cli, "_kill_pid_services", lambda: calls.append("kill"))
    cli._quiesce_runtime_for_init("claude-code")
    assert calls == ["kill"]


def test_every_legacy_runtime_owner_honors_external_contract():
    root = Path(__file__).resolve().parents[1]
    owners = [
        "flex/modules/claude_code/install.py",
        "flex/modules/fs/install.py",
        "flex/modules/markdown/install.py",
    ]
    for relative in owners:
        source = (root / relative).read_text(encoding="utf-8")
        assert "_runtime_setup_enabled" in source, relative
        assert "externally managed" in source, relative


@pytest.mark.parametrize("module, flag", [("codex", "codex_dir"), ("pi", "pi_sessions_dir")])
@pytest.mark.parametrize("owner", ["external", None])
def test_a_coding_agents_setup_leaves_the_runtime_alone_when_told_to(monkeypatch, tmp_path, module, flag, owner):
    import importlib
    from argparse import Namespace

    from rich.console import Console

    from flex import registry, setup_search
    from flex.modules.claude_code.compile import worker

    home = tmp_path / ".flex"
    (home / "cells").mkdir(parents=True)
    for place in (registry, worker):
        for name, value in (("FLEX_HOME", home), ("CELLS_DIR", home / "cells"), ("REGISTRY_DB", home / "registry.db")):
            if hasattr(place, name):
                monkeypatch.setattr(place, name, value)
    monkeypatch.delenv("FLEX_RUNTIME_OWNER", raising=False)
    if owner:
        monkeypatch.setenv("FLEX_RUNTIME_OWNER", owner)
    touched = []
    monkeypatch.setattr(cli, "_install_claude_assets", lambda *_a: None)
    monkeypatch.setattr(setup_search, "install", lambda *_a: touched.append("qdrant"))
    for name in ("_install_systemd", "_install_launchd", "_install_windows", "_start_services_direct", "_patch_claude_json"):
        monkeypatch.setattr(cli, name, lambda name=name: touched.append(name) or True)
    monkeypatch.setattr(cli, "_verify_services", lambda: touched.append("verify") or (True, True))
    source = tmp_path / "sessions"
    source.mkdir()
    importlib.import_module(f"flex.modules.{module}.install").run(Namespace(name=f"try_{module}", **{flag: str(source)}), Console(quiet=True))
    assert registry.resolve_cell(f"try_{module}") is not None
    assert (touched == []) if owner else {"qdrant", "_install_systemd", "_patch_claude_json"} <= set(touched)
