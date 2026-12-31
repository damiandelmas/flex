"""The steps beneath the setup skill. No test here reaches a service or a folder of this computer."""

import json
import sqlite3
import sys
from pathlib import Path

import pytest

from flex import setup_steps as steps


@pytest.fixture(autouse=True)
def stranger(tmp_path, monkeypatch):
    """An empty home, no other flex on the path, and nothing that could stop or start a service."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / ".flex"))
    monkeypatch.setenv("PATH", "/nowhere")
    monkeypatch.setattr(steps, "_stop_services", lambda remove: pytest.fail("a service would have been stopped"))
    return tmp_path


def answer(capsys, *words):
    code = steps.main(list(words))
    said = json.loads(capsys.readouterr().out)
    assert (code == 0) is said["ok"]
    return said


def an_older_flex(home, version=None):
    folder = home / ".flex"
    folder.mkdir()
    with sqlite3.connect(folder / "registry.db") as db:
        db.execute("CREATE TABLE cells(name TEXT)")
        db.execute("INSERT INTO cells VALUES ('claude_code')")
    return folder


def a_command(home, python):
    folder = home / ".local" / "bin"
    folder.mkdir(parents=True)
    (folder / "flex").write_text(f"#!{python}\nfrom flex.cli import main\n")


@pytest.mark.parametrize("words", [("aside", "--yes"), ("pause",), ("resume",), ("fetch",), ("start",), ("keep", "--yes")])
def test_a_flex_that_runs_from_its_own_code_is_left_alone(stranger, capsys, words):
    # This Python runs flex from a checkout, or from an install that is not told apart from one.
    folder = an_older_flex(stranger)
    a_command(stranger, "/gone/python")
    before = sorted(p.name for p in stranger.rglob("*"))
    said = answer(capsys, *words)
    assert not said["ok"] and "Nothing was stopped or changed" in said["why"]
    assert folder.is_dir() and sorted(p.name for p in stranger.rglob("*")) == before


@pytest.mark.skipif(sys.platform == "win32", reason="the stand-in is a shell script")
@pytest.mark.parametrize("sign, own", [("git", True), ("editable", True), ("neither", False)])
def test_the_two_signs_of_own_code(stranger, sign, own):
    tree = stranger / "tree"
    (tree / "flex").mkdir(parents=True)
    (tree / "flex" / "__init__.py").touch()
    held = tree / "getflex-1.2.dist-info"
    held.mkdir()
    (held / "METADATA").write_text("Metadata-Version: 2.1\nName: getflex\nVersion: 1.2\n")
    if sign == "git":
        (tree / ".git").mkdir()
    if sign == "editable":
        (held / "direct_url.json").write_text('{"url": "file:///x", "dir_info": {"editable": true}}')
    python = stranger / "python"        # a Python that has only this tree
    python.write_text(f'#!/bin/sh\nshift\nPYTHONPATH={tree} exec {sys.executable} -S -P "$@"\n')
    python.chmod(0o755)
    a_command(stranger, python)
    found = steps.installs()
    assert [(i["version"], i["own_code"]) for i in found] == [("1.2", own)]
    assert bool(steps._own_code()) is own


def test_gnu_flex_is_not_ours(stranger):
    folder = stranger / ".local" / "bin"
    folder.mkdir(parents=True)
    (folder / "flex").write_bytes(b"\x7fELF a lexer")
    assert steps.installs() == []


def test_a_unit_names_its_python():
    assert steps._python_of_entry("[Service]\nExecStart=%h/x/bin/python -m flex.daemon\n") == str(Path.home() / "x/bin/python")
    assert steps._python_of_entry('ExecStart="/a b/python3" "-m"'.replace("a b", "ab")) == "/ab/python3"
    assert steps._python_of_entry("<key>ProgramArguments</key>\n<array>\n<string>/v/python</string>") == "/v/python"


def test_an_older_flex_is_named_and_waits_for_a_yes(stranger, capsys):
    folder = an_older_flex(stranger)
    said = answer(capsys, "aside")
    assert said["would_rename"] == str(folder) and said["databases"] == ["claude_code"] and folder.is_dir()
    assert not answer(capsys, "fetch")["ok"] and not answer(capsys, "start")["ok"]


def test_setting_aside_changes_no_file_and_writes_over_nothing(stranger, capsys, monkeypatch):
    monkeypatch.setattr(steps, "_stop_services", lambda remove: [])
    folder = an_older_flex(stranger)
    (stranger / ".flex-before-this").mkdir()
    held = (folder / "registry.db").read_bytes()
    said = answer(capsys, "aside", "--yes")
    assert said["folder"] == str(stranger / ".flex-before-this-2") and not folder.exists()
    assert (Path(said["folder"]) / "registry.db").read_bytes() == held


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="reads /proc")
def test_a_folder_in_use_stays_and_the_older_flex_goes_on(stranger, capsys, monkeypatch):
    calls = []
    monkeypatch.setattr(steps, "_stop_services", lambda remove: calls.append(remove) or [])
    monkeypatch.setattr(steps, "_start_again", lambda entries: calls.append("again"))
    monkeypatch.setattr(steps, "_users_of", lambda folder: ["7 an agent"])
    monkeypatch.setattr(steps.time, "monotonic", iter(range(0, 10_000, 40)).__next__)
    folder = an_older_flex(stranger)
    said = answer(capsys, "aside", "--yes")
    assert "7 an agent" in said["why"] and folder.is_dir() and calls == [False, "again"]


def test_this_version_is_not_an_older_one(stranger):
    folder = an_older_flex(stranger)
    with sqlite3.connect(folder / "registry.db") as db:
        db.execute("CREATE TABLE settings(name TEXT)")
    assert steps.older() is None


def test_a_flex_whose_programs_are_gone_does_not_say_that_all_is_well(stranger, capsys, monkeypatch):
    """Installing again replaces the folder that they are in."""
    folder = an_older_flex(stranger)
    with sqlite3.connect(folder / "registry.db") as db:
        db.execute("CREATE TABLE settings(name TEXT)")
    monkeypatch.setattr(steps, "_fetched", lambda: False)
    said = answer(capsys, "status")
    assert not said["ok"] and "flex setup fetch" in said["why"]


def test_only_a_flex_that_is_set_up_is_paused(stranger, capsys, monkeypatch):
    asked = []
    monkeypatch.setattr(steps, "_stop_services", lambda remove: asked.append(remove) or ["flex-worker.service"])
    assert answer(capsys, "pause")["paused"] == [] and not asked
    with sqlite3.connect(an_older_flex(stranger) / "registry.db") as db:
        db.execute("CREATE TABLE settings(name TEXT)")
    assert answer(capsys, "pause")["paused"] == ["flex-worker.service"] and asked == [False]


@pytest.mark.parametrize("held, begun", [("claude_code", True), ("flex-code", False)])
def test_installing_again_reads_no_sessions_that_nobody_agreed_to(stranger, capsys, monkeypatch, held, begun):
    folder = stranger / ".flex"
    folder.mkdir()
    with sqlite3.connect(folder / "registry.db") as db:
        db.execute("CREATE TABLE settings(name TEXT)")
        db.execute("CREATE TABLE cells(name TEXT, active INTEGER)")
        db.execute("INSERT INTO cells VALUES (?, 1)", (held,))
    did = []
    monkeypatch.setattr(steps, "_fetched", lambda: True)
    monkeypatch.setattr(steps, "start", lambda: did.append("start") or {})
    from flex import cli, setup_search
    monkeypatch.setattr(cli, "_install_systemd", lambda: did.append("again") or True)
    monkeypatch.setattr(setup_search, "install", lambda say: True)
    monkeypatch.setattr(steps, "services", lambda: {"worker": True})
    answer(capsys, "resume")
    assert did == (["start"] if begun else ["again"])


def test_looking_changes_nothing(stranger, capsys):
    projects = stranger / ".claude" / "projects" / "p"
    projects.mkdir(parents=True)
    said = answer(capsys, "look")
    assert said["next"] == "fetch" or said["next"].startswith("install git") or said["next"].startswith("stop: flex has no parts")
    assert sorted(p.name for p in stranger.rglob("*")) == [".claude", "p", "projects"]


def test_what_only_the_older_folder_has_is_counted(stranger):
    old = stranger / ".flex-before-0.56.1"
    (old / "cells").mkdir(parents=True)
    with sqlite3.connect(old / "registry.db") as db:
        db.execute("CREATE TABLE cells(name TEXT, path TEXT)")
        db.execute("INSERT INTO cells VALUES ('claude_code', ?)", (str(stranger / ".flex/cells/8f.db"),))
    with sqlite3.connect(old / "cells" / "8f.db") as db:
        db.execute("CREATE TABLE _raw_sources(source_id TEXT)")
        db.executemany("INSERT INTO _raw_sources VALUES (?)", [("one",), ("two",)])
    before = sorted(old.rglob("*"))
    assert steps._only_in_older() == {"folder": str(old), "sessions_only_there": 2}
    assert sorted(old.rglob("*")) == before


def test_the_answer_to_the_prompt_question_is_a_setting(stranger, monkeypatch):
    from flex import registry, settings
    monkeypatch.setattr(registry, "FLEX_HOME", stranger / ".flex")
    monkeypatch.setattr(registry, "REGISTRY_DB", stranger / ".flex" / "registry.db")
    settings.put("prompt_history", False)
    assert settings.get("prompt_history", path=registry.REGISTRY_DB) is False


def test_whatever_goes_wrong_is_one_answer(capsys, monkeypatch):
    def breaks():
        print("a library speaks")
        raise ValueError("odd")
    monkeypatch.setitem(steps.STEPS, "look", breaks)
    assert answer(capsys, "look") == {"step": "look", "ok": False, "why": "ValueError: odd"}


@pytest.mark.parametrize("system, path, tools, there", [
    ("darwin", "/usr/bin/git", 0, True), ("darwin", "/usr/bin/git", 2, False), ("darwin", "/opt/homebrew/bin/git", 2, True),
    ("darwin", None, 0, False), ("linux", "/usr/bin/git", 2, True)])
def test_a_macs_placeholder_is_no_git(monkeypatch, system, path, tools, there):
    asked = []
    monkeypatch.setattr(steps.sys, "platform", system)
    monkeypatch.setattr(steps.shutil, "which", lambda name: path if name == "git" else None)
    monkeypatch.setattr(steps.subprocess, "run", lambda line, **_k: asked.append(line) or steps.subprocess.CompletedProcess(line, tools))
    assert steps.has_git() is there
    assert all(line[0] == "xcode-select" for line in asked)     # git itself would open Apple's window
    assert steps.git_command() == "xcode-select --install" if system == "darwin" else "git" in steps.git_command()


@pytest.fixture
def set_up(stranger, monkeypatch):
    """What a finished setup leaves behind, with nothing that runs."""
    import shutil

    from flex import cli, setup_search
    from flex.onnx.fetch import MODEL_SUBDIR

    home = stranger / ".flex"
    for name in ("cells", "parts", f"models/{MODEL_SUBDIR}", "models/mine", "scip", "qdrant", "logs"):
        (home / name).mkdir(parents=True)
        (home / name / "file").write_text("x")
    with sqlite3.connect(home / "registry.db") as db:
        db.execute("CREATE TABLE settings(name TEXT)")
    monkeypatch.setattr(cli, "CLAUDE_DIR", stranger / ".claude")
    monkeypatch.setattr(cli, "CLAUDE_JSON", stranger / ".claude.json")
    monkeypatch.setattr(cli, "_kill_pid_services", lambda: None)
    monkeypatch.setattr(setup_search, "made_by_a_person", lambda: False)
    monkeypatch.setattr(steps, "_program", lambda: None)
    cli.CLAUDE_JSON.write_text(json.dumps({"mcpServers": {"flex": {"url": "http://localhost:7134/mcp/"}, "other": {"url": "x"}}, "projects": {"a": 1}}))
    for name in ("flex", "flex-ledger", "flex-code"):
        shutil.copytree(cli.PKG_ROOT / "ai" / "skills" / name, stranger / ".claude" / "skills" / name)
    (stranger / ".claude" / "skills" / "flex-code" / "SKILL.md").write_text("mine")
    (stranger / ".claude" / "skills" / "own").mkdir()
    monkeypatch.setattr(steps, "_stop_services", lambda remove: [])
    return stranger


def _files(folder):
    return {p.relative_to(folder).as_posix(): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def test_asking_what_removing_would_do_changes_nothing(set_up, capsys):
    before = _files(set_up)
    said = answer(capsys, "remove")
    assert said["would_remove"]["tool_in_claude_code"] and len(said["would_remove"]["skills"]) == 2
    assert _files(set_up) == before


def test_removing_takes_what_setup_added_and_leaves_the_history(set_up, capsys):
    said = answer(capsys, "remove", "--yes")
    left = _files(set_up)
    assert {n for n in left if n.startswith(".flex/")} == {".flex/cells/file", ".flex/logs/file", ".flex/models/mine/file", ".flex/registry.db"}
    assert json.loads(left[".claude.json"]) == {"mcpServers": {"other": {"url": "x"}}, "projects": {"a": 1}}
    assert left[".claude/skills/flex-code/SKILL.md"] == b"mine" and said["stays"]["skills_changed_by_you"]
    assert not (set_up / ".claude/skills/flex").exists() and (set_up / ".claude/skills/own").is_dir()
    assert answer(capsys, "remove", "--yes")["removed"]["folders"] == []         # a second time finds nothing and does no harm


def test_a_flex_whose_program_is_gone_can_still_be_taken_off(set_up, capsys, monkeypatch):
    """uv tool uninstall leaves the services, whose Python then answers nothing."""
    monkeypatch.setattr(steps, "installs", lambda: [{"python": "gone", "started_by": ["flex-mcp.service"], "flex": None, "own_code": None}])
    assert answer(capsys, "remove", "--yes")["ok"]


def test_removing_leaves_a_flex_that_runs_from_its_own_code(set_up, capsys, monkeypatch):
    monkeypatch.setattr(steps, "installs", lambda: [{"python": "p", "started_by": ["flex"], "flex": "/code/flex", "own_code": True}])
    monkeypatch.setattr(steps, "_stop_services", lambda remove: pytest.fail("a service would have been stopped"))
    before = _files(set_up)
    assert not answer(capsys, "remove", "--yes")["ok"]
    assert _files(set_up) == before
