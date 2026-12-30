"""flex health says when an installed module is not the code its source now holds."""
import json
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from flex import cli
from flex.health import module_problems


@pytest.fixture
def installed(tmp_path, monkeypatch):
    repo, home = tmp_path / "repo", tmp_path / "home"
    source = repo / "modules" / "thing"
    source.mkdir(parents=True)
    (source / "install.py").write_text("")

    def git(*args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "core.hooksPath=/dev/null", *args],
                       cwd=repo, check=True, capture_output=True)

    def commit():
        git("add", "-A")
        git("commit", "-qm", "x")

    git("init", "-q")
    commit()
    monkeypatch.setenv("FLEX_HOME", str(home))
    home.mkdir()
    cli.cmd_module_install(SimpleNamespace(path=str(source), name=None, force=False, editable=False, copy=False))
    return SimpleNamespace(repo=repo, source=source, home=home, commit=commit)


def said():
    return {p["module"]: p["reason"] for p in module_problems()}


def test_a_copy_that_is_its_source_is_not_mentioned(installed):
    assert said() == {}


def test_a_commit_elsewhere_in_the_repository_is_not_the_modules(installed):
    (installed.repo / "other.txt").write_text("x")
    installed.commit()
    assert said() == {}


def test_a_commit_to_the_source_is_told(installed):
    (installed.source / "new.py").write_text("")
    assert "uncommitted" in said()["thing"]
    installed.commit()
    assert said()["thing"].startswith("1 commit behind")


def test_a_source_that_is_gone_is_told(installed):
    shutil.rmtree(installed.source)
    assert "gone" in said()["thing"]


def test_a_copy_from_an_unknown_commit_is_told(installed):
    note = installed.home / "modules" / "thing" / ".flex-module.json"
    note.write_text(json.dumps({**json.loads(note.read_text()), "git_head": "0" * 40}))
    assert "not found" in said()["thing"]
