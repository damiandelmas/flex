"""Whoever asks the flex tool shows a key that only its owner can read, once there is one."""
import json
import os
import sys

import pytest
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from flex import cli, registry, tool_key
from flex.serve import OnlyThisMachine


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setattr(registry, "FLEX_HOME", tmp_path / ".flex")
    monkeypatch.setattr(cli, "CLAUDE_JSON", tmp_path / ".claude.json")
    return tmp_path


@pytest.fixture
def tool(home):
    app = Starlette(routes=[Route(path, lambda request: PlainTextResponse("yes")) for path in ("/mcp/", "/query", "/health", "/internal/embed")])
    app.add_middleware(OnlyThisMachine)
    return TestClient(app, base_url="http://127.0.0.1:7134")


def test_without_a_key_it_answers_as_before(tool):
    assert tool.get("/mcp/").text == "yes"


def test_with_a_key_only_who_shows_it_is_answered(tool, home):
    key = tool_key.make()
    assert tool_key.make() == key and len(key) > 40
    if sys.platform != "win32":
        assert oct(os.stat(tool_key.path()).st_mode & 0o777) == "0o600"
    for path in ("/mcp/", "/query"):
        assert tool.get(path).status_code == 403
        for wrong in ("Bearer ", "Bearer x", key, f"Bearer {key}x", "Bearer é"):
            assert tool.get(path, headers={"Authorization": wrong.encode()}).status_code == 403
        assert tool.get(path, headers=tool_key.headers()).text == "yes"
    assert tool.get("/health").text == tool.get("/internal/embed").text == "yes"


def test_claude_code_is_given_the_key(home):
    tool_key.make()
    (home / ".claude.json").write_text(json.dumps({"kept": 1, "mcpServers": {"flex": {"type": "http", "url": "http://localhost:7134/mcp/"}}}))
    assert cli._patch_claude_json()
    written = json.loads((home / ".claude.json").read_text())
    assert written["kept"] == 1 and written["mcpServers"]["flex"]["headers"] == tool_key.headers()
    assert not cli._patch_claude_json()


def test_a_file_of_claude_codes_that_cannot_be_read_is_left_alone(home):
    (home / ".claude.json").write_text('{"half": ')
    with pytest.raises(RuntimeError, match="left as it is"):
        cli._patch_claude_json()
    assert [p.name for p in home.iterdir() if p.name.startswith(".claude")] == [".claude.json"]
    assert (home / ".claude.json").read_text() == '{"half": '


def test_a_copy_of_a_file_is_kept_only_when_asked(home, tmp_path, monkeypatch):
    from flex import settings
    from flex.modules.soma.lib.identity.content_identity import ContentIdentity
    monkeypatch.setattr(registry, "REGISTRY_DB", tmp_path / ".flex" / "registry.db")
    monkeypatch.setattr(registry, "CELLS_DIR", tmp_path / ".flex" / "cells")
    store = ContentIdentity(tmp_path / "store")
    asked = []
    monkeypatch.setattr(settings, "get", lambda name, *a, **k: asked.append(name) or False)
    first = store.store(b"PASSWORD=1")
    assert asked == ["keep_copies"] and not store.retrieve(first) and not list((tmp_path / "store").rglob("*.gz"))
    monkeypatch.setattr(settings, "get", lambda name, *a, **k: True)
    assert store.store(b"PASSWORD=1") == first and store.retrieve(first) == b"PASSWORD=1"
    assert settings.NAMES["keep_copies"].default is False


def test_keys_and_passwords_are_not_indexed_from_a_folder():
    from flex.skip import DEFAULT, skipped
    for name in (".env", "app/.env.local", "prod.env", "server.pem", ".ssh/config", "deploy/id_ed25519"):
        assert skipped(name, DEFAULT["everywhere"]), name
    assert not skipped("docs/environment.md", DEFAULT["everywhere"]) and not skipped("src/keyboard.py", DEFAULT["everywhere"])


@pytest.mark.skipif(sys.platform == "win32", reason="links and modes are a Unix matter")
def test_claude_codes_file_stays_a_link_and_is_its_owners_alone(home):
    kept = home / "dotfiles" / "claude.json"
    kept.parent.mkdir()
    kept.write_text("{}")
    kept.chmod(0o644)
    (home / ".claude.json").symlink_to(kept)
    tool_key.make()
    cli._patch_claude_json()
    assert (home / ".claude.json").is_symlink() and "flex" in json.loads(kept.read_text())["mcpServers"]
    assert oct(kept.stat().st_mode & 0o777) == "0o600" and sorted(p.name for p in kept.parent.iterdir()) == ["claude.json"]
