"""A new Claude Code database gets the saved queries written for it, over the shared ones, and a person's own stay."""
import re
import sqlite3

import pytest

from flex.manage.install_presets import ensure_cell_presets, install_native_presets
from flex.modules.claude_code.compile import worker

QUERIES = worker._NATIVE_VIEW_DIR.with_name("native-presets")


@pytest.fixture
def new(tmp_path):
    conn = sqlite3.connect(tmp_path / "claude_code.db")
    conn.row_factory = sqlite3.Row
    worker._ensure_core_tables(conn)
    worker._ensure_content_tables(conn)
    ensure_cell_presets(conn, "claude-code")
    yield conn
    conn.close()


def held(conn):
    return {r["name"]: r["sql"] for r in conn.execute("SELECT name, sql FROM _presets")}


def test_ours_are_laid_over_the_shared_ones_and_brought_up_to_date(new, tmp_path):
    assert {"orient", "asked", "exchange", "full"} <= set(install_native_presets(new, QUERIES))
    assert all(held(new)[p.stem] == p.read_text() for p in QUERIES.glob("*.sql"))
    assert install_native_presets(new, QUERIES) == []
    later = tmp_path / "later"
    later.mkdir()
    (later / "asked.sql").write_text("-- @name: asked\n-- @description: Newer.\nSELECT 1;\n")
    assert install_native_presets(new, later) == ["asked"] and "Newer." in held(new)["asked"]


def test_a_persons_own_query_and_a_retired_one_stay(new):
    install_native_presets(new, QUERIES)
    new.execute("UPDATE _presets SET sql = 'SELECT 1 -- mine' WHERE name = 'orient'")
    new.execute("INSERT INTO _presets_retired(name, reason) VALUES ('digest', 'not wanted')")
    new.execute("DELETE FROM _presets WHERE name = 'digest'")
    install_native_presets(new, QUERIES)
    assert held(new)["orient"] == "SELECT 1 -- mine" and "digest" not in held(new)


def test_the_shared_views_are_never_laid_back_over_ours(new):
    from flex.views import install_views
    shared = worker._NATIVE_VIEW_DIR.with_name("views")
    worker.ensure_raw_entries(new)
    install_views(new, shared)
    assert worker.install_native_views(new, force=True)
    ours = {r[0]: r[1] for r in new.execute("SELECT name, sql FROM sqlite_master WHERE type = 'view'")}
    assert "end_time" in ours["sessions"]
    install_views(new, shared)      # as every daily pass does
    assert {r[0]: r[1] for r in new.execute("SELECT name, sql FROM sqlite_master WHERE type = 'view'")} == ours


def test_a_computers_own_view_goes_on_top(new, tmp_path, monkeypatch):
    from flex import registry
    monkeypatch.setattr(registry, "FLEX_HOME", tmp_path / "home")
    own = tmp_path / "home" / "views" / "claude_code"
    own.mkdir(parents=True)
    (own / "sessions.sql").write_text("-- @name: sessions\n-- @description: Mine.\nCREATE VIEW sessions AS SELECT 1 AS mine;\n")
    worker.ensure_raw_entries(new)
    worker.install_native_views(new, force=True)
    assert "mine" in new.execute("SELECT sql FROM sqlite_master WHERE name = 'sessions'").fetchone()[0]


@pytest.mark.parametrize("path", sorted(QUERIES.glob("*.sql")), ids=lambda p: p.stem)
def test_each_says_what_it_is_and_names_nobodys_computer(path):
    text = path.read_text()
    assert re.search(r"^-- @name: " + path.stem + r"$", text, re.M) and re.search(r"^-- @description: \S", text, re.M)
    assert not re.search(r"/home/\w+/|\.runway", text)
