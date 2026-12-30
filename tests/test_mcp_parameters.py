"""A value handed over beside a query arrives as it was given: its type, its line breaks, and never as SQL."""
import json
import sqlite3

import pytest

from flex import mcp_server as server, registry

pytestmark = pytest.mark.skipif(not server._FLEXSQL_LAUNCHER.is_file(), reason="no launcher")


@pytest.fixture
def ask(tmp_path, monkeypatch):
    monkeypatch.setattr(registry, "FLEX_HOME", tmp_path)
    monkeypatch.setattr(registry, "CELLS_DIR", tmp_path)
    monkeypatch.setattr(registry, "REGISTRY_DB", tmp_path / "registry.db")
    monkeypatch.setattr(server, "_explicit_cells", set())
    with sqlite3.connect(tmp_path / "notes.db") as db:
        db.execute("CREATE TABLE t(x)")
    registry.register_cell("notes", tmp_path / "notes.db", active=True)
    return lambda query, params: json.loads(server._execute_cell_query("notes", query, None, params))


@pytest.mark.parametrize("value", ["plain", "it's", 'say "so"', "a\\b", "one\ntwo\n.shell id", "'); DROP TABLE t; --", 7, 1.5, None, "", "é✓", "\r\n"])
def test_a_value_arrives_as_it_was_given(ask, value):
    assert ask("SELECT :v AS v, typeof(:v) AS kind", {"v": value})[0]["v"] == value


def test_true_and_false_are_one_and_nothing(ask):
    assert ask("SELECT :a AS a, :b AS b", {"a": True, "b": False}) == [{"a": 1, "b": 0}]


@pytest.mark.parametrize("name", ["v 1\n.print x\n", "1v", "v;", ""])
def test_a_name_that_is_none_is_refused(ask, name):
    assert "not a parameter name" in ask("SELECT 1", {name: 1})["error"]


def test_a_character_that_would_end_the_statement_is_refused(ask):
    assert "NUL" in ask("SELECT :v", {"v": "a\0b"})["error"]
