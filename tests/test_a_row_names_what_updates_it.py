"""A database is updated by what its registry row names: a module, or the databases it is made from."""
import json
import sqlite3
import sys
import types

import pytest

import flex.lifecycle_jobs as jobs
from flex import registry

pytestmark = pytest.mark.unit


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("FLEX_HOME", str(tmp_path))
    monkeypatch.setattr(registry, "FLEX_HOME", tmp_path)
    monkeypatch.setattr(registry, "CELLS_DIR", tmp_path / "cells")
    monkeypatch.setattr(registry, "REGISTRY_DB", tmp_path / "registry.db")
    (tmp_path / "cells").mkdir()

    def add(name, kind, **row):
        path = tmp_path / "cells" / f"{name}.db"
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
        registry.register_cell(name, path, cell_type=kind, lifecycle="watch", active=True, **row)

    return add


@pytest.fixture
def module(monkeypatch):
    calls = []
    made = types.ModuleType("flex.modules.made_for_a_test")
    made.refresh = lambda path, graph=False, dry_run=False: calls.append(path) or {"indexed": 0}
    monkeypatch.setitem(sys.modules, made.__name__, made)
    return types.SimpleNamespace(name=made.__name__, calls=calls, code=made)


def status(name):
    return registry.get_cell_metadata(name)["refresh_status"]


def test_what_a_database_is_made_from_changing_brings_it_up_to_date(home, module, monkeypatch):
    home("source", "other")
    home("derived", "derived", refresh_module=module.name, detector_config=json.dumps({"after": ["source"]}))
    found = {"indexed": 0}
    monkeypatch.setattr(jobs, "_reconcile", lambda cell, operation, own=jobs._reconcile: dict(found) if cell["name"] == "source" else own(cell, operation))
    jobs.execute_job("source")
    assert module.calls == []
    found["indexed"] = 2
    jobs.execute_job("source")
    assert len(module.calls) == 1 and status("derived") == "ok"


def test_a_derived_database_that_fails_says_so_itself(home, module, monkeypatch):
    home("source", "other")
    home("derived", "derived", refresh_module="flex.modules.gone.refresh", detector_config=json.dumps({"after": ["source"]}))
    monkeypatch.setattr(jobs, "_reconcile", lambda cell, operation, own=jobs._reconcile: {"deleted": 1} if cell["name"] == "source" else own(cell, operation))
    jobs.execute_job("source")
    assert status("source") == "ok"
    assert status("derived").startswith("error") and "flex.modules.gone" in status("derived")


def test_chats_kept_under_claude_codes_type_are_updated_by_their_own_module(home, module):
    home("chats", "claude_code", refresh_module=module.name)
    assert [c["name"] for c in jobs.local_cells(registry.list_cells())] == ["chats"]
    jobs.execute_job("chats")
    jobs.execute_job("chats", "events", ["/a/file"])
    assert len(module.calls) == 2


@pytest.mark.parametrize("config", [None, "", "not json", "[]", '{"after": "source"}'])
def test_a_row_that_names_nothing_is_made_from_nothing(config):
    assert jobs.made_from({"detector_config": config}) == []
