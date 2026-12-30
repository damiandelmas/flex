"""Search by meaning on a new computer: what setup writes, and what the launcher then does with it."""

import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from flex import setup_search

REAL_INSTALL = setup_search.install  # conftest stubs the name for every other test
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def machine(tmp_path, monkeypatch):
    """A computer with its own home, its own registry, and no Qdrant answering."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / ".flex"))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr("flex.registry.REGISTRY_DB", tmp_path / ".flex" / "registry.db")
    (tmp_path / ".flex").mkdir()
    sqlite3.connect(tmp_path / ".flex" / "registry.db").executescript(
        "CREATE TABLE cells(name TEXT PRIMARY KEY, path TEXT, active INTEGER)")
    monkeypatch.setattr(setup_search, "answers", lambda seconds=0.5: False)
    return tmp_path


def engine(machine):
    with sqlite3.connect(machine / ".flex" / "registry.db") as db:
        try:
            return db.execute("SELECT value FROM settings WHERE name = 'vec_search'").fetchone()
        except sqlite3.OperationalError:
            return None


def test_where_qdrant_cannot_be_installed_setup_says_so_and_writes_it_once(machine, monkeypatch):
    monkeypatch.setattr(setup_search, "missing", lambda program=True: "no program")
    said = []
    assert REAL_INSTALL(said.append) is False
    assert REAL_INSTALL(said.append) is False
    assert engine(machine) == ('"sqlite-vec"',)
    assert "no program" in said[0]


def test_where_qdrant_starts_nothing_is_written(machine, monkeypatch):
    monkeypatch.setattr(setup_search, "missing", lambda program=True: None)
    monkeypatch.setattr(setup_search, "start", lambda names: None)
    assert REAL_INSTALL(lambda line: None) is True
    assert engine(machine) is None


def test_a_service_a_person_made_is_left_alone(machine, monkeypatch):
    units = machine / ".config" / "systemd" / "user"
    units.mkdir(parents=True)
    (units / "flex-qdrant.service").write_text("[Service]\nExecStart=/mine\n")
    monkeypatch.setattr(setup_search, "start", lambda names: pytest.fail("nothing is started"))
    assert REAL_INSTALL(lambda line: None) is True
    assert (units / "flex-qdrant.service").read_text() == "[Service]\nExecStart=/mine\n"
    assert engine(machine) is None


def test_the_launcher_reads_what_setup_wrote(machine):
    setup_search.use_built_in()
    cell = machine / "cell.db"
    sqlite3.connect(cell).executescript("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
    code = ("import runpy, sys; from pathlib import Path; g = runpy.run_path(sys.argv[1], run_name='x');"
            "print(g['search_engine'](Path(sys.argv[2])))")
    out = subprocess.run([sys.executable, "-c", code, str(ROOT / "flexsql" / "sqlite3"), str(cell)],
                         capture_output=True, text=True, env=os.environ)
    assert out.stdout.strip() == "sqlite-vec", out.stderr


def test_a_later_setup_that_works_takes_its_own_fallback_back(machine, monkeypatch):
    monkeypatch.setattr(setup_search, "missing", lambda program=True: "no program")
    REAL_INSTALL(lambda line: None)
    monkeypatch.setattr(setup_search, "missing", lambda program=True: None)
    monkeypatch.setattr(setup_search, "start", lambda names: None)
    assert REAL_INSTALL(lambda line: None) is True
    assert engine(machine) is None


def test_a_persons_own_choice_of_the_built_in_engine_stays(machine, monkeypatch):
    setup_search.use_built_in()
    setup_search.fallback_note().unlink()  # as when a person wrote the row
    monkeypatch.setattr(setup_search, "missing", lambda program=True: None)
    monkeypatch.setattr(setup_search, "start", lambda names: None)
    REAL_INSTALL(lambda line: None)
    assert engine(machine) == ('"sqlite-vec"',)


def test_a_qdrant_already_running_still_gets_a_copier(machine, monkeypatch):
    started = []
    monkeypatch.setattr(setup_search, "answers", lambda seconds=0.5: True)
    monkeypatch.setattr(setup_search, "missing", lambda program=True: "no program" if program else None)
    monkeypatch.setattr(setup_search, "start", started.append)
    assert REAL_INSTALL(lambda line: None) is True
    assert started == [("flex-qdrant-copy",)]


def test_a_choice_a_person_writes_after_setups_fallback_stays(machine, monkeypatch):
    monkeypatch.setattr(setup_search, "missing", lambda program=True: "no program")
    REAL_INSTALL(lambda line: None)
    with sqlite3.connect(machine / ".flex" / "registry.db") as db:
        db.execute("UPDATE settings SET value = json_quote('sqlite-vec') WHERE name = 'vec_search'")
    db.close()
    monkeypatch.setattr(setup_search, "missing", lambda program=True: None)
    monkeypatch.setattr(setup_search, "start", lambda names: None)
    REAL_INSTALL(lambda line: None)
    assert engine(machine) == ('"sqlite-vec"',)
