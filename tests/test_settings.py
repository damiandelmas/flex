"""flex's settings are rows of the registry, checked as they are written, with a history."""
import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from flex import settings

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def registry(set_setting, tmp_path):
    set_setting("check_every", 900)
    db = sqlite3.connect(tmp_path / "flex-home" / "registry.db", isolation_level=None)
    db.execute("INSERT INTO cells(name) VALUES ('pi')")
    yield db
    db.close()


def test_a_databases_own_value_comes_first_then_all_of_flex_then_the_default(set_setting):
    assert settings.get("check_every", "pi") == 60
    set_setting("check_every", 900)
    set_setting("check_every", 3600, "pi")
    assert (settings.get("check_every", "pi"), settings.get("check_every", "codex"), settings.get("check_every")) == (3600, 900, 900)


def test_a_list_that_leaves_something_out_is_joined_and_another_is_replaced(set_setting):
    for name in ("exclude_paths", "codex_homes"):
        set_setting(name, ["/a", "/b"])
        set_setting(name, ["/b", "/c"], "codex")
    assert settings.get("exclude_paths", "codex") == ["/a", "/b", "/c"]
    assert settings.get("codex_homes", "codex") == ["/b", "/c"]


@pytest.mark.parametrize("row, says", [
    (("*", "chek_every", "900"), "unknown setting"),
    (("pie", "check_every", "900"), "unknown database"),
    (("*", "check_every", '"often"'), "wrong type"),
    (("*", "publish", "1"), "wrong type"),
    (("*", "check_every", "often"), "CHECK constraint"),
])
def test_a_wrong_setting_is_refused_and_leaves_no_trace(registry, row, says):
    before = registry.execute("SELECT count(*) FROM settings_history").fetchone()
    with pytest.raises(sqlite3.IntegrityError, match=says):
        registry.execute("INSERT INTO settings VALUES (?, ?, ?)", row)
    assert registry.execute("SELECT count(*) FROM settings_history").fetchone() == before


def test_a_test_sees_no_setting_of_this_computer():
    assert not settings._rows() and settings.get("claude_homes", "claude_code") == []


def test_every_change_is_kept_and_read_at_once(registry):
    assert settings.get("check_every") == 900
    registry.execute("UPDATE settings SET value = '30' WHERE name = 'check_every'")
    assert settings.get("check_every") == 30
    registry.execute("DELETE FROM settings")
    assert settings.get("check_every") == 60
    assert [v for v, in registry.execute("SELECT value FROM settings_history ORDER BY rowid")] == ["900", "30", None]


def test_an_export_makes_the_same_settings_again(registry, set_setting):
    set_setting("alert_to", {"*": "it's a name"})
    set_setting("check_every", 5, "pi")
    was = registry.execute("SELECT * FROM settings ORDER BY 1, 2").fetchall()
    text = settings.export()
    registry.execute("DELETE FROM settings")
    registry.executescript(text)
    assert registry.execute("SELECT * FROM settings ORDER BY 1, 2").fetchall() == was


def test_who_is_told_is_read_by_the_systems_python(set_setting, tmp_path):
    set_setting("alert_to", {"*": "one", "flex-check": "two"})
    ask = lambda unit: subprocess.run([sys.executable, "-S", "-m", "flex.settings", "alert-to", unit], cwd=ROOT, text=True,
                                      capture_output=True, check=True, env={"FLEX_HOME": str(tmp_path / "flex-home")}).stdout.strip()
    assert (ask("flex-check.service"), ask("flex-worker.service")) == ("two", "one")


def test_the_registry_makes_the_tables_and_forgets_a_removed_database(tmp_path, monkeypatch):
    from flex import registry as reg
    monkeypatch.setattr(reg, "FLEX_HOME", tmp_path)
    monkeypatch.setattr(reg, "REGISTRY_DB", tmp_path / "registry.db")
    with reg._open_registry() as db:
        assert {r[0] for r in db.execute("SELECT name FROM setting_names")} == set(settings.NAMES)
        db.execute("INSERT INTO cells(id, name, path, created_at, updated_at) VALUES ('1', 'pi', '/x', '', '')")
        db.execute("INSERT INTO settings VALUES ('pi', 'publish', 'true')")
    db.close()
    assert reg.unregister_cell("pi")
    with reg._open_registry() as db:
        assert db.execute("SELECT count(*) FROM settings").fetchone()[0] == 0
    db.close()
