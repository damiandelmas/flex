"""Tests for flex.registry — cell catalog with UUID identity."""

import sqlite3
import pytest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

# Guard: skip if registry not importable
try:
    from flex.registry import (
        register_cell, unregister_cell, resolve_cell,
        resolve_cell_for_path, list_cells, discover_cells,
        discover_refreshable, discover_watched, _open_registry, FLEX_HOME, REGISTRY_DB,
        classify_refresh_state, get_cell_metadata,
    )
    _can_import = True
except ImportError:
    _can_import = False

pytestmark = [
    pytest.mark.skipif(not _can_import, reason="flex not importable"),
    pytest.mark.unit,
]


@pytest.fixture
def tmp_registry(tmp_path, monkeypatch):
    """Redirect registry to tmp dir so tests don't touch real ~/.flex/."""
    reg_home = tmp_path / ".flex"
    reg_db = reg_home / "registry.db"
    monkeypatch.setattr("flex.registry.FLEX_HOME", reg_home)
    monkeypatch.setattr("flex.registry.REGISTRY_DB", reg_db)
    monkeypatch.setattr("flex.registry.CELLS_DIR", tmp_path / "cells")
    return tmp_path


def _make_cell(
    tmp_path,
    name="test-cell",
    *,
    cell_type=None,
    type_tables=("_types_docpac",),
):
    """Create a minimal chunk-atom cell .db for testing."""
    db_path = tmp_path / f"{name}.db"
    db = sqlite3.connect(str(db_path))
    db.execute("CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER)")
    db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("INSERT INTO _meta VALUES ('description', 'Test cell for unit tests')")
    if cell_type is not None:
        db.execute("INSERT INTO _meta VALUES ('cell_type', ?)", (cell_type,))
    for table in type_tables:
        db.execute(f"CREATE TABLE {table} (chunk_id TEXT)")
    db.commit()
    db.close()
    return db_path


class TestRegisterAndResolve:

    def test_external_authoritative_path_requires_explicit_opt_in(
        self, tmp_registry, tmp_path, monkeypatch
    ):
        external_root = tmp_path.parent / f"external-{tmp_path.name}"
        external_root.mkdir()
        db_path = _make_cell(external_root)
        monkeypatch.setattr(
            "flex.registry._is_safe_cell_path",
            lambda path: external_root not in path.resolve().parents,
        )

        with pytest.raises(ValueError, match="Database path must be within"):
            register_cell("external", db_path)

        register_cell("external", db_path, allow_external=True)
        assert resolve_cell("external") == db_path
        assert get_cell_metadata("external")["allow_external"] == 1

    def test_round_trip(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path)
        result = resolve_cell("mycel")
        assert result == db_path

    def test_uuid_assigned(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        cell_id = register_cell("mycel", db_path)
        assert cell_id is not None
        assert len(cell_id) == 36  # uuid4 format
        # Verify it's in the DB
        cells = list_cells()
        assert cells[0]['id'] == cell_id

    def test_uuid_preserved_on_update(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        id1 = register_cell("mycel", db_path)
        id2 = register_cell("mycel", db_path, description="updated")
        assert id1 == id2

    def test_auto_detect_type(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path)
        cells = list_cells()
        assert cells[0]['cell_type'] == 'docpac'

    def test_meta_cell_type_wins_over_table_detection(self, tmp_registry):
        db_path = _make_cell(
            tmp_registry,
            cell_type="aider",
            type_tables=("_types_message", "_types_aider_turn"),
        )
        register_cell("mycel", db_path)
        cells = list_cells()
        assert cells[0]['cell_type'] == 'aider'

    def test_single_unknown_types_table_detects_generically(self, tmp_registry):
        db_path = _make_cell(tmp_registry, type_tables=("_types_new_agent",))
        register_cell("mycel", db_path)
        cells = list_cells()
        assert cells[0]['cell_type'] == 'new_agent'

    def test_multiple_unknown_types_tables_do_not_guess(self, tmp_registry):
        db_path = _make_cell(
            tmp_registry,
            type_tables=("_types_new_agent_session", "_types_new_agent_turn"),
        )
        register_cell("mycel", db_path)
        cells = list_cells()
        assert cells[0]['cell_type'] is None

    def test_auto_detect_description(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path)
        cells = list_cells()
        assert cells[0]['description'] == 'Test cell for unit tests'

    def test_resolve_unknown(self, tmp_registry):
        assert resolve_cell("nonexistent") is None

    def test_corpus_path_stored(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        corpus = str(tmp_registry / "project" / "context")
        register_cell("mycel", db_path, corpus_path=corpus)
        cells = list_cells()
        from pathlib import Path
        assert cells[0]['corpus_path'] == str(Path(corpus).resolve())

    def test_register_cell_can_set_project_visibility_flags(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path, unlisted=True, active=False)
        cells = list_cells()

        assert cells[0]['unlisted'] == 1
        assert cells[0]['active'] == 0

    def test_get_cell_metadata_returns_visibility_flags(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path, unlisted=True, active=True)

        metadata = get_cell_metadata("mycel")

        assert metadata is not None
        assert metadata["name"] == "mycel"
        assert metadata["unlisted"] == 1
        assert metadata["active"] == 1
        assert metadata["prewarm"] == 0

    def test_readonly_discovery_tolerates_registry_without_prewarm_column(
        self, tmp_registry,
    ):
        import flex.registry as registry

        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path, active=True, publish=True)
        db = sqlite3.connect(registry.REGISTRY_DB)
        db.execute("ALTER TABLE cells DROP COLUMN prewarm")
        db.commit()
        db.close()

        assert list_cells()[0]["prewarm"] == 0
        assert get_cell_metadata("mycel")["prewarm"] == 0
        assert discover_cells() == ["mycel"]


class TestResolveForPath:

    def test_longest_match(self, tmp_registry):
        db1 = _make_cell(tmp_registry, "cell-a")
        db2 = _make_cell(tmp_registry, "cell-b")
        register_cell("broad", db1, corpus_path=str(tmp_registry / "projects"))
        register_cell("narrow", db2, corpus_path=str(tmp_registry / "projects" / "foo" / "context"))

        # File in narrow corpus should resolve to narrow cell
        file_path = tmp_registry / "projects" / "foo" / "context" / "changes" / "test.md"
        result = resolve_cell_for_path(str(file_path))
        assert result is not None
        assert result[0] == "narrow"

    def test_no_match(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path, corpus_path="/home/user/project/context")
        result = resolve_cell_for_path("/completely/different/path/file.md")
        assert result is None

    def test_null_corpus_path_skipped(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path)  # no corpus_path
        result = resolve_cell_for_path(str(db_path))
        assert result is None


class TestListAndDiscover:

    def test_list_cells(self, tmp_registry):
        db1 = _make_cell(tmp_registry, "alpha")
        db2 = _make_cell(tmp_registry, "beta")
        register_cell("alpha", db1)
        register_cell("beta", db2)
        cells = list_cells()
        assert len(cells) == 2
        assert cells[0]['name'] == 'alpha'
        assert cells[1]['name'] == 'beta'

    def test_discover_returns_registered(self, tmp_registry):
        db1 = _make_cell(tmp_registry, "registered")
        register_cell("registered", db1, publish=True)

        names = discover_cells()
        assert "registered" in names

    def test_new_cell_is_listed_unless_its_registration_says_otherwise(self, tmp_registry):
        shown = _make_cell(tmp_registry, "shown")
        hidden = _make_cell(tmp_registry, "hidden")
        also_hidden = _make_cell(tmp_registry, "also_hidden")
        register_cell("shown", shown, active=True)
        register_cell("hidden", hidden, active=True, unlisted=True)
        register_cell("also_hidden", also_hidden, active=True, publish=False)

        names = discover_cells()
        assert "shown" in names
        assert "hidden" not in names and "also_hidden" not in names
        assert resolve_cell("hidden") is not None

    def test_new_row_is_explicitly_active(self, tmp_registry):
        import sqlite3
        from flex import registry
        db_path = _make_cell(tmp_registry, "fresh")
        register_cell("fresh", db_path)
        register_cell("off", _make_cell(tmp_registry, "off"), active=False)
        db = sqlite3.connect(str(registry.REGISTRY_DB))
        rows = dict(db.execute("SELECT name, active FROM cells").fetchall())
        db.close()
        assert rows["fresh"] == 1      # stored, not NULL
        assert rows["off"] == 0        # explicit argument wins

    def test_reregistering_keeps_existing_active_state(self, tmp_registry):
        db_path = _make_cell(tmp_registry, "mycel")
        register_cell("mycel", db_path, active=False)
        register_cell("mycel", db_path, description="again")
        assert get_cell_metadata("mycel")["active"] == 0

    def test_publish_applies_only_to_a_new_cell(self, tmp_registry):
        db_path = _make_cell(tmp_registry, "mycel")
        register_cell("mycel", db_path, active=True, publish=True)
        assert discover_cells() == ["mycel"]

        register_cell("mycel", db_path, unlisted=True)
        register_cell("mycel", db_path, publish=True)
        assert discover_cells() == []

    def test_publish_refuses_a_file_that_is_not_a_flex_cell(self, tmp_registry, capsys):
        import sqlite3
        plain = tmp_registry / "cells" / "plain.sqlite"
        plain.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(plain)
        db.execute("CREATE TABLE embeddings (id INTEGER)")
        db.close()

        register_cell("plain", plain, active=True, publish=True)

        assert "plain" not in discover_cells()
        assert resolve_cell("plain") is not None
        assert "no _meta" in capsys.readouterr().err

    def test_publish_accepts_meta_as_a_view(self, tmp_registry):
        import sqlite3
        cell = tmp_registry / "cells" / "viewcell.db"
        cell.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(cell)
        db.execute("CREATE TABLE base_meta (key TEXT, value TEXT)")
        db.execute("CREATE VIEW _meta AS SELECT * FROM base_meta")
        db.close()

        register_cell("viewcell", cell, active=True, publish=True)

        assert "viewcell" in discover_cells()

    def test_discover_cells_returns_only_active_listed_cells(self, tmp_registry):
        listed = _make_cell(tmp_registry, "listed")
        hidden = _make_cell(tmp_registry, "hidden")
        inactive = _make_cell(tmp_registry, "inactive")

        register_cell("listed", listed, active=True, publish=True)
        register_cell("hidden", hidden, active=True, unlisted=True)
        register_cell("inactive", inactive, active=False)

        assert discover_cells() == ["listed"]

    def test_discover_refreshable_skips_inactive_but_not_unlisted(self, tmp_registry):
        active = _make_cell(tmp_registry, "active")
        inactive = _make_cell(tmp_registry, "inactive")
        unlisted = _make_cell(tmp_registry, "unlisted")

        register_cell(
            "active", active, lifecycle="refresh",
            refresh_interval=1800, refresh_module="flex.modules.demo.refresh",
            publish=True)
        register_cell(
            "inactive", inactive, lifecycle="refresh",
            refresh_interval=1800, refresh_module="flex.modules.demo.refresh",
            publish=True)
        register_cell(
            "unlisted", unlisted, lifecycle="refresh",
            refresh_interval=1800, refresh_module="flex.modules.demo.refresh")

        db = _open_registry()
        db.execute("UPDATE cells SET active = 0 WHERE name = 'inactive'")
        db.execute("UPDATE cells SET unlisted = 1 WHERE name = 'unlisted'")
        db.commit()
        db.close()

        names = sorted(c["name"] for c in discover_refreshable())

        # Visibility in discovery decides nothing about the refresh lifecycle.
        assert names == ["active", "unlisted"]

    def test_discover_watched_skips_inactive_but_keeps_unlisted_operational(self, tmp_registry):
        active = _make_cell(tmp_registry, "active")
        inactive = _make_cell(tmp_registry, "inactive")
        unlisted = _make_cell(tmp_registry, "unlisted")
        watch_dir = tmp_registry / "source"
        watch_dir.mkdir()

        register_cell(
            "active", active, lifecycle="watch", cell_type="codex",
            refresh_module="flex.modules.codex.refresh", watch_path=watch_dir,
            watch_pattern="**/rollout-*.jsonl")
        register_cell(
            "inactive", inactive, lifecycle="watch", cell_type="codex",
            refresh_module="flex.modules.codex.refresh", watch_path=watch_dir,
            watch_pattern="**/rollout-*.jsonl")
        register_cell(
            "unlisted", unlisted, lifecycle="watch", cell_type="codex",
            refresh_module="flex.modules.codex.refresh", watch_path=watch_dir,
            watch_pattern="**/rollout-*.jsonl")

        db = _open_registry()
        db.execute("UPDATE cells SET active = 0 WHERE name = 'inactive'")
        db.execute("UPDATE cells SET unlisted = 1 WHERE name = 'unlisted'")
        db.commit()
        db.close()

        watched = discover_watched()

        assert [c["name"] for c in watched] == ["active", "unlisted"]
        assert watched[0]["cell_type"] == "codex"
        assert watched[0]["refresh_module"] == "flex.modules.codex.refresh"
        assert watched[0]["watch_pattern"] == "**/rollout-*.jsonl"

    def test_register_watch_cell_clears_prior_refresh_interval(self, tmp_registry):
        db_path = _make_cell(tmp_registry, "agent")
        watch_dir = tmp_registry / "source"
        watch_dir.mkdir()
        register_cell(
            "agent", db_path, lifecycle="refresh", refresh_interval=21600,
            refresh_module="flex.modules.codex.refresh")

        register_cell(
            "agent", db_path, lifecycle="watch",
            refresh_module="flex.modules.codex.refresh", watch_path=watch_dir)

        cell = list_cells()[0]
        assert cell["lifecycle"] == "watch"
        assert cell["refresh_interval"] is None
        assert cell["watch_path"] == str(watch_dir.resolve())


class TestUnregister:

    def test_unregister_removes(self, tmp_registry):
        db_path = _make_cell(tmp_registry)
        register_cell("mycel", db_path)
        assert resolve_cell("mycel") is not None
        result = unregister_cell("mycel")
        assert result is True
        assert resolve_cell("mycel") is None

    def test_unregister_nonexistent(self, tmp_registry):
        result = unregister_cell("ghost")
        assert result is False


class TestRegistryOnly:

    def test_unregistered_returns_none(self, tmp_registry):
        """No filesystem fallback — unregistered cells return None."""
        result = resolve_cell("not-in-registry")
        assert result is None

    def test_readonly_registry_falls_back_to_immutable_uri(self, monkeypatch):
        """Read discovery still works when normal sqlite locking is denied."""
        from flex import registry

        calls = []

        class LockedConnection:
            def execute(self, _sql):
                raise sqlite3.OperationalError("unable to open database file")

            def close(self):
                pass

        class ReadonlyConnection:
            row_factory = None

            def execute(self, _sql):
                class Cursor:
                    def fetchone(self):
                        return (1,)
                return Cursor()

        def fake_connect(database, uri=False, timeout=5):
            calls.append(database)
            if "immutable=1" in database:
                return ReadonlyConnection()
            return LockedConnection()

        monkeypatch.setattr(registry.sqlite3, "connect", fake_connect)

        db = registry._open_registry_readonly()

        assert isinstance(db, ReadonlyConnection)
        assert calls == [
            f"file:{registry.REGISTRY_DB}?mode=ro",
            f"file:{registry.REGISTRY_DB}?mode=ro&immutable=1",
        ]


class TestRefreshState:

    def test_start_and_failure_do_not_advance_committed_receipt(self, tmp_registry):
        from flex.registry import (
            mark_refresh_started, mark_refresh_committed, mark_refresh_failed,
        )
        path = _make_cell(tmp_registry, "receipt")
        register_cell("receipt", path, lifecycle="watch")

        mark_refresh_started("receipt", pending=2,
                             timestamp="2026-07-13T10:00:00+00:00")
        started = get_cell_metadata("receipt")
        assert started["refresh_started_at"] == "2026-07-13T10:00:00+00:00"
        assert started["refresh_finished_at"] is None
        assert started["last_refresh_at"] is None
        assert started["refresh_pending"] == 2

        mark_refresh_failed("receipt", "boom", pending=1,
                            timestamp="2026-07-13T10:01:00+00:00")
        failed = get_cell_metadata("receipt")
        assert failed["refresh_finished_at"] is None
        assert failed["last_refresh_at"] is None
        assert failed["refresh_error"] == "boom"
        assert failed["reconciliation_required"] == 1
        assert classify_refresh_state(failed)["freshness"] == "stale"

        mark_refresh_committed(
            "receipt", source_signature="sha256:abc", source_high_water="42",
            timestamp="2026-07-13T10:02:00+00:00",
        )
        committed = get_cell_metadata("receipt")
        assert committed["refresh_finished_at"] == "2026-07-13T10:02:00+00:00"
        assert committed["last_refresh_at"] == committed["refresh_finished_at"]
        assert committed["source_signature"] == "sha256:abc"
        assert committed["source_high_water"] == "42"
        assert committed["refresh_generation"] == 1
        assert committed["refresh_pending"] == 0
        assert committed["reconciliation_required"] == 0
        assert classify_refresh_state(committed)["freshness"] == "fresh"

    def test_refresh_cell_due_when_never_run(self):
        state = classify_refresh_state({
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": None,
            "last_refresh_at": None,
        })
        assert state["refresh_due"] is True
        assert state["effective_refresh_status"] == "never-run"

    def test_pending_refresh_is_due_without_waiting_for_interval(self):
        now = datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc)
        state = classify_refresh_state({
            "lifecycle": "refresh",
            "refresh_interval": 24 * 60 * 60,
            "refresh_status": "ok",
            "last_refresh_at": now.isoformat(),
            "refresh_pending": 1,
        }, now=now)
        assert state["refresh_due"] is True
        assert state["freshness"] == "stale"

    def test_running_cell_not_due_before_stale_window(self):
        now = datetime(2026, 4, 24, 12, 0, tzinfo=timezone.utc)
        state = classify_refresh_state({
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "running",
            "last_refresh_at": (now - timedelta(minutes=20)).isoformat(),
        }, now=now)
        assert state["refresh_due"] is False
        assert state["refresh_stale"] is False
        assert state["effective_refresh_status"] == "running"

    def test_running_cell_due_after_its_declared_stale_window(self):
        now = datetime(2026, 4, 24, 12, 0, tzinfo=timezone.utc)
        state = classify_refresh_state({
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "running",
            "refresh_stale_after_s": 3600,
            "last_refresh_at": (now - timedelta(hours=2)).isoformat(),
        }, now=now)
        assert state["refresh_due"] is True
        assert state["refresh_stale"] is True
        assert state["effective_refresh_status"] == "stale-running"
        assert state["refresh_stale_after_s"] == 3600

    def test_running_cell_is_never_stale_without_a_declared_window(self):
        now = datetime(2026, 4, 24, 12, 0, tzinfo=timezone.utc)
        state = classify_refresh_state({
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "running",
            "refresh_started_at": (now - timedelta(days=30)).isoformat(),
        }, now=now)
        # A month of running does not start a second run on top of the first.
        assert state["refresh_due"] is False
        assert state["refresh_stale"] is False
        assert state["effective_refresh_status"] == "running"
        assert state["refresh_stale_after_s"] is None

    def test_ok_cell_due_after_interval_is_overdue(self):
        now = datetime(2026, 4, 24, 12, 0, tzinfo=timezone.utc)
        state = classify_refresh_state({
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "ok",
            "last_refresh_at": (now - timedelta(hours=3)).isoformat(),
        }, now=now)
        assert state["refresh_due"] is True
        assert state["refresh_overdue"] is True
        assert state["effective_refresh_status"] == "overdue"

    def test_error_status_is_not_hidden_by_never_run(self):
        state = classify_refresh_state({
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "error: missing token",
            "last_refresh_at": None,
        })
        assert state["refresh_due"] is True
        assert state["refresh_never_run"] is False
        assert state["effective_refresh_status"] == "error: missing token"


class TestUnabridgedRegistry:
    """Declared values on the registry, not mechanism defaults."""

    def test_refresh_error_is_stored_whole(self, tmp_registry):
        from flex.registry import mark_refresh_failed, get_cell_metadata

        register_cell("boom", _make_cell(tmp_registry, "boom"),
                      lifecycle="refresh", refresh_interval=60,
                      refresh_module="x.y")
        trace = "Traceback\n" + "frame\n" * 400 + "ValueError: the actual cause"

        mark_refresh_failed("boom", trace)

        meta = get_cell_metadata("boom")
        assert meta["refresh_error"] == trace
        assert meta["refresh_status"] == "error: " + trace

    def test_stale_window_is_declared_per_cell_and_listed(self, tmp_registry):
        register_cell("w", _make_cell(tmp_registry, "w"), lifecycle="refresh",
                      refresh_interval=60, refresh_module="x.y",
                      refresh_stale_after_s=900)
        register_cell("n", _make_cell(tmp_registry, "n"), lifecycle="refresh",
                      refresh_interval=60, refresh_module="x.y")

        windows = {c["name"]: c["refresh_stale_after_s"] for c in list_cells()}

        assert windows["w"] == 900 and windows["n"] == 3600  # declared default

    def test_lock_waits_are_declared_in_one_place(self, monkeypatch):
        from flex import registry

        assert registry._registry_lock_s() == 5.0
        assert registry._cell_probe_lock_s() == 2.0
        monkeypatch.setenv("FLEX_REGISTRY_LOCK_TIMEOUT_S", "30")
        monkeypatch.setenv("FLEX_CELL_PROBE_TIMEOUT_S", "0.5")
        assert registry._registry_lock_s() == 30.0
        assert registry._cell_probe_lock_s() == 0.5

    def test_a_lock_wait_that_cannot_be_read_is_an_error(self, monkeypatch):
        from flex import registry

        monkeypatch.setenv("FLEX_REGISTRY_LOCK_TIMEOUT_S", "soon")
        with pytest.raises(ValueError, match="FLEX_REGISTRY_LOCK_TIMEOUT_S"):
            registry._registry_lock_s()

    def test_cell_type_inferred_from_tables_is_announced(self, tmp_registry, capsys):
        import sqlite3

        path = tmp_registry / "legacy.db"
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
        db.execute("CREATE TABLE _types_message (chunk_id TEXT)")
        db.commit(); db.close()

        register_cell("legacy", path)

        err = capsys.readouterr().err
        assert "inferred from table _types_message" in err
        assert "_meta.cell_type" in err

    def test_cell_type_stated_in_meta_is_used_without_inference(self, tmp_registry, capsys):
        import sqlite3

        path = tmp_registry / "stated.db"
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
        db.execute("INSERT INTO _meta VALUES ('cell_type', 'custom')")
        db.execute("CREATE TABLE _types_message (chunk_id TEXT)")
        db.commit(); db.close()

        register_cell("stated", path)

        assert "inferred" not in capsys.readouterr().err
        assert get_cell_metadata("stated")["cell_type"] == "custom"


def test_only_a_path_within_the_home_is_safe(tmp_path, monkeypatch):
    import importlib
    from flex import registry
    real = importlib.util.find_spec("flex.registry").loader.get_code("flex.registry")      # not the tests' wider rule
    held = {"__name__": "registry_as_written", "__file__": registry.__file__}
    exec(real, held)
    held["FLEX_HOME"] = tmp_path / ".flex"
    safe = held["_is_safe_cell_path"]
    assert safe(tmp_path / ".flex" / "cells" / "a.db")
    assert not safe(tmp_path / ".flex-other" / "a.db") and not safe(tmp_path / "a.db")
    assert not safe(tmp_path / ".flex" / ".." / "a.db")
