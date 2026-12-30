import os
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest


pytestmark = pytest.mark.unit


def test_run_due_refreshes_skips_fresh_running(monkeypatch):
    from flex import refresh

    now = datetime(2026, 4, 24, 12, 0, tzinfo=timezone.utc)
    cell = {
        "name": "fresh",
        "lifecycle": "refresh",
        "refresh_interval": 1800,
        "refresh_status": "running",
        "last_refresh_at": (now - timedelta(minutes=5)).isoformat(),
    }
    ran = []

    monkeypatch.setattr("flex.registry.discover_refreshable", lambda: [cell])
    monkeypatch.setattr("flex.registry.discover_watched", lambda: [])
    monkeypatch.setattr(refresh, "refresh_cell", lambda name, **kwargs: ran.append(name) or {})
    monkeypatch.setattr(refresh.time, "time", lambda: now.timestamp())

    assert refresh.run_due_refreshes() == {}
    assert ran == []


def test_run_due_refreshes_recovers_stale_running(monkeypatch, tmp_path):
    from flex import refresh

    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex-home"))
    now = datetime(2026, 4, 24, 12, 0, tzinfo=timezone.utc)
    cell = {
        "name": "stale",
        "lifecycle": "refresh",
        "refresh_interval": 1800,
        "refresh_stale_after_s": 600,  # staleness is declared by the cell
        "refresh_status": "running",
        "last_refresh_at": (now - timedelta(hours=2)).isoformat(),
    }
    ran = []

    monkeypatch.setattr("flex.registry.discover_refreshable", lambda: [cell])
    monkeypatch.setattr("flex.registry.discover_watched", lambda: [])
    monkeypatch.setattr(refresh, "refresh_cell", lambda name, **kwargs: ran.append(name) or {})
    monkeypatch.setattr(refresh.time, "time", lambda: now.timestamp())

    assert refresh.run_due_refreshes() == {"stale": "ok"}
    assert ran == ["stale"]


def test_run_due_watches_only_regenerates_changed_cells(monkeypatch):
    from flex import refresh

    monkeypatch.setattr("flex.registry.discover_watched", lambda: [
        {"name": "fresh"}, {"name": "changed"},
    ])
    calls = []

    def fake_refresh(name, **kwargs):
        calls.append((name, kwargs))
        if kwargs.get("dry_run"):
            return {"changed": name == "changed"}
        return {"indexed": 1}

    monkeypatch.setattr(refresh, "refresh_cell", fake_refresh)
    assert refresh.run_due_watches() == {"changed": "ok"}
    assert calls == [
        ("fresh", {"dry_run": True, "quiet": True}),
        ("changed", {"dry_run": True, "quiet": True}),
        ("changed", {"quiet": True}),
    ]


def test_no_refresh_daemon_has_one_owner_not_provider_threads(monkeypatch, tmp_path):
    from flex import daemon

    started = []

    class Thread:
        def __init__(self, *, target, **kwargs):
            self.target = target

        def start(self):
            started.append(self.target)

    monkeypatch.setenv("FLEX_HOME", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["flex.daemon", "--no-refresh", "--no-background"])
    monkeypatch.setattr("flex.registry.load_plugins", lambda: None)
    monkeypatch.setattr(daemon.threading, "Thread", Thread)
    owners = []
    class Owner:
        def __init__(self, queue, **kwargs):
            owners.append((queue, kwargs))
        def run(self, interval):
            owners.append(interval)
    monkeypatch.setattr("flex.lifecycle_worker.LocalLifecycle", Owner)

    daemon.main()

    assert started == []
    assert len(owners) == 2
    assert owners[-1] == 2


def test_run_due_watches_reports_busy_refresh_as_deferred(monkeypatch):
    from flex import refresh

    monkeypatch.setattr("flex.registry.discover_watched", lambda: [{"name": "changed"}])
    monkeypatch.setattr(
        refresh, "refresh_cell",
        lambda _name, **kwargs: (
            {"changed": True} if kwargs.get("dry_run") else {"deferred": True}
        ),
    )

    assert refresh.run_due_watches() == {"changed": "deferred"}


def test_real_refresh_and_watch_refresh_use_bounded_admission_wait(monkeypatch, tmp_path):
    from flex import admission, refresh
    monkeypatch.setenv("FLEX_HOME", str(tmp_path))
    monkeypatch.setattr(refresh, "resolve_cell", lambda name: tmp_path / f"{name}.db")
    monkeypatch.setattr("flex.registry.get_cell_metadata", lambda _: {})

    class Lease:
        acquired = True

        def close(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

    waits = []
    monkeypatch.setenv("FLEX_HEAVY_ADMISSION_WAIT_S", "12.5")
    monkeypatch.setattr(
        admission, "try_heavy_lease",
        lambda **kwargs: waits.append(kwargs) or Lease(),
    )
    monkeypatch.setattr(refresh, "_refresh_cell", lambda *_args, **kwargs: {
        "changed": kwargs.get("dry_run", False),
    })

    assert refresh.refresh_cell("direct") == {"changed": False}
    monkeypatch.setattr("flex.registry.discover_watched", lambda: [{"name": "watch"}])
    assert refresh.run_due_watches() == {"watch": "ok"}
    assert [call["timeout_s"] for call in waits] == [12.5, 12.5]


def test_due_refresh_parent_lease_does_not_reacquire_for_each_cell(monkeypatch, tmp_path):
    from flex import admission, refresh
    monkeypatch.setenv("FLEX_HOME", str(tmp_path))
    monkeypatch.setattr(refresh, "resolve_cell", lambda name: tmp_path / f"{name}.db")
    monkeypatch.setattr("flex.registry.get_cell_metadata", lambda _: {})

    class Lease:
        acquired = True

        def close(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

    calls = []
    monkeypatch.setattr(admission, "try_heavy_lease", lambda **kwargs: calls.append(kwargs) or Lease())
    monkeypatch.setattr("flex.registry.discover_refreshable", lambda: [{"name": "due"}])
    monkeypatch.setattr(
        "flex.registry.classify_refresh_state",
        lambda *_args: {"refresh_due": True, "effective_refresh_status": "due"},
    )
    monkeypatch.setattr(refresh, "_refresh_cell", lambda *_args, **_kwargs: {})

    assert refresh.run_due_refreshes() == {"due": "ok"}
    assert len(calls) == 1


def test_watches_cli_runs_one_watch_pass(monkeypatch):
    from flex import refresh

    monkeypatch.setattr(sys, "argv", ["flex.refresh", "--watches"])
    calls = []
    monkeypatch.setattr(refresh, "run_due_watches", lambda: calls.append(True) or {})

    refresh.main()

    assert calls == [True]


def test_due_cli_runs_due_refreshes_once_without_force_all_discovery(monkeypatch):
    from flex import refresh

    monkeypatch.setattr(sys, "argv", ["flex.refresh", "--due"])
    monkeypatch.setattr(
        refresh,
        "discover_cells",
        lambda: pytest.fail("--due must not use force-all discovery"),
    )
    calls = []
    monkeypatch.setattr(
        refresh,
        "run_due_refreshes",
        lambda: calls.append(True) or {"due": "ok"},
    )

    refresh.main()

    assert calls == [True]


def test_refresh_cell_dry_run_does_not_update_registry(monkeypatch, tmp_path):
    from flex import refresh

    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")
    updates = []

    monkeypatch.setattr(refresh, "resolve_cell", lambda name: cell_path)
    monkeypatch.setattr("flex.registry.update_refresh_status", lambda *args: updates.append(args))
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "refresh_module": "flex.modules.demo.refresh",
        "refresh_script": None,
    }])
    monkeypatch.setattr(
        refresh.importlib,
        "import_module",
        lambda name: SimpleNamespace(
            refresh=lambda path, graph=False, dry_run=False: {"dry_run": dry_run}
        ),
    )

    stats = refresh.refresh_cell("demo", dry_run=True)

    assert stats == {"dry_run": True}
    assert updates == []


def test_watch_dry_run_reloads_cached_external_refresh_module(monkeypatch, tmp_path):
    import flex.modules as flex_modules
    from flex import refresh
    from flex.modules import specs

    package = tmp_path / "watch_reload_fixture"
    package.mkdir()
    (package / "__init__.py").write_text("")
    dependency = package / "dependency.py"
    dependency.write_text("VERSION = 'one'\n")
    source = package / "refresh.py"
    source.write_text(
        "from .dependency import VERSION\n"
        "def refresh(path, graph=False, dry_run=False):\n"
        "    return {'version': VERSION, 'dry_run': dry_run}\n"
    )
    module_name = "flex.modules.watch_reload_fixture.refresh"
    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")

    monkeypatch.setattr(
        flex_modules,
        "__path__",
        [str(tmp_path), *list(flex_modules.__path__)],
    )
    monkeypatch.setattr(refresh, "resolve_cell", lambda name: cell_path)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "refresh_module": module_name,
        "refresh_script": None,
    }])
    monkeypatch.setattr(specs, "discover_install_modules", lambda: {
        "fixture": {
            "root": package,
            "source": "external",
        },
    })

    sys.modules.pop(module_name, None)
    sys.modules.pop("flex.modules.watch_reload_fixture.dependency", None)
    sys.modules.pop("flex.modules.watch_reload_fixture", None)
    try:
        assert refresh.refresh_cell("demo", dry_run=True)["version"] == "one"

        dependency.write_text("VERSION = 'two-expanded'\n")
        stamp = dependency.stat().st_mtime_ns + 2_000_000_000
        os.utime(dependency, ns=(stamp, stamp))

        assert refresh.refresh_cell("demo", dry_run=True)["version"] == "two-expanded"
    finally:
        sys.modules.pop(module_name, None)
        sys.modules.pop("flex.modules.watch_reload_fixture.dependency", None)
        sys.modules.pop("flex.modules.watch_reload_fixture", None)


def test_watch_dry_run_does_not_reload_packaged_module(monkeypatch, tmp_path):
    from flex import refresh
    from flex.modules import specs

    module = SimpleNamespace(__file__=str(tmp_path / "refresh.py"))
    monkeypatch.setattr(specs, "discover_install_modules", lambda: {
        "fixture": {
            "root": tmp_path,
            "source": "packaged",
        },
    })
    monkeypatch.setattr(
        refresh.importlib,
        "import_module",
        lambda name: (_ for _ in ()).throw(AssertionError("packaged module reloaded")),
    )

    assert refresh._reload_external_refresh_module(
        "flex.modules.fixture.refresh", module
    ) is module


def test_refresh_cell_commits_module_freshness_receipt(monkeypatch, tmp_path):
    from flex import refresh

    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex-home"))
    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")
    updates = []
    commits = []

    monkeypatch.setattr(refresh, "resolve_cell", lambda name: cell_path)
    monkeypatch.setattr("flex.registry.update_refresh_status",
                        lambda *args: updates.append(args))
    monkeypatch.setattr("flex.registry.mark_refresh_committed",
                        lambda *args, **kwargs: commits.append((args, kwargs)))
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "refresh_module": "flex.modules.demo.refresh",
        "refresh_script": None,
    }])
    monkeypatch.setattr(
        refresh.importlib,
        "import_module",
        lambda name: SimpleNamespace(refresh=lambda *args, **kwargs: None),
    )
    monkeypatch.setattr(
        refresh,
        "_run_module_refresh_with_timeout",
        lambda *args, **kwargs: {
            "source_signature": "msize:v1:receipt",
            "source_high_water": "42",
        },
    )

    stats = refresh.refresh_cell("demo")

    assert stats["source_signature"] == "msize:v1:receipt"
    assert updates == [("demo", "running")]
    assert commits == [(('demo',), {
        "source_signature": "msize:v1:receipt",
        "source_high_water": "42",
        "pending": 0,
    })]


def test_scheduled_flag_only_reaches_modules_that_accept_it(monkeypatch, tmp_path):
    from flex import refresh

    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")
    monkeypatch.setattr(refresh, "resolve_cell", lambda _name: cell_path)
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "refresh_module": "flex.modules.demo.refresh",
        "refresh_script": None,
    }])

    received = []
    monkeypatch.setattr(
        refresh.importlib,
        "import_module",
        lambda _name: SimpleNamespace(
            refresh=lambda _path, graph=False, dry_run=False: received.append(
                (graph, dry_run)
            ) or {"ok": True},
        ),
    )
    assert refresh.refresh_cell("demo", scheduled=True, dry_run=True) == {"ok": True}
    assert received == [(False, True)]

    monkeypatch.setattr(
        refresh.importlib,
        "import_module",
        lambda _name: SimpleNamespace(
            refresh=lambda _path, graph=False, dry_run=False, scheduled=False: received.append(
                scheduled
            ) or {"scheduled": scheduled},
        ),
    )
    assert refresh.refresh_cell("demo", scheduled=True, dry_run=True) == {"scheduled": True}
    assert received[-1] is True


def test_pending_receipt_keeps_a_refresh_due_before_its_interval(monkeypatch, tmp_path):
    from flex import refresh

    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")
    commits = []
    monkeypatch.setattr(refresh, "resolve_cell", lambda _name: cell_path)
    monkeypatch.setattr("flex.registry.update_refresh_status", lambda *_args: None)
    monkeypatch.setattr(
        "flex.registry.mark_refresh_committed",
        lambda *args, **kwargs: commits.append((args, kwargs)),
    )
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "refresh_module": "flex.modules.demo.refresh",
        "refresh_script": None,
    }])
    monkeypatch.setattr(refresh.importlib, "import_module", lambda _name: SimpleNamespace(refresh=lambda *_a, **_k: {}))
    monkeypatch.setattr(
        refresh, "_run_module_refresh_with_timeout", lambda *_args, **_kwargs: {"refresh_pending": 2},
    )

    result = refresh.refresh_cell("demo", _heavy_admitted=True)
    assert result["refresh_pending"] == 2
    assert commits == [(('demo',), {
        "source_signature": None,
        "source_high_water": None,
        "pending": 2,
    })]


def test_refresh_cell_validates_declared_secrets(monkeypatch, tmp_path):
    from flex import refresh

    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")
    updates = []

    monkeypatch.delenv("MISSING_TOKEN", raising=False)
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex-home"))
    monkeypatch.setattr(refresh, "resolve_cell", lambda name: cell_path)
    monkeypatch.setattr("flex.registry.update_refresh_status", lambda *args: updates.append(args))
    monkeypatch.setattr("flex.registry.list_cells", lambda: [{
        "name": "demo",
        "refresh_module": "flex.modules.demo.refresh",
        "refresh_script": None,
    }])
    monkeypatch.setattr(
        refresh.importlib,
        "import_module",
        lambda name: SimpleNamespace(
            REQUIRES_SECRETS={
                "demo": {"name": "MISSING_TOKEN", "env": "MISSING_TOKEN"},
            },
            refresh=lambda path, graph=False, dry_run=False: {"ok": True},
        ),
    )

    assert refresh.refresh_cell("demo") is None
    assert updates[0] == ("demo", "running")
    assert updates[1][0] == "demo"
    assert updates[1][1].startswith("error: demo requires MISSING_TOKEN")


def test_module_refresh_timeout(monkeypatch, tmp_path):
    from flex import refresh

    cell_path = tmp_path / "cell.db"
    cell_path.write_bytes(b"")

    with pytest.raises(TimeoutError, match="timed out after 1s"):
        refresh._run_module_refresh_with_timeout(
            "tests.refresh_sleep_module",
            str(cell_path),
            {"graph": False, "dry_run": False},
            timeout=1,
        )


def test_parse_cells_arg_accepts_comma_and_space_forms():
    from flex import refresh

    assert refresh._parse_cells_arg(["reddit,bluesky", "hn", "devto, arxiv"]) == [
        "reddit",
        "bluesky",
        "hn",
        "devto",
        "arxiv",
    ]
