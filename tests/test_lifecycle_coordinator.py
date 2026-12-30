from __future__ import annotations

import pytest


pytestmark = pytest.mark.unit


def test_local_watch_fixture_probes_then_materializes_only_changed_cell(monkeypatch):
    from flex.lifecycle import LifecycleCoordinator

    calls = []
    monkeypatch.setattr(
        "flex.registry.discover_watched",
        lambda: [{"name": "unchanged"}, {"name": "changed"}],
    )

    def materialize(name, **kwargs):
        calls.append((name, kwargs))
        if kwargs.get("dry_run"):
            return {"needs_resync": name == "changed"}
        return {"structural_generation": 7, "semantic_debt": 3}

    assert LifecycleCoordinator(materialize).local_watch_pass() == {"changed": "ok"}
    assert calls == [
        ("unchanged", {"dry_run": True, "quiet": True}),
        ("changed", {"dry_run": True, "quiet": True}),
        ("changed", {"quiet": True}),
    ]


def test_local_watch_pass_does_not_duplicate_active_append_owner(monkeypatch):
    from flex.lifecycle import LifecycleCoordinator

    calls = []
    monkeypatch.setattr(
        "flex.registry.discover_watched",
        lambda: [
            {"name": "codex", "cell_type": "codex", "detector": "active_append"},
            {"name": "legacy-codex", "cell_type": "codex", "detector": None},
            {"name": "pi", "cell_type": "pi", "detector": "poll"},
            {"name": "filesystem", "cell_type": "filesystem", "detector": "events"},
        ],
    )

    def materialize(name, **kwargs):
        calls.append((name, kwargs.get("dry_run", False)))
        return {"changed": False}

    assert LifecycleCoordinator(materialize).local_watch_pass() == {}
    assert calls == [("filesystem", True)]


def test_remote_refresh_fixture_materializes_only_due_registered_cell(monkeypatch):
    from flex import admission
    from flex.lifecycle import LifecycleCoordinator

    class Lease:
        acquired = True
        def __enter__(self): return self
        def __exit__(self, *_args): pass

    monkeypatch.setattr("flex.registry.discover_refreshable", lambda: [
        {"name": "fresh"}, {"name": "due"},
    ])
    monkeypatch.setattr(
        "flex.registry.classify_refresh_state",
        lambda cell, _now: {"refresh_due": cell["name"] == "due"},
    )
    monkeypatch.setattr(admission, "try_heavy_lease", lambda **_kwargs: Lease())
    calls = []

    def materialize(name, **kwargs):
        calls.append((name, kwargs))
        return {"structural_generation": 9, "semantic_debt": 1}

    assert LifecycleCoordinator(materialize).remote_refresh_pass() == {"due": "ok"}
    assert calls == [("due", {"scheduled": True, "_heavy_admitted": True})]


def test_remote_refresh_releases_semantic_lease_between_due_cells(monkeypatch):
    from flex import admission
    from flex.lifecycle import LifecycleCoordinator

    events = []

    class Lease:
        def __init__(self, name):
            self.name = name
            self.acquired = name != "blocked"

        def __enter__(self):
            events.append(("enter", self.name))
            return self

        def __exit__(self, *_args):
            events.append(("exit", self.name))

    monkeypatch.setattr(
        "flex.registry.discover_refreshable",
        lambda: [{"name": "first"}, {"name": "blocked"}, {"name": "last"}],
    )
    monkeypatch.setattr(
        "flex.registry.classify_refresh_state",
        lambda _cell, _now: {"refresh_due": True},
    )
    monkeypatch.setattr(
        admission,
        "try_heavy_lease",
        lambda **kwargs: Lease(kwargs["detail"].rsplit(": ", 1)[-1]),
    )

    def materialize(name, **_kwargs):
        events.append(("materialize", name))
        return {"structural_generation": 1}

    assert LifecycleCoordinator(materialize).remote_refresh_pass() == {
        "first": "ok",
        "blocked": "deferred",
        "last": "ok",
    }
    assert events == [
        ("enter", "first"),
        ("materialize", "first"),
        ("exit", "first"),
        ("enter", "blocked"),
        ("exit", "blocked"),
        ("enter", "last"),
        ("materialize", "last"),
        ("exit", "last"),
    ]


def test_active_append_fixture_selects_only_declared_registry_owner(monkeypatch):
    from flex.lifecycle import LifecycleCoordinator

    monkeypatch.setattr("flex.registry.list_cells", lambda: [
        {"name": "codex", "lifecycle": "watch", "detector": "active_append", "active": 1},
        {"name": "claude", "lifecycle": "watch", "detector": "events", "active": 1},
        {"name": "old-codex", "lifecycle": "watch", "detector": "active_append", "active": 0},
    ])
    called = []

    result = LifecycleCoordinator(lambda *_a, **_k: None).active_append_pass(
        lambda names: called.append(names) or {"indexed": 1},
    )

    assert result == {"indexed": 1}
    assert called == [{"codex"}]
