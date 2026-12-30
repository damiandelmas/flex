"""The event drain: files that changed, given to the database that holds them, within a time limit."""
import sqlite3
from types import SimpleNamespace

import pytest

import flex.modules.engines as engines
import flex.registry as reg


@pytest.fixture
def provider(monkeypatch, tmp_path):
    """One database whose reader notes the files it is given."""
    read, receipts = [], []
    path = tmp_path / "held.db"
    sqlite3.connect(path).close()
    cell = {"name": "held", "cell_type": "pi", "corpus_path": str(tmp_path), "path": str(path), "lifecycle": "watch",
            "watch_path": str(tmp_path), "active": 1}
    monkeypatch.setattr(reg, "list_cells", lambda: [cell])
    for name in ("mark_refresh_started", "mark_refresh_committed", "mark_refresh_failed"):
        monkeypatch.setattr(reg, name, lambda cell_name, *a, _name=name, **more: receipts.append((_name, more)))
    monkeypatch.setattr(engines, "_source_module", lambda _name: SimpleNamespace(
        sync_source_path=lambda _conn, path: read.append(path) or 1))
    return SimpleNamespace(cell=cell, read=read, receipts=receipts,
                           events=lambda names: [SimpleNamespace(cell_name="held", source_path=tmp_path / n) for n in names])


def test_event_drain_stops_at_deadline_and_defers_the_rest(monkeypatch, provider):
    """The drain runs first in the daemon's one serial tick: without a limit it starves what comes after it. What it
    did not reach comes back as deferred, to be queued again."""
    events = provider.events(["a", "b", "c", "d"])
    ticks = iter([100.0, 100.0, 100.0, 999.0] + [999.0] * 50)
    with monkeypatch.context() as clock:
        clock.setattr(engines.time, "time", lambda: next(ticks))
        stats = engines.drain_corpus_paths(events, deadline=200.0)
    assert 0 < len(provider.read) < len(events)
    assert [e.source_path for e in stats["deferred"]] == [e.source_path for e in events[len(provider.read):]]
    assert not engines.drain_corpus_paths(stats["deferred"])["deferred"]
    assert provider.read == [e.source_path for e in events]


def test_event_drain_cannot_clear_periodic_reconciliation_debt(provider):
    """An event receipt is narrower than a pending full-scan receipt."""
    provider.cell.update(refresh_pending=764, reconciliation_required=1)
    assert engines.drain_corpus_paths(provider.events(["a"]))["indexed"] == 1
    assert "mark_refresh_committed" not in {name for name, _more in provider.receipts}
    assert provider.receipts[-1] == ("mark_refresh_started", {"pending": 764, "reconciliation_required": True})


def test_event_drain_serves_embed_off_cells_before_embed_on(monkeypatch, tmp_path):
    """A bounded drain in arbitrary order just relocates the starvation: an
    embed-ON cell (docpac) embeds inline and can spend the whole budget before an
    embed-OFF cell (filesystem) is reached. Structural freshness must never queue
    behind semantic compute — assert the ORDER, since dict insertion order alone
    would leave it to luck."""
    import json
    from types import SimpleNamespace
    import flex.registry as reg
    import flex.modules.engines as engines

    order = []
    cells = [
        # 'docpac' inserted FIRST: in dict order it would drain first.
        {"name": "zz_docpac", "cell_type": "docpac", "corpus_path": str(tmp_path),
         "path": str(tmp_path / "d.db"), "active": 1},
        {"name": "aa_files", "cell_type": "filesystem", "corpus_path": str(tmp_path),
         "path": str(tmp_path / "c.db"), "active": 1},
    ]
    monkeypatch.setattr(reg, "list_cells", lambda: cells)
    for fn in ("mark_refresh_started", "mark_refresh_committed", "mark_refresh_failed"):
        monkeypatch.setattr(reg, fn, lambda *a, **k: None)

    # Record arrival order, then bail out of each cell's real work immediately.
    real_connect = engines.sqlite3.connect

    def spy_connect(path, *a, **k):
        for c in cells:
            if c["path"] == path:
                order.append(c["cell_type"])
        # An empty in-memory cell: each cell's real work then fails INSIDE the
        # drain's own try/except, so the loop proceeds to the next cell and we
        # observe the full arrival order rather than aborting at the first.
        return real_connect(":memory:")

    monkeypatch.setattr(engines.sqlite3, "connect", spy_connect)

    invs = [SimpleNamespace(cell_name="zz_docpac", source_path=tmp_path / "a.md"),
            SimpleNamespace(cell_name="aa_files", source_path=tmp_path / "b.py")]
    engines.drain_corpus_paths(invs)
    monkeypatch.setattr(engines.sqlite3, "connect", real_connect)

    assert order == ["filesystem", "docpac"], (
        "embed-off (filesystem) must be served before embed-on (docpac); "
        f"got {order}")


def test_event_drain_serves_oldest_cell_within_cost_lane(monkeypatch, tmp_path):
    """Re-queued semantic work must not starve behind alphabetic cell order."""
    from types import SimpleNamespace
    import flex.registry as reg
    import flex.modules.engines as engines

    order = []
    cells = [
        {"name": "aa_new", "cell_type": "docpac", "corpus_path": str(tmp_path),
         "path": str(tmp_path / "new.db"), "active": 1},
        {"name": "zz_old", "cell_type": "docpac", "corpus_path": str(tmp_path),
         "path": str(tmp_path / "old.db"), "active": 1},
    ]
    monkeypatch.setattr(reg, "list_cells", lambda: cells)
    for fn in ("mark_refresh_started", "mark_refresh_committed", "mark_refresh_failed"):
        monkeypatch.setattr(reg, fn, lambda *a, **k: None)

    real_connect = engines.sqlite3.connect

    def spy_connect(path, *args, **kwargs):
        order.append(next(c["name"] for c in cells if c["path"] == path))
        return real_connect(":memory:")

    monkeypatch.setattr(engines.sqlite3, "connect", spy_connect)
    invs = [
        SimpleNamespace(cell_name="aa_new", source_path=tmp_path / "new.md",
                        observed_at=200.0),
        SimpleNamespace(cell_name="zz_old", source_path=tmp_path / "old.md",
                        observed_at=100.0),
    ]

    engines.drain_corpus_paths(invs)

    assert order == ["zz_old", "aa_new"]
