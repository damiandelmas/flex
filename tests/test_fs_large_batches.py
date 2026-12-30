"""A batch of changed files costs one batch, and its text does not wait for vectors."""
import sqlite3
from pathlib import Path

import pytest

from flex.modules.fs.compile import index, worker
from test_filesystem_refresh import _cell, _embed


@pytest.fixture
def tree(tmp_path, monkeypatch):
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "home"))
    root = tmp_path / "root"
    root.mkdir()
    for i in range(8):
        (root / f"d{i}.md").write_text(f"# Doc {i}\n\nsee [[d{(i + 1) % 8}]]\n")
    db = _cell(tmp_path)
    worker.reconcile_cell(db, root, embed_fn=_embed)
    return db, root


def _change(root, n):
    paths = [root / f"d{i}.md" for i in range(n)]
    for p in paths:
        p.write_text(p.read_text() + "\nadded text\n")
    return paths


def _links(db):
    return [tuple(r) for r in db.execute("SELECT from_path, to_path FROM _edges_wikilink ORDER BY 1, 2")]


def test_links_are_worked_out_once_for_a_batch(tree, monkeypatch):
    db, root = tree
    before, calls, real = _links(db), [], index._resolve_wikilinks
    monkeypatch.setattr(index, "_resolve_wikilinks", lambda c: calls.append(1) or real(c))
    worker.drain_paths(db, root, _change(root, 6), embed_fn=_embed)
    assert len(calls) == 1 and _links(db) == before and len(before) == 8
    (root / "d1.md").unlink()
    worker.drain_paths(db, root, [root / "d1.md"], embed_fn=_embed)
    assert len(calls) == 2 and ("d0.md", "d1.md") not in _links(db)


def test_a_batch_stopped_before_its_end_leaves_the_links_owed(tree, monkeypatch):
    db, root = tree
    (root / "d0.md").write_text("now [[d5]]\n")
    monkeypatch.setattr(worker, "refresh_wikilinks", lambda c: (_ for _ in ()).throw(KeyboardInterrupt))
    with pytest.raises(KeyboardInterrupt):
        worker.drain_paths(db, root, [root / "d0.md"], embed_fn=_embed)
    db.rollback()
    monkeypatch.undo()
    monkeypatch.setenv("FLEX_HOME", str(root.parent / "home"))
    assert index.links_due(db)
    # Nothing changed since, by size and time: the debt is paid all the same.
    worker.drain_paths(db, root, [root / "d3.md"], embed_fn=_embed)
    assert ("d0.md", "d5.md") in _links(db) and not index.links_due(db)


def test_an_events_text_is_saved_without_asking_the_model(tree, monkeypatch):
    from flex import registry
    from flex.watch import Invalidation
    db, root = tree
    path = db.execute("PRAGMA database_list").fetchone()[2]
    monkeypatch.setattr(registry, "list_cells", lambda: [{
        "name": "c", "path": path, "cell_type": "filesystem", "lifecycle": "watch", "active": 1, "watch_path": str(root)}])
    for name in ("mark_refresh_started", "mark_refresh_committed", "mark_refresh_failed"):
        monkeypatch.setattr(registry, name, lambda *a, **k: None)
    monkeypatch.setattr(index, "_compute_embeddings", lambda *a, **k: pytest.fail("asked the model"))
    kept = db.execute("SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NOT NULL").fetchone()[0]
    changed, = _change(root, 1)
    stats = worker.drain_filesystem_invalidations([Invalidation("c", changed, 0.0, "modified")])
    assert stats["indexed"] == 1 and not stats["failed"]
    text, vectors = db.execute(
        "SELECT SUM(content LIKE '%added text%'), SUM(embedding IS NOT NULL) FROM _raw_chunks").fetchone()
    assert text == 1 and vectors == kept - 1     # every unchanged part keeps its vector


def test_links_cost_what_a_document_is_long_not_its_square(tree):
    """A transcript of tens of thousands of parts must not hold the database for long."""
    db, root = tree
    def steps(parts):
        db.execute("DELETE FROM _edges_source WHERE source_id = 'd0.md'")
        db.execute("DELETE FROM _types_filesystem WHERE chunk_id LIKE 'long:%'")
        columns = [r[1] for r in db.execute("PRAGMA table_info(_types_filesystem)")]
        model = dict(zip(columns, db.execute("SELECT * FROM _types_filesystem LIMIT 1").fetchone()))
        for i in range(parts):
            row = {**model, "chunk_id": f"long:{i}", "position": i}
            db.execute(f"INSERT INTO _types_filesystem VALUES ({','.join('?' * len(columns))})", [row[c] for c in columns])
            db.execute("INSERT INTO _edges_source(chunk_id, source_id) VALUES (?, 'd0.md')", (f"long:{i}",))
        count = [0]
        db.set_progress_handler(lambda: count.__setitem__(0, count[0] + 1), 100)
        index._resolve_wikilinks(db)
        db.set_progress_handler(None, 0)
        assert db.execute("SELECT chunk_id FROM _edges_wikilink WHERE from_path = 'd0.md'").fetchone()[0] == "long:0"
        return count[0]
    assert steps(2000) < 8 * steps(500)


def test_a_tools_own_files_cause_no_work(tmp_path, monkeypatch):
    pytest.importorskip("watchdog")
    from watchdog.events import FileDeletedEvent, FileModifiedEvent, FileMovedEvent
    from flex import watch
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "home"))
    (tmp_path / ".git").mkdir()
    reg, = [r for r in watch.registrations_for_cells([{
        "name": "c", "cell_type": "filesystem", "lifecycle": "watch", "active": 1, "watch_path": str(tmp_path)}])]
    queue = watch.InvalidationQueue(quiet_window=0, max_latency=0)
    handler = watch._make_handler(reg, queue)
    lock = str(tmp_path / ".git" / "index.lock")
    handler.on_modified(FileModifiedEvent(lock))
    handler.on_moved(FileMovedEvent(lock, str(tmp_path / ".git" / "index")))
    handler.on_deleted(FileDeletedEvent(lock))
    assert not queue.reconciliation_required("c") and not queue.drain_ready(1e12)
    handler.on_deleted(FileDeletedEvent(str(tmp_path / "build" / "a.md")))
    assert queue.reconciliation_required("c")
