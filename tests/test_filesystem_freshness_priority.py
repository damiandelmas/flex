import sqlite3
from types import SimpleNamespace


def test_watch_registrations_start_sessions_then_broad_authority(tmp_path):
    from flex.watch import registrations_for_cells

    broad = tmp_path / "world"
    nested = broad / "product" / "docs"
    sessions = tmp_path / "sessions"
    nested.mkdir(parents=True)
    sessions.mkdir()
    cells = [
        {
            "name": "nested", "lifecycle": "watch", "active": 1,
            "watch_path": str(nested), "cell_type": "filesystem",
        },
        {
            "name": "world", "lifecycle": "watch", "active": 1,
            "watch_path": str(broad), "cell_type": "filesystem",
        },
        {
            "name": "codex", "lifecycle": "watch", "active": 1,
            "watch_path": str(sessions), "watch_pattern": "**/*.jsonl",
            "cell_type": "codex",
        },
    ]

    registrations = registrations_for_cells(cells)

    assert [registration.cell_name for registration in registrations] == [
        "codex", "world", "nested",
    ]


def test_git_publication_marks_exact_filesystem_reconciliation_debt(tmp_path):
    from flex.watch import InvalidationQueue, _make_handler, registrations_for_cells

    root = tmp_path / "world"
    refs = root / ".git" / "refs" / "heads"
    refs.mkdir(parents=True)
    registrations = registrations_for_cells([{
        "name": "world",
        "cell_type": "filesystem",
        "lifecycle": "watch",
        "active": 1,
        "watch_path": str(root),
    }])
    publication = next(reg for reg in registrations if reg.reconcile_only)
    queue = InvalidationQueue()
    handler = _make_handler(publication, queue)

    handler.on_modified(SimpleNamespace(
        is_directory=False,
        src_path=str(refs / "main"),
    ))

    assert queue.reconciliation_debt_cells() == ("world",)
    assert queue.stats()["pending"] == 0


def test_filesystem_scan_is_exactly_scoped_and_broad_roots_run_first(
    monkeypatch, tmp_path,
):
    import flex.registry as registry
    import flex.modules.fs.compile.worker as worker

    broad = tmp_path / "world"
    nested = broad / "product"
    other = tmp_path / "other"
    nested.mkdir(parents=True)
    other.mkdir()

    cells = []
    for name, root in (("nested", nested), ("other", other), ("world", broad)):
        db_path = tmp_path / f"{name}.db"
        conn = sqlite3.connect(db_path)
        conn.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.commit()
        conn.close()
        cells.append({
            "name": name,
            "path": str(db_path),
            "cell_type": "filesystem",
            "lifecycle": "watch",
            "active": 1,
            "watch_path": str(root),
        })

    monkeypatch.setattr(registry, "list_cells", lambda: cells)
    monkeypatch.setattr(registry, "mark_refresh_started", lambda *_a, **_k: None)
    monkeypatch.setattr(registry, "mark_refresh_committed", lambda *_a, **_k: None)
    monkeypatch.setattr(registry, "mark_refresh_failed", lambda *_a, **_k: None)
    monkeypatch.setattr(worker, "_is_structural_profile", lambda _conn: False)
    monkeypatch.setattr(worker, "_json_meta", lambda _conn, _key, default: default)
    monkeypatch.setattr(worker, "_state_signature", lambda _conn: ("sha256:test", "1"))
    calls = []
    monkeypatch.setattr(
        worker,
        "reconcile_cell",
        lambda _conn, root, **_kwargs: calls.append(root) or worker._empty_stats(),
    )

    worker.scan_filesystem_cells(cell_names={"world", "nested"})

    assert calls == [broad.resolve(), nested.resolve()]


