"""Daemon threads, identity connections and walk deadlines."""

import sqlite3
import threading
import time


def test_soma_identity_owners_are_thread_local_and_edges_survive(monkeypatch, tmp_path):
    """Each daemon thread owns its identity SQLite connections and its edges."""
    import flex.modules.soma.compile as soma
    from flex.modules.soma.lib.identity.content_identity.identity import ContentIdentity
    from flex.modules.soma.lib.identity.file_identity.identity import FileIdentity

    file_db = tmp_path / "file-identity.db"
    content_store = tmp_path / "content-store"
    # Initialize schemas before both worker threads arrive, avoiding a schema
    # creation race that is unrelated to the affinity contract under test.
    FileIdentity(db_path=file_db).db.close()
    ContentIdentity(store_path=content_store).close()

    file_instances = []
    content_instances = []
    instances_lock = threading.Lock()

    def new_file_identity():
        identity = FileIdentity(db_path=file_db)
        with instances_lock:
            file_instances.append(identity)
        return identity

    def new_content_identity():
        identity = ContentIdentity(store_path=content_store)
        with instances_lock:
            content_instances.append(identity)
        return identity

    monkeypatch.setattr(soma, "FileIdentity", new_file_identity)
    monkeypatch.setattr(soma, "ContentIdentity", new_content_identity)
    monkeypatch.setattr(soma, "_IDENTITIES", threading.local())
    monkeypatch.setattr(soma, "_REPO_IDENTITY", None)

    paths = []
    for index in range(2):
        path = tmp_path / f"note-{index}.md"
        path.write_text(f"# Note {index}\n")
        paths.append(path)

    chunks = [{"file": str(path), "tool": "Read", "session": "s", "msg": i}
              for i, path in enumerate(paths)]
    errors = []

    def enrich_in_worker(chunk):
        try:
            soma.enrich(chunk)
        except Exception as error:  # pragma: no cover - assertion reports it
            errors.append(error)

    workers = [threading.Thread(target=enrich_in_worker, args=(chunk,))
               for chunk in chunks]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()

    assert not errors
    assert len(file_instances) == len(content_instances) == 2
    assert len({id(identity) for identity in file_instances}) == 2
    assert len({id(identity.db) for identity in file_instances}) == 2
    assert len({id(identity) for identity in content_instances}) == 2
    assert len({id(identity.db) for identity in content_instances}) == 2
    assert all(chunk.get("file_uuid") and chunk.get("content_hash") for chunk in chunks)

    cell = sqlite3.connect(":memory:")
    soma.ensure_tables(cell)
    for index, chunk in enumerate(chunks):
        chunk["id"] = f"chunk-{index}"
        soma.insert_edges(cell, chunk)
    assert cell.execute("SELECT COUNT(*) FROM _edges_file_identity").fetchone()[0] == 2
    assert cell.execute("SELECT COUNT(*) FROM _edges_content_identity").fetchone()[0] == 2
    cell.close()


def test_markdown_slow_discovery_returns_at_deadline_without_losing_candidates(
    monkeypatch, tmp_path,
):
    """A slow, large walk yields promptly; a later pass indexes once."""
    import flex.modules.markdown.compile.worker as worker
    from flex.modules.markdown.compile.walker import VaultEntry

    vault = tmp_path / "vault"
    vault.mkdir()
    entries = []
    for index in range(40):
        path = vault / f"note-{index:03}.md"
        path.write_text(f"# Note {index}\n")
        stat = path.stat()
        entries.append(VaultEntry(path, path.name, "", path.stem,
                                  stat.st_mtime, stat.st_size))

    cell_path = tmp_path / "markdown.db"
    db = sqlite3.connect(cell_path)
    db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY)")
    db.commit()
    db.close()

    taken = []

    def slow_walk(_root, deadline=None):
        for entry in entries:
            time.sleep(0.01)  # slow mount / per-entry metadata latency
            taken.append(entry)
            yield entry

    indexed = []
    cell = {"name": "vault", "cell_type": "markdown", "watch_path": str(vault),
            "path": str(cell_path)}
    monkeypatch.setattr(worker, "discover_watched", lambda: [cell])
    monkeypatch.setattr(worker, "walk_vault", slow_walk)
    monkeypatch.setattr(worker, "_index_file",
                        lambda _db, entry: indexed.append(entry.rel_path) or True)
    monkeypatch.setattr(worker, "GRAPH_STALENESS_THRESHOLD", 10_000)
    monkeypatch.setattr(worker, "_last_vault_scan", time.monotonic() - 10_000)
    monkeypatch.setattr(worker, "_size_cache", {"vault": {}})
    monkeypatch.setattr(worker, "_hash_cache", {"vault": {}})
    monkeypatch.setattr(worker, "_change_counts", {"vault": 0})

    bounded = worker.scan_markdown_cells(deadline=time.time() + 0.045)

    assert bounded.get("deadline_hit", 0) >= 1
    assert len(taken) < len(entries), "must not consume the complete slow walk before checking deadline"
    assert indexed == []

    # The safe partial discovery did not advance the candidate cursor or delete
    # unseen notes. A complete later pass accepts every note exactly once.
    worker.scan_markdown_cells(deadline=None)
    assert indexed == [entry.rel_path for entry in entries]
    worker.scan_markdown_cells(deadline=None)
    assert indexed == [entry.rel_path for entry in entries]


def test_markdown_wikilink_resolution_retries_durably_after_deadline(
    monkeypatch, tmp_path,
):
    """An indexed topology change survives a deadline before its second walk."""
    import flex.modules.markdown.compile.worker as worker
    from flex.modules.markdown.compile.walker import VaultEntry

    vault = tmp_path / "vault"
    vault.mkdir()
    note = vault / "new-note.md"
    note.write_text("# New note\n")
    stat = note.stat()
    entries = [VaultEntry(note, note.name, "", note.stem, stat.st_mtime, stat.st_size)]

    cell_path = tmp_path / "markdown.db"
    db = sqlite3.connect(cell_path)
    db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY)")
    db.commit()
    db.close()

    walks = {"count": 0}
    resolved = []

    def deadline_then_complete_walk(_root, deadline=None):
        walks["count"] += 1
        if walks["count"] == 2:
            # The initial discovery and index fit the budget; this is the
            # follow-up full walk for wikilink maps and it misses the deadline.
            time.sleep(1.1)
        yield from entries

    cell = {"name": "vault", "cell_type": "markdown", "watch_path": str(vault),
            "path": str(cell_path)}
    monkeypatch.setattr(worker, "discover_watched", lambda: [cell])
    monkeypatch.setattr(worker, "walk_vault", deadline_then_complete_walk)
    monkeypatch.setattr(worker, "_index_file", lambda _db, _entry: True)
    monkeypatch.setattr(worker, "resolve_all_wikilinks",
                        lambda _db, fresh, aliases: resolved.append([e.rel_path for e in fresh]) or (0, 0))
    monkeypatch.setattr(worker, "GRAPH_STALENESS_THRESHOLD", 10_000)
    monkeypatch.setattr(worker, "_last_vault_scan", time.monotonic() - 10_000)
    monkeypatch.setattr(worker, "_size_cache", {"vault": {}})
    monkeypatch.setattr(worker, "_hash_cache", {"vault": {}})
    monkeypatch.setattr(worker, "_change_counts", {"vault": 0})

    bounded = worker.scan_markdown_cells(deadline=time.time() + 1)
    assert bounded["indexed"] == 1
    assert bounded.get("deadline_hit", 0) >= 1
    assert resolved == []
    db = sqlite3.connect(cell_path)
    assert db.execute(
        "SELECT value FROM _meta WHERE key='wikilinks_pending:markdown'"
    ).fetchone()[0] == '1'
    db.close()

    # Simulate a process restart: in-memory caches vanish, but the cell's
    # durable pending receipt drives one complete retry immediately.
    monkeypatch.setattr(worker, "_size_cache", {})
    monkeypatch.setattr(worker, "_hash_cache", {})
    monkeypatch.setattr(worker, "_change_counts", {})
    monkeypatch.setattr(worker, "_last_vault_scan", time.monotonic() - 10_000)
    worker.scan_markdown_cells(deadline=None)
    assert resolved == [[note.name]]
    db = sqlite3.connect(cell_path)
    assert db.execute(
        "SELECT value FROM _meta WHERE key='wikilinks_pending:markdown'"
    ).fetchone() is None
    db.close()

    worker.scan_markdown_cells(deadline=None)
    assert resolved == [[note.name]], "completed pending work must not resolve twice"
