from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest


def _embed(texts, batch_size=64):
    return np.tile(np.array([[1.0, 0.0, 0.0, 0.0]], dtype=np.float32), (len(texts), 1))


def _cell(tmp_path):
    from flex.modules.fs.compile.schema import FILESYSTEM_SCHEMA_DDL
    from flex.sdk import create

    db = create(
        "refresh_test", "refresh test", cell_type="filesystem",
        schema=FILESYSTEM_SCHEMA_DDL, db_path=tmp_path / "refresh.db",
    )
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embed','true')")
    db.execute("INSERT OR REPLACE INTO _meta VALUES('obsidian','false')")
    db.execute("INSERT OR REPLACE INTO _meta VALUES('vec:model','nomic-v1.5-fp32')")
    db.execute("INSERT OR REPLACE INTO _meta VALUES('vec:serve_dim','256')")
    db.commit()
    return db


def test_reconcile_handles_create_modify_empty_restore_delete_and_kind_change(tmp_path):
    from flex.modules.fs.compile.worker import reconcile_cell

    root = tmp_path / "root"
    root.mkdir()
    path = root / "item.txt"
    path.write_text("first")
    db = _cell(tmp_path)
    cache = {}

    assert reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)["indexed"] == 1
    path.write_text("second")
    assert reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)["indexed"] == 1
    assert db.execute("SELECT content FROM _raw_chunks").fetchone()[0] == "second"

    path.write_text("")
    assert reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)["empty"] == 1
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 0

    path.write_text("restored")
    assert reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)["indexed"] == 1
    path.unlink()
    stats = reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)
    assert stats["deleted"] == 1
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 0
    db.close()


def test_cold_reconcile_hashes_against_durable_state_and_catches_offline_edit(tmp_path):
    from flex.modules.fs.compile.worker import reconcile_cell

    root = tmp_path / "root"
    root.mkdir()
    path = root / "same.txt"
    path.write_text("AAAA")
    db = _cell(tmp_path)
    reconcile_cell(db, root, embed_fn=_embed, process_cache={})
    old = path.stat()

    # Same byte length and restored mtime defeats a stat-only skip; only the
    # periodic full verify can see it, so age the verify stamp.
    path.write_text("BBBB")
    os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
    db.execute("UPDATE _meta SET value='0' WHERE key='fs:last_full_verify'")
    db.commit()
    stats = reconcile_cell(db, root, embed_fn=_embed, process_cache={})

    assert stats["indexed"] == 1
    assert db.execute("SELECT content FROM _raw_chunks").fetchone()[0] == "BBBB"
    db.close()


def test_process_cache_cannot_suppress_missing_durable_state(tmp_path):
    from flex.modules.fs.compile.worker import reconcile_cell

    root = tmp_path / "root"
    root.mkdir()
    path = root / "same.txt"
    path.write_text("content")
    stat = path.stat()
    cache = {"same.txt": f"{stat.st_size}:{stat.st_mtime_ns}"}
    db = _cell(tmp_path)

    stats = reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)

    assert stats["indexed"] == 1
    assert db.execute("SELECT content FROM _raw_chunks").fetchone()[0] == "content"
    db.close()


def test_refresh_failure_preserves_last_good_rows_and_reports_failure(tmp_path):
    from flex.modules.fs.compile.worker import FilesystemRefreshError, reconcile_cell

    root = tmp_path / "root"
    root.mkdir()
    path = root / "item.txt"
    path.write_text("good")
    db = _cell(tmp_path)
    reconcile_cell(db, root, embed_fn=_embed, process_cache={})
    before = db.execute("SELECT content FROM _raw_chunks").fetchone()[0]
    path.write_text("changed")

    def broken(_texts, batch_size=64):
        raise RuntimeError("model unavailable")

    with pytest.raises(FilesystemRefreshError, match="model unavailable"):
        reconcile_cell(db, root, embed_fn=broken, process_cache={})

    assert db.execute("SELECT content FROM _raw_chunks").fetchone()[0] == before
    db.close()


def test_reconcile_preserves_last_good_when_known_source_is_unreadable(
    monkeypatch, tmp_path,
):
    import flex.modules.fs.compile.worker as worker

    root = tmp_path / "root"
    root.mkdir()
    path = root / "opaque"
    path.write_text("last good")
    db = _cell(tmp_path)
    worker.reconcile_cell(db, root, embed_fn=_embed, process_cache={})

    monkeypatch.setattr(worker, "walk_files", lambda *_args, **_kwargs: iter(()))
    original_open = Path.open

    def fail_source_open(self, *args, **kwargs):
        if self == path:
            raise PermissionError("permission denied")
        return original_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", fail_source_open)

    with pytest.raises(worker.FilesystemRefreshError, match="permission denied"):
        worker.reconcile_cell(db, root, embed_fn=_embed, process_cache={})

    assert db.execute("SELECT content FROM _raw_chunks").fetchone()[0] == "last good"
    assert db.execute(
        "SELECT source_state FROM _filesystem_source_state"
    ).fetchone()[0] == "indexed"
    db.close()


def test_targeted_event_uses_same_writer_and_revalidates_root(tmp_path):
    from flex.modules.fs.compile.worker import drain_paths

    root = tmp_path / "root"
    root.mkdir()
    inside = root / "inside.txt"
    inside.write_text("inside")
    outside = tmp_path / "outside.txt"
    outside.write_text("outside")
    db = _cell(tmp_path)

    stats = drain_paths(db, root, [inside, outside], embed_fn=_embed)
    assert stats == {
        "indexed": 1, "empty": 0, "unchanged": 0, "skipped": 1, "deleted": 0,
    }
    assert db.execute("SELECT source_id FROM _raw_sources").fetchone()[0] == "inside.txt"
    db.close()


def test_public_invalidation_drainer_routes_watched_filesystem_cells(
    monkeypatch, tmp_path,
):
    import flex.registry as registry
    import flex.modules.fs.compile.index as fs_index
    from flex.modules.fs.compile.worker import (
        drain_filesystem_invalidations, reconcile_cell,
    )

    root = tmp_path / "root"
    root.mkdir()
    path = root / "item.txt"
    path.write_text("before")
    db = _cell(tmp_path)
    reconcile_cell(db, root, embed_fn=_embed, process_cache={})
    db_path = db.execute("PRAGMA database_list").fetchone()[2]
    db.close()
    path.write_text("after")

    monkeypatch.setattr(fs_index, "_resolve_embedder", lambda _conn: _embed)
    monkeypatch.setattr(registry, "list_cells", lambda: [{
        "name": "refresh_test", "path": db_path, "cell_type": "filesystem",
        "lifecycle": "watch", "active": 1, "watch_path": str(root),
    }])
    receipts = []
    monkeypatch.setattr(
        registry, "mark_refresh_started",
        lambda name, **kwargs: receipts.append(("started", name)),
    )
    monkeypatch.setattr(
        registry, "mark_refresh_committed",
        lambda name, **kwargs: receipts.append(("committed", name)),
    )
    monkeypatch.setattr(
        registry, "mark_refresh_failed",
        lambda name, error, **kwargs: receipts.append(("failed", name)),
    )

    stats = drain_filesystem_invalidations([
        SimpleNamespace(cell_name="refresh_test", source_path=path),
    ])

    assert stats == {"indexed": 1, "skipped": 0, "failed": 0}
    assert receipts == [("started", "refresh_test"), ("committed", "refresh_test")]
    check = sqlite3.connect(db_path)
    assert check.execute("SELECT content FROM _raw_chunks").fetchone()[0] == "after"
    check.close()


def test_generic_event_and_reconciliation_publish_the_same_full_state_receipt(
    monkeypatch, tmp_path,
):
    """The daemon's generic event lane and filesystem reconciliation describe
    one committed projection. A one-path or unchanged event cannot replace the
    full-state receipt with a subset digest."""
    import flex.registry as registry
    import flex.modules.engines as engines
    import flex.modules.fs.compile.worker as worker

    root = tmp_path / "root"
    root.mkdir()
    changed = root / "changed.txt"
    changed.write_text("before")
    (root / "stable.txt").write_text("stable")
    db = _cell(tmp_path)
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embed','false')")
    db.commit()
    db_path = db.execute("PRAGMA database_list").fetchone()[2]
    db.close()
    cell = {
        "name": "refresh_test", "path": db_path,
        "cell_type": "filesystem", "lifecycle": "watch", "active": 1,
        "watch_path": str(root), "corpus_path": str(root),
        "refresh_pending": 0, "reconciliation_required": 0,
    }
    monkeypatch.setattr(registry, "list_cells", lambda: [cell])
    monkeypatch.setattr(worker, "_process_cache", {})
    committed = []
    monkeypatch.setattr(registry, "mark_refresh_started", lambda *a, **k: None)
    monkeypatch.setattr(registry, "mark_refresh_failed", lambda *a, **k: None)
    monkeypatch.setattr(
        registry, "mark_refresh_committed",
        lambda name, **kw: committed.append((name, kw)),
    )

    assert worker.scan_filesystem_cells()["indexed"] == 2
    initial = committed[-1]
    changed.write_text("after")
    event = SimpleNamespace(cell_name="refresh_test", source_path=changed)
    assert engines.drain_corpus_paths([event])["indexed"] == 1
    event_receipt = committed[-1]
    assert event_receipt != initial

    check = sqlite3.connect(db_path)
    signature, high_water = worker._state_signature(check)
    check.close()
    assert event_receipt == (
        "refresh_test",
        {"source_signature": signature, "source_high_water": high_water},
    )

    worker.scan_filesystem_cells()
    assert committed[-1] == event_receipt
    assert engines.drain_corpus_paths([event])["indexed"] == 0
    assert committed[-1] == event_receipt


def test_explicit_candidate_never_walks_root_and_fully_embeds_large_document(
    monkeypatch, tmp_path,
):
    import flex.modules.fs.compile.worker as worker

    root = tmp_path / "root"
    root.mkdir()
    declared = root / "declared.md"
    declared.write_text("\n".join(
        f"# Section {index}\n\n" + ("substantial body " * 80)
        for index in range(130)
    ))
    (root / "neighbor.md").write_text("# Neighbor\n\nMust not be discovered.\n")
    db = _cell(tmp_path)
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_model',?)", (
        "nomic-embed-text-v1.5-fp32",
    ))
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_dim','768')")
    db.commit()
    calls = []
    link_passes = []
    resolve_wikilinks = worker.refresh_wikilinks

    def embed(texts, batch_size=64):
        calls.append((len(texts), batch_size))
        return np.tile(
            np.ones((1, 768), dtype=np.float32) / np.sqrt(768),
            (len(texts), 1),
        )

    def resolve_once(conn):
        link_passes.append(True)
        resolve_wikilinks(conn)

    monkeypatch.setattr(
        worker, "walk_files",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("explicit candidate widened to a root walk")
        ),
    )
    monkeypatch.setattr(
        worker, "refresh_wikilinks",
        resolve_once,
    )

    result = worker.build_explicit_candidate(
        db, root, [declared], embed_fn=embed, embed_batch_chunks=32,
    )

    assert result.stats["indexed"] == 1
    assert result.profile.sources == 1
    assert result.profile.chunks == 130
    assert result.profile.fts_rows == 130
    assert result.profile.embedded_chunks == 130
    assert result.profile.embedded_sources == 1
    assert result.profile.vector_bytes == 768 * 4
    assert calls == [(32, 64), (32, 64), (32, 64), (32, 64), (2, 64)]
    assert link_passes == [True]
    assert [tuple(row) for row in db.execute(
        "SELECT source_id FROM sources"
    ).fetchall()] == [("declared.md",)]
    assert db.execute(
        "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
    ).fetchone()[0] == 0
    db.close()


def test_explicit_candidate_batches_chunks_across_documents(tmp_path):
    from flex.modules.fs.compile.worker import build_explicit_candidate

    root = tmp_path / "root"
    root.mkdir()
    paths = []
    for index in range(10):
        path = root / f"document-{index}.md"
        path.write_text(f"# Document {index}\n\n" + ("body " * (index + 1)))
        paths.append(path)
    db = _cell(tmp_path)
    calls = []
    events = []

    def embed(texts, batch_size=64):
        calls.append(([len(text) for text in texts], batch_size))
        return np.tile(
            np.ones((1, 768), dtype=np.float32) / np.sqrt(768),
            (len(texts), 1),
        )

    result = build_explicit_candidate(
        db,
        root,
        paths,
        embed_fn=embed,
        embed_batch_chunks=4,
        sidecar_callback=lambda _conn, event: events.append(event),
    )

    assert [len(lengths) for lengths, _batch_size in calls] == [4, 4, 2]
    assert all(lengths == sorted(lengths) for lengths, _batch_size in calls)
    assert result.stats["indexed"] == 10
    assert result.profile.sources == result.profile.chunks == 10
    assert result.profile.embedded_sources == result.profile.embedded_chunks == 10
    assert [event.status for event in events] == ["indexed"] * 10
    assert db.execute(
        "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
    ).fetchone()[0] == 0
    db.close()


def test_explicit_candidate_resumes_after_failed_embedding_window(tmp_path):
    from flex.modules.fs.compile.worker import (
        FilesystemRefreshError, build_explicit_candidate,
    )

    root = tmp_path / "root"
    root.mkdir()
    paths = []
    for index in range(6):
        path = root / f"resume-{index}.md"
        path.write_text(f"# Resume {index}\n\nCandidate body {index}.\n")
        paths.append(path)
    db = _cell(tmp_path)
    db.execute(
        "CREATE TABLE candidate_receipts("
        "source_id TEXT PRIMARY KEY,status TEXT,generation INTEGER)"
    )
    db.commit()

    def receipt(conn, event):
        conn.execute(
            "INSERT OR REPLACE INTO candidate_receipts VALUES(?,?,?)",
            (event.source_id, event.status, event.accepted_generation),
        )

    failed_calls = []

    def fail_second_window(texts, batch_size=64):
        failed_calls.append(len(texts))
        if len(failed_calls) == 2:
            raise RuntimeError("injected candidate embedding failure")
        return np.tile(
            np.ones((1, 768), dtype=np.float32) / np.sqrt(768),
            (len(texts), 1),
        )

    with pytest.raises(FilesystemRefreshError, match="candidate embedding batch failed"):
        build_explicit_candidate(
            db,
            root,
            paths,
            embed_fn=fail_second_window,
            embed_batch_chunks=2,
            sidecar_callback=receipt,
        )

    assert failed_calls == [2, 2]
    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 2
    assert db.execute("SELECT COUNT(*) FROM candidate_receipts").fetchone()[0] == 2

    resumed_calls = []

    def resume_embed(texts, batch_size=64):
        resumed_calls.append(len(texts))
        return np.tile(
            np.ones((1, 768), dtype=np.float32) / np.sqrt(768),
            (len(texts), 1),
        )

    result = build_explicit_candidate(
        db,
        root,
        paths,
        embed_fn=resume_embed,
        embed_batch_chunks=2,
        sidecar_callback=receipt,
    )

    assert resumed_calls == [2, 2]
    assert result.stats["unchanged"] == 2
    assert result.stats["indexed"] == 4
    assert result.profile.sources == result.profile.chunks == 6
    assert {tuple(row) for row in db.execute(
        "SELECT status,COUNT(*) FROM candidate_receipts GROUP BY status"
    )} == {("unchanged", 2), ("indexed", 4)}
    assert {tuple(row) for row in db.execute(
        "SELECT accepted_generation FROM _filesystem_source_state"
    )} == {(1,)}
    db.close()


def test_explicit_candidate_rejects_invalid_declaration_before_any_write(tmp_path):
    from flex.modules.fs.compile.worker import FilesystemRefreshError, build_explicit_candidate

    root = tmp_path / "root"
    root.mkdir()
    valid = root / "valid.md"
    valid.write_text("# Valid\n\nBody.\n")
    db = _cell(tmp_path)

    with pytest.raises(FilesystemRefreshError, match="missing.md"):
        build_explicit_candidate(
            db, root, [valid, root / "missing.md"], embed_fn=_embed,
        )

    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM _filesystem_source_state").fetchone()[0] == 0
    db.close()


def test_explicit_empty_set_prunes_candidate_without_discovering_neighbors(
    monkeypatch, tmp_path,
):
    import flex.modules.fs.compile.worker as worker

    root = tmp_path / "root"
    root.mkdir()
    path = root / "old.md"
    path.write_text("# Old\n\nPreviously selected.\n")
    db = _cell(tmp_path)
    worker.reconcile_cell(db, root, embed_fn=_embed, process_cache={})
    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 1
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_model',?)", (
        "nomic-embed-text-v1.5-fp32",
    ))
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_dim','4')")
    db.commit()
    monkeypatch.setattr(
        worker, "walk_files",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("explicit empty set widened to a root walk")
        ),
    )

    result = worker.build_explicit_candidate(
        db,
        root,
        (),
        embed_fn=_embed,
        expected_storage_dim=4,
    )

    assert result.stats["deleted"] == 1
    assert result.profile.sources == result.profile.chunks == 0
    assert db.execute("SELECT COUNT(*) FROM _filesystem_source_state").fetchone()[0] == 0
    db.close()


def test_warm_reconcile_cannot_skip_a_stale_document_profile(tmp_path):
    from flex.modules.fs.compile.schema import DOCUMENT_PROFILE_VERSION
    from flex.modules.fs.compile.worker import reconcile_cell

    root = tmp_path / "root"
    root.mkdir()
    path = root / "profile.md"
    path.write_text("---\nrepo: /canonical/repo\n---\n# Profile\n\nBody.\n")
    db = _cell(tmp_path)
    cache = {}
    assert reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)["indexed"] == 1
    db.execute("DELETE FROM _fields_frontmatter")
    db.execute("UPDATE _filesystem_source_state SET profile_version=1")
    db.commit()

    stats = reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)

    assert stats["indexed"] == 1
    assert tuple(db.execute(
        "SELECT field_key,field_value FROM _fields_frontmatter"
    ).fetchone()) == ("repo", '"/canonical/repo"')
    assert db.execute(
        "SELECT profile_version FROM _filesystem_source_state"
    ).fetchone()[0] == DOCUMENT_PROFILE_VERSION
    db.close()


def test_sidecar_callback_bypasses_process_cache_for_unchanged_receipt(tmp_path):
    from flex.modules.fs.compile.worker import reconcile_cell

    root = tmp_path / "root"
    root.mkdir()
    path = root / "receipt.md"
    path.write_text("# Receipt\n\nStable body.\n")
    db = _cell(tmp_path)
    cache = {}
    assert reconcile_cell(db, root, embed_fn=_embed, process_cache=cache)["indexed"] == 1
    db.execute("CREATE TABLE receipts(source_id TEXT PRIMARY KEY,status TEXT)")
    db.commit()

    def receipt(conn, event):
        conn.execute(
            "INSERT OR REPLACE INTO receipts VALUES(?,?)",
            (event.source_id, event.status),
        )

    stats = reconcile_cell(
        db, root, embed_fn=_embed, process_cache=cache,
        sidecar_callback=receipt,
    )

    assert stats["unchanged"] == 1
    assert stats["skipped"] == 0
    assert tuple(db.execute("SELECT * FROM receipts").fetchone()) == (
        "receipt.md", "unchanged",
    )
    db.close()


def test_explicit_candidate_fails_closed_on_declared_vector_width(tmp_path):
    from flex.modules.fs.compile.schema import DocumentProfileError
    from flex.modules.fs.compile.worker import build_explicit_candidate

    root = tmp_path / "root"
    root.mkdir()
    path = root / "wrong-width.md"
    path.write_text("# Wrong width\n\nCandidate must not validate.\n")
    db = _cell(tmp_path)
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_model',?)", (
        "nomic-embed-text-v1.5-fp32",
    ))
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_dim','768')")
    db.commit()

    with pytest.raises(DocumentProfileError, match="blob width"):
        build_explicit_candidate(db, root, [path], embed_fn=_embed)

    # The failed database is a private candidate.  Its partial rows are never
    # evidence of activation and must be discarded by the caller.
    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 1
    db.close()


def test_document_vector_contract_never_launders_conflicting_metadata(tmp_path):
    from flex.modules.fs.compile.schema import (
        DocumentProfileError, ensure_document_vector_contract,
        validate_document_profile,
    )

    db = _cell(tmp_path)
    db.execute("INSERT OR REPLACE INTO _meta VALUES('vec:dtype','float64')")
    ensure_document_vector_contract(db)
    db.commit()

    assert db.execute(
        "SELECT value FROM _meta WHERE key='vec:dtype'"
    ).fetchone()[0] == "float64"
    with pytest.raises(DocumentProfileError, match="vector dtype mismatch"):
        validate_document_profile(
            db,
            expected_model="nomic-v1.5-fp32",
            expected_model_fingerprint="nomic-embed-text-v1.5-fp32",
            expected_storage_dim=768,
            expected_serve_dim=256,
        )
    db.close()


def _fail_index(*_args, **_kwargs):
    raise AssertionError("index_file called on a stat-matched file")


def test_fresh_process_skips_on_durable_state_without_hashing(tmp_path, monkeypatch):
    from flex.modules.fs.compile import worker

    root = tmp_path / "root"
    root.mkdir()
    (root / "a.md").write_text("# A\n\nBody.\n")
    (root / "b.txt").write_text("bee")
    db = _cell(tmp_path)
    assert worker.reconcile_cell(db, root, embed_fn=_embed, process_cache={})["indexed"] == 2
    assert db.execute(
        "SELECT value FROM _meta WHERE key='fs:last_full_verify'"
    ).fetchone() is not None

    monkeypatch.setattr(worker, "index_file", _fail_index)
    stats = worker.reconcile_cell(db, root, embed_fn=_embed, process_cache={})

    assert stats["skipped"] == 2
    assert stats["indexed"] == 0
    db.close()


@pytest.mark.parametrize("stamp", [None, "0", "garbage"])
def test_stale_or_missing_full_verify_forces_hashing(tmp_path, monkeypatch, stamp):
    from flex.modules.fs.compile import worker

    root = tmp_path / "root"
    root.mkdir()
    (root / "a.txt").write_text("aaa")
    db = _cell(tmp_path)
    worker.reconcile_cell(db, root, embed_fn=_embed, process_cache={})
    if stamp is None:
        db.execute("DELETE FROM _meta WHERE key='fs:last_full_verify'")
    else:
        db.execute("UPDATE _meta SET value=? WHERE key='fs:last_full_verify'", (stamp,))
    db.commit()

    calls = []
    real = worker.index_file
    monkeypatch.setattr(
        worker, "index_file",
        lambda *a, **k: calls.append(1) or real(*a, **k),
    )
    stats = worker.reconcile_cell(db, root, embed_fn=_embed, process_cache={})

    assert calls == [1]
    assert stats["unchanged"] == 1
    assert float(db.execute(
        "SELECT value FROM _meta WHERE key='fs:last_full_verify'"
    ).fetchone()[0]) > 1_000_000
    db.close()


def test_walk_files_file_kinds_rejects_before_stat(tmp_path, monkeypatch):
    from flex.modules.fs.compile import walker

    (tmp_path / "n.md").write_text("# n")
    (tmp_path / "c.py").write_text("x=1")
    (tmp_path / "t.txt").write_text("t")
    seen = []
    real = walker.entry_for_path
    monkeypatch.setattr(
        walker, "entry_for_path",
        lambda root, path, **kw: seen.append(path.name) or real(root, path, **kw),
    )
    kinds = [e.rel_path for e in walker.walk_files(tmp_path, file_kinds=("markdown",))]

    assert kinds == ["n.md"]
    assert seen == ["n.md"]


def test_filesystem_scan_takes_no_deadline(monkeypatch):
    """Guard the doctrine: reconcile_cell must never be handed a deadline.

    A truncated walk would read as mass deletion. If someone later 'bounds' this
    scan the way the others are bounded, this test should stop them.
    """
    import inspect
    import flex.modules.fs.compile.worker as fsw
    sig = inspect.signature(fsw.scan_filesystem_cells)
    assert "deadline" not in sig.parameters, (
        "scan_filesystem_cells must not take a deadline: it is the delete "
        "authority, and a walk cut short reads as 'everything unseen was "
        "deleted'. Run it less often instead.")
