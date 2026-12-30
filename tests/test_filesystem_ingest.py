from __future__ import annotations

import sqlite3
from pathlib import Path

import numpy as np
import pytest


def _mixed_tree(tmp_path: Path) -> Path:
    root = tmp_path / "mixed"
    root.mkdir()
    (root / "notes.md").write_text(
        "---\ntags: [Project]\naliases: [Home]\n---\n"
        "# Notes\nStatus:: active\nSee [[Other]].\n\n## Detail\n"
        + ("Useful prose about filesystem compilation and retrieval. " * 20)
        + "\n"
    )
    (root / "app.py").write_text(
        "import os\nfrom pathlib import Path\n\n"
        "def helper():\n    return Path.cwd()\n\n"
        "def run():\n    return helper()\n"
    )
    (root / "web.ts").write_text(
        "import {x} from './dep';\nexport function render() { return x(); }\n"
    )
    (root / "readme.txt").write_text("generic searchable text\n")
    (root / "settings.json").write_text('{"enabled": true}\n')
    (root / "empty.txt").write_text("")
    (root / "blob.bin").write_bytes(b"\x00\x01\x02\xff")
    (root / ".flexchunk.json").write_text('{"split": "flat"}\n')
    (root / "node_modules").mkdir()
    (root / "node_modules" / "junk.js").write_text("function junk() {}\n")
    return root


def test_walker_routes_a_mixed_tree_and_prunes_configuration(tmp_path):
    from flex.modules.fs.compile.walker import walk_files

    root = _mixed_tree(tmp_path)
    entries = list(walk_files(root))
    by_name = {entry.path.name: entry for entry in entries}

    assert set(by_name) == {
        "notes.md", "app.py", "web.ts", "readme.txt", "settings.json", "empty.txt"
    }
    assert by_name["notes.md"].file_kind == "markdown"
    assert by_name["app.py"].file_kind == "code"
    assert by_name["readme.txt"].file_kind == "text"
    assert "blob.bin" not in by_name
    assert "junk.js" not in by_name
    assert ".flexchunk.json" not in by_name


def test_only_the_skip_setting_leaves_anything_out(tmp_path, set_setting):
    """A folder that is called by a word, and a large file, are read like any other."""
    from flex.modules.code.files import walk as _walk_code
    from flex.modules.fs.compile.walker import entry_for_path, walk_files

    root = tmp_path / "root"
    for name in ("build/a.md", "out/b.md", "target/c.md", "node_modules/d.md", ".git/e.md", "build/f.py", "g.min.js"):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text("x = 1\n")
    (root / "large.md").write_text("word " * 300_000)
    walked = lambda: {e.rel_path for e in walk_files(root)}

    assert walked() == {"build/a.md", "out/b.md", "target/c.md", "build/f.py", "g.min.js", "large.md"}
    assert {p.name for p in _walk_code(root)} == set()          # code adds build and minified files

    set_setting("skip", {"everywhere": ["out", "*.min.js"]})
    assert walked() == {"build/a.md", "target/c.md", "node_modules/d.md", ".git/e.md", "build/f.py", "large.md"}
    for name in ("out/b.md", "build/a.md"):                    # one file, and a whole walk, agree
        assert (entry_for_path(root, root / name) is not None) == (name in walked())
    assert {p.name for p in _walk_code(root)} == {"f.py"}


def test_walker_never_follows_a_symlink_outside_the_root(tmp_path):
    from flex.modules.fs.compile.walker import walk_files

    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("outside")
    try:
        (root / "escape").symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")

    assert list(walk_files(root)) == []


def test_extract_markdown_code_generic_empty_and_degraded(tmp_path):
    from flex.modules.fs.compile.extract import extract_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = _mixed_tree(tmp_path)

    markdown = extract_file(entry_for_path(root, root / "notes.md"))
    assert markdown.status == "indexed"
    assert markdown.file_kind == "markdown"
    assert len(markdown.chunks) >= 2
    assert markdown.markdown is not None
    assert "project" in markdown.markdown.tags
    assert "Home" in markdown.markdown.aliases
    assert any(
        field.key == "status" and field.value == "active" for field in markdown.fields
    )
    assert "Other" in markdown.wikilinks

    code = extract_file(entry_for_path(root, root / "app.py"))
    assert code.status == "indexed"
    assert {symbol.name for symbol in code.symbols} >= {"helper", "run"}
    assert any(call.callee_name == "helper" for call in code.calls)
    assert ("os", None) in code.imports
    assert ("pathlib", "Path") in code.imports

    generic = extract_file(entry_for_path(root, root / "readme.txt"))
    assert generic.status == "indexed"
    assert generic.chunks[0].content == "generic searchable text\n"

    empty = extract_file(entry_for_path(root, root / "empty.txt"))
    assert empty.status == "empty"
    assert empty.chunks == ()

    broken_path = root / "broken.py"
    broken_path.write_text("def broken(:\n    still here\n")
    degraded = extract_file(entry_for_path(root, broken_path))
    assert degraded.status == "indexed"
    assert degraded.extraction_state == "degraded"
    assert "def broken" in "".join(chunk.content for chunk in degraded.chunks)


def test_markdown_heading_jump_uses_nearest_shallower_parent(tmp_path):
    from flex.modules.fs.compile.extract import extract_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = tmp_path / "root"
    root.mkdir()
    path = root / "jump.md"
    path.write_text(
        "# Parent\n\n" + ("parent body " * 80)
        + "\n\n### Child\n\n" + ("child body " * 80) + "\n"
    )

    result = extract_file(entry_for_path(root, path))
    parent = next(chunk for chunk in result.chunks if chunk.section_title == "Parent")
    child = next(chunk for chunk in result.chunks if chunk.section_title == "Child")

    assert child.container_id == parent.id


def test_filesystem_schema_has_one_common_type_layer():
    from flex.modules.fs.compile.schema import FILESYSTEM_SCHEMA_DDL

    db = sqlite3.connect(":memory:")
    db.executescript(
        "CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT NOT NULL, embedding BLOB);"
        "CREATE TABLE _raw_sources(source_id TEXT PRIMARY KEY, title TEXT, embedding BLOB);"
        "CREATE TABLE _edges_source(chunk_id TEXT PRIMARY KEY, source_id TEXT NOT NULL);"
        "CREATE TABLE _edges_tree(id TEXT, parent_id TEXT, relation TEXT, depth INTEGER);"
        "CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT);"
        "CREATE TABLE _presets(name TEXT PRIMARY KEY, description TEXT, params TEXT, sql TEXT);"
    )
    db.executescript(FILESYSTEM_SCHEMA_DDL)
    tables = {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}

    assert {
        "_types_filesystem", "_filesystem_source_state", "_types_markdown_source",
        "_symbols", "_edges_call", "_edges_import", "_fields_inline",
        "_fields_frontmatter",
        "_edges_wikilink", "_edges_wikilink_unresolved", "_edges_fs_identity",
    } <= tables
    assert {"accepted_generation", "profile_version"} <= {
        row[1] for row in db.execute("PRAGMA table_info(_filesystem_source_state)")
    }
    assert "_types_instant" not in tables
    assert "_types_markdown" not in tables
    assert "_types_docpac" not in tables


def _cell(tmp_path):
    from flex.sdk import create
    from flex.modules.fs.compile.schema import FILESYSTEM_SCHEMA_DDL

    db = create(
        "mixed_test", "mixed test", cell_type="filesystem",
        schema=FILESYSTEM_SCHEMA_DDL, db_path=tmp_path / "cell.db",
    )
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embed','true')")
    db.execute("INSERT OR REPLACE INTO _meta VALUES('vec:model','nomic-v1.5-fp32')")
    db.execute("INSERT OR REPLACE INTO _meta VALUES('vec:serve_dim','256')")
    db.commit()
    return db


def _fake_embed(texts, batch_size=64):
    rows = []
    for text in texts:
        seed = float((sum(text.encode()) % 7) + 1)
        vec = np.array([seed, 2.0, 3.0, 4.0], dtype=np.float32)
        rows.append(vec / np.linalg.norm(vec))
    return np.vstack(rows)


def test_writer_indexes_mixed_rows_and_skips_same_hash(tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = _mixed_tree(tmp_path)
    db = _cell(tmp_path)
    calls = []

    def embed(texts, batch_size=64):
        calls.append(tuple(texts))
        return _fake_embed(texts, batch_size)

    outcome = index_file(db, entry_for_path(root, root / "app.py"), embed_fn=embed)
    assert outcome.status == "indexed"
    assert db.execute("SELECT COUNT(*) FROM _symbols").fetchone()[0] >= 2
    assert db.execute("SELECT COUNT(*) FROM _edges_call").fetchone()[0] >= 1
    assert db.execute("SELECT length(embedding) FROM _raw_chunks LIMIT 1").fetchone()[0] == 16
    assert db.execute("SELECT length(embedding) FROM _raw_sources").fetchone()[0] == 16

    again = index_file(db, entry_for_path(root, root / "app.py"), embed_fn=embed)
    assert again.status == "unchanged"
    assert len(calls) == 1
    db.close()


def test_writer_enforces_l2_vector_contract(tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = _mixed_tree(tmp_path)
    db = _cell(tmp_path)

    def unnormalized(texts, batch_size=64):
        del batch_size
        return np.tile(
            np.array([[3.0, 4.0, 0.0, 0.0]], dtype=np.float32),
            (len(texts), 1),
        )

    index_file(
        db, entry_for_path(root, root / "readme.txt"), embed_fn=unnormalized,
    )
    chunk = np.frombuffer(
        db.execute("SELECT embedding FROM _raw_chunks").fetchone()[0],
        dtype=np.float32,
    )
    source = np.frombuffer(
        db.execute("SELECT embedding FROM _raw_sources").fetchone()[0],
        dtype=np.float32,
    )
    assert np.linalg.norm(chunk) == pytest.approx(1.0)
    assert np.linalg.norm(source) == pytest.approx(1.0)
    db.close()


def test_writer_empty_replaces_stale_rows_and_restore_works(tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = _mixed_tree(tmp_path)
    path = root / "readme.txt"
    db = _cell(tmp_path)
    assert index_file(db, entry_for_path(root, path), embed_fn=_fake_embed).status == "indexed"
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 1

    path.write_text("")
    assert index_file(db, entry_for_path(root, path), embed_fn=_fake_embed).status == "empty"
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 0
    assert db.execute(
        "SELECT source_state FROM _filesystem_source_state WHERE source_id='readme.txt'"
    ).fetchone()[0] == "empty"

    path.write_text("restored searchable text")
    assert index_file(db, entry_for_path(root, path), embed_fn=_fake_embed).status == "indexed"
    assert "restored" in db.execute("SELECT content FROM _raw_chunks").fetchone()[0]
    db.close()


def test_publication_marker_holds_last_good_until_commit_event(tmp_path):
    from flex.modules.fs.compile.worker import drain_paths, reconcile_cell

    root = tmp_path / "wiki"
    root.mkdir()
    page = root / "runtime.md"
    page.write_text("# Runtime\n\nOld complete snapshot.\n")
    db = _cell(tmp_path)
    reconcile_cell(db, root, embed_fn=_fake_embed, process_cache={})
    assert "Old complete" in db.execute("SELECT content FROM _raw_chunks").fetchone()[0]

    marker = root / ".publishing"
    marker.write_text("in progress\n")
    page.write_text("# Runtime\n\nNew complete snapshot.\n")
    held = drain_paths(db, root, [page], embed_fn=_fake_embed)
    assert held["skipped"] == 1
    assert "Old complete" in db.execute("SELECT content FROM _raw_chunks").fetchone()[0]

    marker.unlink()
    committed = drain_paths(db, root, [marker], embed_fn=_fake_embed)
    assert committed["indexed"] == 1
    assert "New complete" in db.execute("SELECT content FROM _raw_chunks").fetchone()[0]
    db.close()


def test_writer_rolls_back_to_last_good_source_on_write_failure(tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = _mixed_tree(tmp_path)
    path = root / "readme.txt"
    db = _cell(tmp_path)
    index_file(db, entry_for_path(root, path), embed_fn=_fake_embed)
    before = db.execute("SELECT id,content FROM _raw_chunks").fetchall()
    before_state = db.execute(
        "SELECT content_hash FROM _filesystem_source_state WHERE source_id='readme.txt'"
    ).fetchone()[0]
    db.execute(
        "CREATE TRIGGER fail_fs_type BEFORE INSERT ON _types_filesystem "
        "BEGIN SELECT RAISE(ABORT, 'forced writer failure'); END"
    )
    db.commit()
    path.write_text("new content that must not partially publish")

    with pytest.raises(sqlite3.IntegrityError, match="forced writer failure"):
        index_file(db, entry_for_path(root, path), embed_fn=_fake_embed)

    assert db.execute("SELECT id,content FROM _raw_chunks").fetchall() == before
    assert db.execute(
        "SELECT content_hash FROM _filesystem_source_state WHERE source_id='readme.txt'"
    ).fetchone()[0] == before_state
    db.close()


def test_stale_prepared_replacement_and_removal_cannot_overwrite_new_generation(
    tmp_path,
):
    from flex.modules.fs.compile.index import (
        PublicationConflict, delete_source, index_file,
    )
    from flex.modules.fs.compile.walker import entry_for_path

    root = tmp_path / "root"
    root.mkdir()
    path = root / "generation.txt"
    path.write_text("accepted generation one")
    db = _cell(tmp_path)
    index_file(db, entry_for_path(root, path), embed_fn=_fake_embed)
    old_body = db.execute("SELECT content FROM _raw_chunks").fetchone()[0]
    db_path = db.execute("PRAGMA database_list").fetchone()[2]
    path.write_text("stale prepared replacement")

    def advance_generation_while_embedding(texts, batch_size=64):
        other = sqlite3.connect(db_path)
        other.execute(
            "UPDATE _filesystem_source_state "
            "SET accepted_generation=accepted_generation+1 "
            "WHERE source_id='generation.txt'"
        )
        other.commit()
        other.close()
        return _fake_embed(texts, batch_size=batch_size)

    with pytest.raises(PublicationConflict, match="expected 1, found 2"):
        index_file(
            db, entry_for_path(root, path),
            embed_fn=advance_generation_while_embedding,
        )
    assert db.execute("SELECT content FROM _raw_chunks").fetchone()[0] == old_body
    assert db.execute(
        "SELECT accepted_generation FROM _filesystem_source_state"
    ).fetchone()[0] == 2

    with pytest.raises(PublicationConflict, match="expected 1, found 2"):
        delete_source(db, "generation.txt", expected_generation=1)
    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 1
    db.close()


def test_obsidian_is_additive_and_resolves_links_in_production_writer(tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = _mixed_tree(tmp_path)
    (root / "Other.md").write_text("# Other\n\nDestination note.\n")
    db = _cell(tmp_path)
    for name in ("notes.md", "Other.md"):
        index_file(
            db, entry_for_path(root, root / name), embed_fn=_fake_embed, obsidian=True,
        )

    assert db.execute(
        "SELECT COUNT(*) FROM _edges_wikilink WHERE from_path='notes.md' AND to_path='Other.md'"
    ).fetchone()[0] == 1
    assert db.execute(
        "SELECT COUNT(*) FROM _fields_inline WHERE source_id='notes.md' AND field_key='alias'"
    ).fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] >= 2
    db.close()


def test_complete_frontmatter_is_canonical_ordered_and_replaced_atomically(tmp_path):
    import json

    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.schema import (
        DOCUMENT_PROFILE_VERSION, DocumentProfileError, validate_document_profile,
    )
    from flex.modules.fs.compile.walker import entry_for_path

    root = tmp_path / "root"
    root.mkdir()
    path = root / "document.md"
    path.write_text(
        "---\n"
        "repo: /home/someone/projects/thing\n"
        "repos: [/one, /two]\n"
        "empty: []\n"
        "config: {z: 2, a: true}\n"
        "nothing: null\n"
        "date: 2026-08-15\n"
        "---\n# Document\n\nBody.\n"
    )
    db = _cell(tmp_path)

    assert index_file(db, entry_for_path(root, path), embed_fn=_fake_embed).status == "indexed"
    rows = [tuple(row) for row in db.execute(
        "SELECT field_key,field_value,position FROM _fields_frontmatter "
        "ORDER BY field_key,position"
    ).fetchall()]
    assert rows == [
        ("config", '{"a":true,"z":2}', -1),
        ("date", '"2026-08-15"', -1),
        ("empty", "[]", -2),
        ("nothing", "null", -1),
        ("repo", '"/home/someone/projects/thing"', -1),
        ("repos", '"/one"', 0),
        ("repos", '"/two"', 1),
    ]
    for _key, value, _position in rows:
        json.loads(value)

    generation = db.execute(
        "SELECT accepted_generation FROM _filesystem_source_state"
    ).fetchone()[0]
    path.write_text("---\nrepo: /replacement\n---\n# Document\n\nBody.\n")
    assert index_file(db, entry_for_path(root, path), embed_fn=_fake_embed).status == "indexed"
    assert tuple(db.execute(
        "SELECT field_key,field_value,position FROM _fields_frontmatter"
    ).fetchone()) == ("repo", '"/replacement"', -1)
    assert tuple(db.execute(
        "SELECT accepted_generation,profile_version FROM _filesystem_source_state"
    ).fetchone()) == (generation + 1, DOCUMENT_PROFILE_VERSION)
    validate_document_profile(db, require_embeddings=False)
    db.execute("UPDATE _fields_frontmatter SET field_value='not-json'")
    db.commit()
    with pytest.raises(DocumentProfileError, match="invalid frontmatter JSON"):
        validate_document_profile(db, require_embeddings=False)
    db.close()


def test_curated_recovery_views_never_multiply_links_or_hide_new_files(tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path
    from flex.views import regenerate_views

    root = tmp_path / "root"
    root.mkdir()
    (root / "a.md").write_text("# A\n\n[[B]] and [[C]].\n")
    (root / "b.md").write_text("# B\n\nDestination B.\n")
    (root / "c.md").write_text("# C\n\nDestination C.\n")
    db = _cell(tmp_path)

    for name in ("a.md", "b.md"):
        index_file(db, entry_for_path(root, root / name), embed_fn=_fake_embed)
    regenerate_views(db)
    index_file(db, entry_for_path(root, root / "c.md"), embed_fn=_fake_embed)

    raw_sources = db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0]
    raw_chunks = db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
    assert db.execute("SELECT COUNT(*) FROM sources").fetchone()[0] == raw_sources == 3
    assert db.execute("SELECT COUNT(DISTINCT source_id) FROM sources").fetchone()[0] == 3
    assert db.execute("SELECT COUNT(*) FROM chunks").fetchone()[0] == raw_chunks
    assert db.execute("SELECT COUNT(DISTINCT id) FROM chunks").fetchone()[0] == raw_chunks
    assert db.execute(
        "SELECT COUNT(*) FROM _edges_wikilink_raw WHERE source_id='a.md'"
    ).fetchone()[0] == 2
    assert db.execute(
        "SELECT COUNT(*) FROM _edges_wikilink WHERE from_path='a.md'"
    ).fetchone()[0] == 2
    assert {row[0] for row in db.execute("SELECT source_id FROM sources")} == {
        "a.md", "b.md", "c.md",
    }
    db.close()


def test_provider_sidecar_callback_is_atomic_for_every_publication_status(tmp_path):
    from flex.modules.fs.compile.index import delete_source, index_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = tmp_path / "root"
    root.mkdir()
    path = root / "item.md"
    path.write_text("# Item\n\nFirst body.\n")
    empty = root / "empty.md"
    empty.write_text("")
    db = _cell(tmp_path)
    db.execute(
        "CREATE TABLE provider_sidecar("
        "source_id TEXT PRIMARY KEY,status TEXT,generation INTEGER,file_uuid TEXT)"
    )
    db.commit()
    events = []

    def publish(conn, event):
        events.append(event)
        if event.status == "removed":
            conn.execute("DELETE FROM provider_sidecar WHERE source_id=?", (event.source_id,))
        else:
            conn.execute(
                "INSERT INTO provider_sidecar VALUES(?,?,?,?) "
                "ON CONFLICT(source_id) DO UPDATE SET "
                "status=excluded.status,generation=excluded.generation,"
                "file_uuid=excluded.file_uuid",
                (
                    event.source_id, event.status, event.accepted_generation,
                    event.file_uuid,
                ),
            )

    assert index_file(
        db, entry_for_path(root, path), embed_fn=_fake_embed,
        sidecar_callback=publish,
    ).status == "indexed"
    assert index_file(
        db, entry_for_path(root, path), embed_fn=_fake_embed,
        sidecar_callback=publish,
    ).status == "unchanged"
    assert index_file(
        db, entry_for_path(root, empty), embed_fn=_fake_embed,
        sidecar_callback=publish,
    ).status == "empty"
    assert [event.status for event in events] == ["indexed", "unchanged", "empty"]
    assert events[1].accepted_generation == events[0].accepted_generation
    assert db.execute(
        "SELECT status FROM provider_sidecar WHERE source_id='item.md'"
    ).fetchone()[0] == "unchanged"

    old_body = db.execute(
        "SELECT content FROM chunks WHERE source_id='item.md'"
    ).fetchone()[0]
    old_sidecar = db.execute(
        "SELECT * FROM provider_sidecar WHERE source_id='item.md'"
    ).fetchone()
    path.write_text("# Item\n\nReplacement that must roll back.\n")

    def fail_after_sidecar_write(conn, event):
        publish(conn, event)
        raise RuntimeError("reject provider receipt")

    with pytest.raises(RuntimeError, match="reject provider receipt"):
        index_file(
            db, entry_for_path(root, path), embed_fn=_fake_embed,
            sidecar_callback=fail_after_sidecar_write,
        )
    assert db.execute(
        "SELECT content FROM chunks WHERE source_id='item.md'"
    ).fetchone()[0] == old_body
    assert db.execute(
        "SELECT * FROM provider_sidecar WHERE source_id='item.md'"
    ).fetchone() == old_sidecar

    def reject_removal(conn, event):
        conn.execute("DELETE FROM provider_sidecar WHERE source_id=?", (event.source_id,))
        raise RuntimeError("reject removal")

    with pytest.raises(RuntimeError, match="reject removal"):
        delete_source(db, "item.md", sidecar_callback=reject_removal)
    assert db.execute(
        "SELECT COUNT(*) FROM sources WHERE source_id='item.md'"
    ).fetchone()[0] == 1
    assert db.execute(
        "SELECT COUNT(*) FROM provider_sidecar WHERE source_id='item.md'"
    ).fetchone()[0] == 1

    assert delete_source(db, "item.md", sidecar_callback=publish)
    assert events[-1].status == "removed"
    assert db.execute(
        "SELECT COUNT(*) FROM _filesystem_source_state WHERE source_id='item.md'"
    ).fetchone()[0] == 0
    assert db.execute(
        "SELECT COUNT(*) FROM provider_sidecar WHERE source_id='item.md'"
    ).fetchone()[0] == 0
    db.close()


def test_native_source_chunk_and_file_identity_are_stable_and_recoverable(tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path

    root = tmp_path / "root"
    root.mkdir()
    path = root / "nested"
    path.mkdir()
    document = path / "note.md"
    document.write_text("# Note\n\nExact body.\n")
    db = _cell(tmp_path)

    index_file(db, entry_for_path(root, document), embed_fn=_fake_embed)
    before = db.execute(
        "SELECT source_id,id,file_uuid,source_path,content FROM chunks"
    ).fetchone()
    index_file(db, entry_for_path(root, document), embed_fn=_fake_embed)
    after = db.execute(
        "SELECT source_id,id,file_uuid,source_path,content FROM chunks"
    ).fetchone()

    assert before == after
    assert before[0] == "nested/note.md"
    assert before[3] == str(document.resolve())
    assert before[4].endswith("# Note\n\nExact body.")
    assert before[2]
    db.close()


def test_required_identity_failure_rolls_back_new_source_publication(
    monkeypatch, tmp_path,
):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.schema import ensure_document_identity_contract
    from flex.modules.fs.compile.walker import entry_for_path
    from flex.modules.soma.lib.identity import file_identity

    root = tmp_path / "root"
    root.mkdir()
    path = root / "strict.md"
    path.write_text("# Strict\n\nMust not publish without identity.\n")
    db = _cell(tmp_path)
    ensure_document_identity_contract(db)
    db.commit()

    class MissingIdentity:
        def assign_batch(self, _paths):
            return {}

    monkeypatch.setenv("FLEX_IDENTITY", "soma")  # the failure is injected into SOMA
    monkeypatch.setattr(file_identity, "get_instance", lambda: MissingIdentity())

    with pytest.raises(RuntimeError, match="required filesystem identity unavailable"):
        index_file(db, entry_for_path(root, path), embed_fn=_fake_embed)

    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM chunks_fts").fetchone()[0] == 0
    assert db.execute(
        "SELECT COUNT(*) FROM _filesystem_source_state"
    ).fetchone()[0] == 0
    db.close()


def test_legacy_filesystem_identity_remains_best_effort(monkeypatch, tmp_path):
    from flex.modules.fs.compile.index import index_file
    from flex.modules.fs.compile.walker import entry_for_path
    from flex.modules.soma.lib.identity import file_identity

    root = tmp_path / "root"
    root.mkdir()
    path = root / "legacy.txt"
    path.write_text("Legacy generic filesystem source.\n")
    db = _cell(tmp_path)

    class MissingIdentity:
        def assign_batch(self, _paths):
            return {}

    monkeypatch.setenv("FLEX_IDENTITY", "soma")  # the failure is injected into SOMA
    monkeypatch.setattr(file_identity, "get_instance", lambda: MissingIdentity())

    assert index_file(
        db, entry_for_path(root, path), embed_fn=_fake_embed,
    ).status == "indexed"
    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM _edges_fs_identity").fetchone()[0] == 0
    assert db.execute(
        "SELECT value FROM _meta WHERE key='fs:identity'"
    ).fetchone() is None
    db.close()


def test_sql_is_its_own_kind_and_chunks_per_query(tmp_path):
    from flex.modules.fs.compile.walker import walk_files
    from flex.modules.fs.compile.extract import extract_file
    (tmp_path / "a.sql").write_text(
        "-- @name: orient\n-- @multi: true\n\n-- @query: now\nSELECT 1;\n\n-- @query: about\nSELECT 2;\n")
    (tmp_path / "b.sql").write_text("SELECT 3;\n")
    (tmp_path / ".env").write_text("SECRET=1\n")
    (tmp_path / "c.md").write_text("# c\n")
    entries = list(walk_files(tmp_path, file_kinds=("markdown", "sql")))
    assert {e.rel_path: e.file_kind for e in entries} == {"a.sql": "sql", "b.sql": "sql", "c.md": "markdown"}
    a = extract_file(next(e for e in entries if e.rel_path == "a.sql"))
    assert a.file_kind == "sql"
    assert [c.section_title for c in a.chunks] == ["a.sql > now", "a.sql > about"]
    assert "@name: orient" in a.chunks[0].content
    b = extract_file(next(e for e in entries if e.rel_path == "b.sql"))
    assert len(b.chunks) == 1 and b.chunks[0].section_title == "b.sql"
