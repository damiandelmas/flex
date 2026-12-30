"""
Tests for flex.modules.docpac.compile.worker.

Covers index_file() and stat-scan incremental indexing helpers.
"""
import hashlib
import json
import os
import sqlite3
import struct
import tempfile

import pytest
import numpy as np

try:
    from flex.modules.docpac.compile.worker import (
        index_file, scan_docpac_cells, make_source_id, make_chunk_id,
        _corpus_root_for, _graph_stale, GRAPH_REFRESH_THRESHOLD,
    )
    HAS_WORKER = True
except ImportError:
    HAS_WORKER = False

pytestmark = [
    pytest.mark.skipif(not HAS_WORKER, reason="docpac worker not importable"),
    pytest.mark.unit,
    pytest.mark.docpac,
]

EMBED_DIM = 128


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_embedding(dim=EMBED_DIM):
    return struct.pack(f'{dim}f', *([0.1] * dim))


def _mock_embed_fn(texts):
    """Deterministic embeddings."""
    vecs = np.array([[0.1] * EMBED_DIM for _ in texts], dtype=np.float32)
    return vecs


def _mock_embed_fn_failing(texts):
    raise RuntimeError("embed failed")


DOCPAC_DDL = """
CREATE TABLE _raw_chunks (
    id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
);
CREATE TABLE _raw_sources (
    source_id TEXT PRIMARY KEY, file_date TEXT, temporal TEXT, doc_type TEXT,
    title TEXT, source_path TEXT, type TEXT, status TEXT, keywords TEXT,
    embedding BLOB
);
CREATE TABLE _edges_source (
    chunk_id TEXT NOT NULL, source_id TEXT NOT NULL,
    source_type TEXT DEFAULT 'markdown', position INTEGER
);
CREATE INDEX idx_es_chunk ON _edges_source(chunk_id);
CREATE INDEX idx_es_source ON _edges_source(source_id);
CREATE TABLE _types_docpac (
    chunk_id TEXT PRIMARY KEY, temporal TEXT, doc_type TEXT, facet TEXT,
    section_title TEXT, yaml_type TEXT, yaml_status TEXT
);
CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE _presets (name TEXT PRIMARY KEY, description TEXT, params TEXT DEFAULT '', sql TEXT);

CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid');
CREATE TRIGGER raw_chunks_ai AFTER INSERT ON _raw_chunks BEGIN
    INSERT INTO chunks_fts(rowid, content) VALUES (new.rowid, new.content);
END;
CREATE TRIGGER raw_chunks_ad AFTER DELETE ON _raw_chunks BEGIN
    INSERT INTO chunks_fts(chunks_fts, rowid, content) VALUES('delete', old.rowid, old.content);
END;
CREATE TRIGGER raw_chunks_au AFTER UPDATE ON _raw_chunks BEGIN
    INSERT INTO chunks_fts(chunks_fts, rowid, content) VALUES('delete', old.rowid, old.content);
    INSERT INTO chunks_fts(rowid, content) VALUES (new.rowid, new.content);
END;
"""


@pytest.fixture
def docpac_cell():
    """In-memory docpac cell."""
    conn = sqlite3.connect(':memory:')
    conn.row_factory = sqlite3.Row
    conn.executescript(DOCPAC_DDL)
    yield conn
    conn.close()


@pytest.fixture
def context_tree(tmp_path):
    """Temp directory structure: project/context/changes/code/file.md"""
    context = tmp_path / "project" / "context"
    code_dir = context / "changes" / "code"
    code_dir.mkdir(parents=True)
    design_dir = context / "intended" / "design"
    design_dir.mkdir(parents=True)
    buffer_dir = context / "buffer"
    buffer_dir.mkdir(parents=True)
    return context


def _write_md(path, content="# Title\n\n## Section 1\n\nHello world.\n\n## Section 2\n\nGoodbye.",
              frontmatter=None):
    """Write a markdown file with optional frontmatter."""
    fm = ""
    if frontmatter:
        lines = ["---"]
        for k, v in frontmatter.items():
            lines.append(f"{k}: {v}")
        lines.append("---\n")
        fm = "\n".join(lines)
    path.write_text(fm + content, encoding='utf-8')
    return path


# ===========================================================================
# TestIndexFile
# ===========================================================================

class TestIndexFile:
    """Tests for index_file()."""

    def test_new_file(self, docpac_cell, context_tree):
        """New file: parses, splits, embeds, inserts into all 4 tables."""
        f = _write_md(context_tree / "changes" / "code" / "260218-test.md")
        result = index_file(docpac_cell, str(f), _mock_embed_fn, corpus_root=context_tree)

        assert result is True
        source_id = make_source_id(str(f))

        # _raw_sources
        src = docpac_cell.execute("SELECT * FROM _raw_sources WHERE source_id = ?",
                                  (source_id,)).fetchone()
        assert src is not None
        assert src['title'] is not None

        # _raw_chunks (preamble + 2 sections = 3)
        chunks = docpac_cell.execute("SELECT * FROM _raw_chunks").fetchall()
        assert len(chunks) == 3

        # _edges_source
        edges = docpac_cell.execute("SELECT * FROM _edges_source WHERE source_id = ?",
                                     (source_id,)).fetchall()
        assert len(edges) == 3
        assert edges[0]['source_type'] == 'markdown'

        # _types_docpac
        types = docpac_cell.execute("SELECT * FROM _types_docpac").fetchall()
        assert len(types) == 3

        # embeddings present
        for c in chunks:
            assert c['embedding'] is not None

        # source embedding (mean-pooled)
        assert src['embedding'] is not None

    def test_updated_file(self, docpac_cell, context_tree):
        """Updated file: old chunks deleted, new chunks inserted."""
        f = context_tree / "changes" / "code" / "260218-update.md"
        _write_md(f, "# V1\n\n## A\n\nFirst.\n\n## B\n\nSecond.")
        index_file(docpac_cell, str(f), _mock_embed_fn, corpus_root=context_tree)
        docpac_cell.commit()

        assert docpac_cell.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 3  # preamble + 2

        # Update with 3 sections (preamble + 3 = 4)
        _write_md(f, "# V2\n\n## A\n\nFirst.\n\n## B\n\nSecond.\n\n## C\n\nThird.")
        index_file(docpac_cell, str(f), _mock_embed_fn, corpus_root=context_tree)
        docpac_cell.commit()

        assert docpac_cell.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 4
        assert docpac_cell.execute("SELECT COUNT(*) FROM _edges_source").fetchone()[0] == 4
        assert docpac_cell.execute("SELECT COUNT(*) FROM _types_docpac").fetchone()[0] == 4

    def test_nonexistent_file(self, docpac_cell):
        """Nonexistent file: returns False."""
        result = index_file(docpac_cell, "/nonexistent/path.md", _mock_embed_fn)
        assert result is False

    def test_file_outside_context(self, docpac_cell, tmp_path):
        """File outside any context/ directory: returns False."""
        f = tmp_path / "random.md"
        _write_md(f)
        result = index_file(docpac_cell, str(f), _mock_embed_fn)
        assert result is False

    def test_file_in_skip_folder(self, docpac_cell, context_tree):
        """File in buffer/ skip folder: returns False."""
        f = context_tree / "buffer" / "old.md"
        _write_md(f)
        result = index_file(docpac_cell, str(f), _mock_embed_fn)
        assert result is False

    def test_embed_failure(self, docpac_cell, context_tree):
        """Embedding failure: chunks inserted with NULL embedding, no crash."""
        f = _write_md(context_tree / "changes" / "code" / "260218-embfail.md")
        result = index_file(docpac_cell, str(f), _mock_embed_fn_failing, corpus_root=context_tree)

        assert result is True
        chunks = docpac_cell.execute("SELECT * FROM _raw_chunks").fetchall()
        assert len(chunks) == 3  # preamble + 2 sections
        # Embeddings are NULL on failure
        for c in chunks:
            assert c['embedding'] is None

    def test_ops_logged(self, docpac_cell, context_tree):
        """_ops entry created after indexing."""
        f = _write_md(context_tree / "changes" / "code" / "260218-ops.md")
        index_file(docpac_cell, str(f), _mock_embed_fn, corpus_root=context_tree)
        docpac_cell.commit()

        ops = docpac_cell.execute(
            "SELECT * FROM _ops WHERE operation = 'docpac_incremental_index'"
        ).fetchall()
        assert len(ops) == 1

    def test_frontmatter_metadata(self, docpac_cell, context_tree):
        """Frontmatter fields flow through to types table."""
        f = context_tree / "changes" / "code" / "260218-fm.md"
        _write_md(f, "# Title\n\n## Sec\n\nBody.",
                  frontmatter={'type': 'implementation.test', 'status': 'active'})
        index_file(docpac_cell, str(f), _mock_embed_fn, corpus_root=context_tree)
        docpac_cell.commit()

        row = docpac_cell.execute("SELECT yaml_type, yaml_status FROM _types_docpac").fetchone()
        assert row['yaml_type'] == 'implementation.test'
        assert row['yaml_status'] == 'active'

    def test_single_section_file(self, docpac_cell, context_tree):
        """File with no ## headers becomes single chunk."""
        f = context_tree / "changes" / "code" / "260218-single.md"
        _write_md(f, "Just plain text, no headers at all.")
        index_file(docpac_cell, str(f), _mock_embed_fn, corpus_root=context_tree)
        docpac_cell.commit()

        assert docpac_cell.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 1

    def test_migrates_missing_edges_tree(self, docpac_cell, context_tree):
        """A cell may have no _edges_tree. Indexing a nested-heading file
        must migrate the schema forward and populate tree edges — not raise
        `no such table: _edges_tree` and silently half-index the file."""
        # The DOCPAC_DDL fixture already omits _edges_tree (a cell without it);
        # assert that precondition, then index a doc with H1 ⊃ H2 nesting.
        tables = {r[0] for r in docpac_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        assert '_edges_tree' not in tables

        f = context_tree / "changes" / "code" / "260218-nested.md"
        _write_md(f, "# Title\n\n## Section 1\n\nHello.\n\n## Section 2\n\nBye.")
        result = index_file(docpac_cell, str(f), _mock_embed_fn, corpus_root=context_tree)  # must not raise
        docpac_cell.commit()

        assert result is True
        # table now exists (migrated forward) and carries the H1⊃H2 subsection edges
        tables = {r[0] for r in docpac_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        assert '_edges_tree' in tables
        edges = docpac_cell.execute(
            "SELECT * FROM _edges_tree WHERE relation = 'subsection'").fetchall()
        assert len(edges) >= 1


# ===========================================================================
# TestScanDocpacCells
# ===========================================================================

class TestScanDocpacCells:
    """Tests for scan_docpac_cells() — stat-based file scanning."""

    def test_no_docpac_cells_registered(self, monkeypatch):
        """No docpac cells in registry: returns empty stats."""
        import flex.registry as reg
        monkeypatch.setattr(reg, 'list_cells', lambda: [])
        stats = scan_docpac_cells(_mock_embed_fn, {})
        assert stats == {'indexed': 0, 'skipped': 0}

    def test_unchanged_files_skipped(self, tmp_path, monkeypatch):
        """Files with same size as cache: skipped."""
        import flex.registry as reg

        # Create a corpus with one file
        corpus = tmp_path / "docs"
        corpus.mkdir()
        md = corpus / "test.md"
        md.write_text("# Test\n\nHello world")

        # Pre-populate size cache with current size
        size_cache = {str(md): md.stat().st_size}

        # Mock registry to return this as a docpac cell
        monkeypatch.setattr(reg, 'list_cells', lambda: [
            {'name': 'test', 'cell_type': 'docpac',
             'corpus_path': str(corpus), 'path': str(tmp_path / 'test.db'),
             'lifecycle': 'watch', 'watch_path': str(corpus), 'active': 1,
             'unlisted': 1}
        ])

        stats = scan_docpac_cells(_mock_embed_fn, size_cache)
        assert stats['indexed'] == 0  # nothing changed

    def test_same_size_rewrite_is_indexed(self, tmp_path, monkeypatch):
        """mtime participates in the scan signature: equal byte length is not truth."""
        import flex.registry as reg

        corpus = tmp_path / "same-size"
        corpus.mkdir()
        md = corpus / "test.md"
        md.write_text("# Title\n\n## S\n\nAAAA\n")
        cell_db = tmp_path / "same-size.db"
        conn = sqlite3.connect(str(cell_db)); conn.executescript(DOCPAC_DDL); conn.close()
        monkeypatch.setattr(reg, 'list_cells', lambda: [{
            'name': 'same-size', 'cell_type': 'docpac', 'corpus_path': str(corpus),
            'path': str(cell_db), 'lifecycle': 'watch', 'active': 1, 'unlisted': 1,
        }])

        cache = {}
        assert scan_docpac_cells(_mock_embed_fn, cache)['indexed'] == 1
        old_stat = md.stat()
        md.write_text("# Title\n\n## S\n\nBBBB\n")
        os.utime(md, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 1_000_000))

        assert scan_docpac_cells(_mock_embed_fn, cache)['indexed'] == 1
        conn = sqlite3.connect(str(cell_db))
        content = conn.execute("SELECT content FROM _raw_chunks WHERE content LIKE '%BBBB%'").fetchone()
        conn.close()
        assert content is not None

    def test_scan_is_fairly_bounded_and_rotates(self, tmp_path, monkeypatch):
        import flex.registry as reg

        corpus = tmp_path / "bounded"
        corpus.mkdir()
        for name in ("a.md", "b.md", "c.md"):
            (corpus / name).write_text(f"# {name}\n\n## S\n\n{name}\n")
        cell_db = tmp_path / "bounded.db"
        conn = sqlite3.connect(str(cell_db)); conn.executescript(DOCPAC_DDL); conn.close()
        monkeypatch.setattr(reg, 'list_cells', lambda: [{
            'name': 'bounded', 'cell_type': 'docpac', 'corpus_path': str(corpus),
            'path': str(cell_db), 'lifecycle': 'watch', 'active': 1, 'unlisted': 1,
        }])
        monkeypatch.setenv('FLEX_DRAIN_FILES_PER_CELL', '1')

        cache = {}
        assert scan_docpac_cells(_mock_embed_fn, cache)['indexed'] == 1
        assert scan_docpac_cells(_mock_embed_fn, cache)['indexed'] == 1
        assert scan_docpac_cells(_mock_embed_fn, cache)['indexed'] == 1
        conn = sqlite3.connect(str(cell_db))
        count = conn.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0]
        conn.close()
        assert count == 3

    def test_inactive_watched_docpac_cell_skipped(self, tmp_path, monkeypatch):
        """Inactive docpac watch cells are not scanned even when registered."""
        import flex.registry as reg

        corpus = tmp_path / "context"
        corpus.mkdir()
        (corpus / "test.md").write_text("# Test\n\nHello world")
        monkeypatch.setattr(reg, 'list_cells', lambda: [
            {'name': 'inactive', 'cell_type': 'docpac',
             'corpus_path': str(corpus), 'path': str(tmp_path / 'missing.db'),
             'lifecycle': 'watch', 'watch_path': str(corpus), 'active': 0,
             'unlisted': 1}
        ])

        stats = scan_docpac_cells(_mock_embed_fn, {})

        assert stats == {'indexed': 0, 'skipped': 0}

    def test_indexed_cell_stamps_last_refresh(self, tmp_path, monkeypatch):
        """A cell the incremental drain actually indexes gets
        registry.last_refresh_at stamped — the drain path, not just the refresh
        scheduler, marks freshness, so it never reads `last_refresh=never`."""
        import flex.registry as reg

        # Real file-backed docpac cell so scan_docpac_cells can open it.
        cell_db = tmp_path / "obs.db"
        c = sqlite3.connect(str(cell_db))
        c.executescript(DOCPAC_DDL)
        c.close()

        corpus = tmp_path / "context"
        corpus.mkdir()
        (corpus / "doc.md").write_text("# Title\n\n## S\n\nfresh content\n")

        monkeypatch.setattr(reg, 'list_cells', lambda: [
            {'name': 'obs-cell', 'cell_type': 'docpac',
             'corpus_path': str(corpus), 'path': str(cell_db),
             'lifecycle': 'watch', 'watch_path': str(corpus), 'active': 1,
             'unlisted': 1}
        ])

        stamped = []
        monkeypatch.setattr(reg, 'mark_refresh_committed',
                            lambda name, **_kwargs: stamped.append((name, 'ok')))

        stats = scan_docpac_cells(_mock_embed_fn, {})  # empty size_cache → file is "changed"

        assert stats['indexed'] >= 1              # the drain actually indexed
        assert ('obs-cell', 'ok') in stamped      # …and stamped last_refresh for it

    def test_unchanged_completed_cell_commits_receipt(self, tmp_path, monkeypatch):
        """A full unchanged scan is a valid freshness receipt; the assertion
        targets the direct lifecycle API rather than its legacy adapter."""
        import flex.registry as reg

        cell_db = tmp_path / "obs2.db"
        c = sqlite3.connect(str(cell_db))
        from flex.modules.docpac.compile.init import SCHEMA_DDL
        c.executescript(SCHEMA_DDL)
        from flex.modules.docpac.compile.worker import _ensure_docpac_views
        _ensure_docpac_views(c)
        from flex.manage.install_presets import ensure_cell_presets
        ensure_cell_presets(c, 'docpac', corpus_root=tmp_path)
        c.close()

        corpus = tmp_path / "ctx"
        corpus.mkdir()
        md = corpus / "doc.md"
        md.write_text("# Title\n\n## S\n\nhi\n")
        size_cache = {str(md): md.stat().st_size}  # pre-seed → unchanged

        monkeypatch.setattr(reg, 'list_cells', lambda: [
            {'name': 'obs2', 'cell_type': 'docpac',
             'corpus_path': str(corpus), 'path': str(cell_db),
             'lifecycle': 'watch', 'watch_path': str(corpus), 'active': 1,
             'unlisted': 1}
        ])
        stamped = []
        monkeypatch.setattr(reg, 'mark_refresh_committed',
                            lambda name, **_kwargs: stamped.append(name))

        stats = scan_docpac_cells(_mock_embed_fn, size_cache)

        assert stats['indexed'] == 0
        assert stamped == ['obs2']                # complete discovery did attest freshness

    def test_discovery_resume_reaches_tail_without_duplicate_candidates(self, tmp_path, monkeypatch):
        """A deadline in directory discovery resumes after that entry, rather
        than restarting at the first directory forever."""
        import flex.modules.docpac.compile.worker as worker

        root = tmp_path / 'context'
        for name in ('a', 'b'):
            folder = root / name
            folder.mkdir(parents=True)
            (folder / f'{name}.md').write_text(f'# {name}\n')
        conn = sqlite3.connect(':memory:')
        conn.executescript(DOCPAC_DDL)

        # Root's `a` entry is queued, then the deadline lands before `b`.
        ticks = iter([100.0, 100.0, 999.0])
        monkeypatch.setattr(worker.time, 'time', lambda: next(ticks))
        complete, _seen = worker._discover_docpac_candidates(
            conn, 'docpac', root, 'tail', {}, set(), 200.0,
        )
        assert not complete
        state = conn.execute(
            "SELECT value FROM _meta WHERE key='discovery_dirs:docpac'"
        ).fetchone()[0]
        assert '"after":"a"' in state

        monkeypatch.setattr(worker.time, 'time', lambda: 100.0)
        complete, seen = worker._discover_docpac_candidates(
            conn, 'docpac', root, 'tail', {}, set(), 200.0,
        )
        candidates = worker._pending_discovery_candidates(conn, 'docpac', root)
        assert complete
        assert {key for key, _payload in candidates} == {
            str(root / 'a' / 'a.md'), str(root / 'b' / 'b.md'),
        }
        assert len(seen) == 2
        conn.close()

    def test_discovery_root_and_exclude_change_discard_stale_lane(self, tmp_path, monkeypatch):
        """A persisted r1 candidate cannot drain after a corpus/config change."""
        import flex.modules.docpac.compile.worker as worker

        r1 = tmp_path / 'r1'; r1.mkdir()
        old = r1 / 'old.md'; old.write_text('# old\n')
        r2 = tmp_path / 'r2'; r2.mkdir()
        fresh = r2 / 'fresh.md'; fresh.write_text('# fresh\n')
        conn = sqlite3.connect(':memory:')
        conn.executescript(DOCPAC_DDL)
        worker._ensure_discovery_store(conn)
        worker._save_discovery_dirs(
            conn, 'docpac', r1, [{'path': str(r1), 'after': ''}], set(),
        )
        conn.execute(
            f"INSERT INTO {worker._DISCOVERY_CANDIDATES} VALUES (?,?,?)",
            ('docpac', str(old), '{"path":"%s","signature":"x","cache_key":"x"}' % old),
        )
        conn.commit()

        monkeypatch.setattr(worker.time, 'time', lambda: 100.0)
        worker._discover_docpac_candidates(conn, 'docpac', r2, 'r2', {}, set(), 200.0)
        assert [key for key, _payload in worker._pending_discovery_candidates(
            conn, 'docpac', r2,
        )] == [str(fresh)]

        # Changing per-cell exclusions resets the whole lane rather than
        # letting an old queue drain a newly-excluded subtree.
        conn.execute(
            "INSERT OR REPLACE INTO _meta (key,value) VALUES (?,?)",
            ('discovery_dirs:docpac', json.dumps({
                'root': str(r2.resolve()), 'exclude_dirs': [],
                'dirs': [{'path': str(r2), 'after': ''}],
            })),
        )
        conn.execute(
            f"INSERT OR REPLACE INTO {worker._DISCOVERY_CANDIDATES} VALUES (?,?,?)",
            ('docpac', str(fresh), '{"path":"%s","signature":"x","cache_key":"x"}' % fresh),
        )
        conn.commit()
        monkeypatch.setattr(worker.time, 'time', lambda: 999.0)
        complete, _seen = worker._discover_docpac_candidates(
            conn, 'docpac', r2, 'r2', {}, {'skip'}, 200.0,
        )
        assert not complete
        assert worker._pending_discovery_candidates(conn, 'docpac', r2) == []

        # Legacy/corrupt serialized state is also non-authoritative.
        conn.execute(
            "INSERT OR REPLACE INTO _meta (key,value) VALUES (?,?)",
            ('discovery_dirs:docpac', json.dumps({
                'root': str(r2.resolve()), 'dirs': 'not-a-queue',
            })),
        )
        conn.execute(
            f"INSERT OR REPLACE INTO {worker._DISCOVERY_CANDIDATES} VALUES (?,?,?)",
            ('docpac', str(fresh), '{"path":"%s","signature":"x","cache_key":"x"}' % fresh),
        )
        conn.commit()
        monkeypatch.setattr(worker.time, 'time', lambda: 100.0)
        worker._discover_docpac_candidates(conn, 'docpac', r2, 'r2', {}, set(), 200.0)
        assert worker._pending_discovery_candidates(conn, 'docpac', r2) == [
            (str(fresh), {
                'path': str(fresh),
                'signature': f"{fresh.stat().st_size}:{fresh.stat().st_mtime_ns}",
                'cache_key': f"docpac:r2:{fresh}",
            }),
        ]
        conn.close()


# ===========================================================================
# TestGraphStale
# ===========================================================================

class TestGraphStale:
    """Tests for _graph_stale()."""

    def test_no_ops_table(self, docpac_cell):
        """No _ops table: returns False (can't determine staleness)."""
        assert _graph_stale(docpac_cell) is False

    def test_never_built(self, docpac_cell):
        """_ops exists but no graph build: returns True."""
        from flex.core import ensure_ops_table
        ensure_ops_table(docpac_cell)
        assert _graph_stale(docpac_cell) is True

    def test_below_threshold(self, docpac_cell):
        """Few sources since last graph: returns False."""
        from flex.core import ensure_ops_table
        ensure_ops_table(docpac_cell)

        # Graph build at t=1000
        docpac_cell.execute(
            "INSERT INTO _ops (operation, target, timestamp) VALUES (?, ?, ?)",
            ('build_similarity_graph', '_enrich_source_graph', 1000))

        # Add a few index ops after graph (below threshold)
        for i in range(GRAPH_REFRESH_THRESHOLD - 1):
            docpac_cell.execute(
                "INSERT INTO _ops (operation, target, timestamp) VALUES (?, ?, ?)",
                ('docpac_incremental_index', '_raw_chunks', 1001 + i))
        docpac_cell.commit()

        assert _graph_stale(docpac_cell) is False

    def test_above_threshold(self, docpac_cell):
        """Enough sources since last graph: returns True."""
        from flex.core import ensure_ops_table
        ensure_ops_table(docpac_cell)

        # Graph build at t=1000
        docpac_cell.execute(
            "INSERT INTO _ops (operation, target, timestamp) VALUES (?, ?, ?)",
            ('build_similarity_graph', '_enrich_source_graph', 1000))

        for i in range(GRAPH_REFRESH_THRESHOLD):
            docpac_cell.execute(
                "INSERT INTO _ops (operation, target, timestamp) VALUES (?, ?, ?)",
                ('docpac_incremental_index', '_raw_chunks', 1001 + i))
        docpac_cell.commit()

        assert _graph_stale(docpac_cell) is True


# ===========================================================================
# TestHelpers
# ===========================================================================

class TestHelpers:
    """Tests for helper functions."""

    def test_make_source_id(self):
        assert len(make_source_id("/some/path.md")) == 16
        # Deterministic
        assert make_source_id("/a/b.md") == make_source_id("/a/b.md")
        # Different paths → different ids
        assert make_source_id("/a/b.md") != make_source_id("/a/c.md")

    def test_make_chunk_id(self):
        assert make_chunk_id("abc123", 0) == "abc123:0"
        assert make_chunk_id("abc123", 5) == "abc123:5"


# ===========================================================================
# Step 1 (prune) + Step 2 (reconcile-delete) of the fs drain
# ===========================================================================
class TestPruneAndReconcile:
    def _cell(self, tmp_path):
        db = tmp_path / "c.db"
        c = sqlite3.connect(str(db)); c.executescript(DOCPAC_DDL); c.close()
        return db

    def _reg(self, monkeypatch, name, corpus, db):
        import flex.registry as reg
        monkeypatch.setattr(reg, 'list_cells', lambda: [
            {'name': name, 'cell_type': 'docpac', 'corpus_path': str(corpus),
             'path': str(db), 'lifecycle': 'watch', 'watch_path': str(corpus),
             'active': 1, 'unlisted': 1}])

    def test_prune_skips_heavy_dirs(self, tmp_path, monkeypatch):
        """A .md inside .git / node_modules is never walked → never indexed."""
        corpus = tmp_path / "ctx"; corpus.mkdir()
        (corpus / "real.md").write_text("# Real\n\n## S\n\nkeep me\n")
        for junk in (".git", "node_modules", "venv"):
            d = corpus / junk; d.mkdir()
            (d / "noise.md").write_text("# Noise\n\n## S\n\ndrop me\n")
        db = self._cell(tmp_path); self._reg(monkeypatch, "p", corpus, db)

        stats = scan_docpac_cells(_mock_embed_fn, {})
        assert stats['indexed'] == 1  # only real.md — the 3 junk .md pruned

        conn = sqlite3.connect(str(db))
        paths = [r[0] for r in conn.execute("SELECT source_path FROM _raw_sources")]
        conn.close()
        assert any('real.md' in (p or '') for p in paths)
        assert not any('noise.md' in (p or '') for p in paths)

    def test_reconcile_drops_vanished_file_rows(self, tmp_path, monkeypatch):
        """Index a file, delete it on disk, rescan → its rows are dropped."""
        corpus = tmp_path / "ctx"; corpus.mkdir()
        keep = corpus / "keep.md"; keep.write_text("# Keep\n\n## S\n\nstays\n")
        goner = corpus / "goner.md"; goner.write_text("# Gone\n\n## S\n\nleaving\n")
        db = self._cell(tmp_path); self._reg(monkeypatch, "r", corpus, db)

        size_cache = {}
        scan_docpac_cells(_mock_embed_fn, size_cache)  # indexes both
        conn = sqlite3.connect(str(db))
        n0 = conn.execute("SELECT COUNT(DISTINCT source_id) FROM _edges_source").fetchone()[0]
        conn.close()
        assert n0 == 2

        goner.unlink()  # the file vanishes
        scan_docpac_cells(_mock_embed_fn, size_cache)  # rescan → reconcile
        conn = sqlite3.connect(str(db))
        srcs = [r[0] for r in conn.execute("SELECT source_path FROM _raw_sources")]
        conn.close()
        assert any('keep.md' in (s or '') for s in srcs)
        assert not any('goner.md' in (s or '') for s in srcs)  # dropped

    def test_reconcile_empty_set_never_mass_deletes(self, tmp_path):
        """Safety: an empty on-disk set (transient walk failure) deletes nothing."""
        corpus = tmp_path / "ctx"; corpus.mkdir()
        (corpus / "a.md").write_text("# A\n\n## S\n\nx\n")
        db = self._cell(tmp_path)
        conn = sqlite3.connect(str(db))
        # seed a known source so a naive diff (known - {}) would delete it
        index_file(conn, str(corpus / "a.md"), _mock_embed_fn, corpus_root=corpus)
        conn.commit()
        before = conn.execute("SELECT COUNT(*) FROM _edges_source").fetchone()[0]
        from flex.modules.docpac.compile.worker import _reconcile_deleted_sources
        deleted = _reconcile_deleted_sources(conn, set())  # empty → guard
        after = conn.execute("SELECT COUNT(*) FROM _edges_source").fetchone()[0]
        conn.close()
        assert deleted == 0 and before == after and before > 0

    def test_no_overprune_when_live_file_absent_from_walkset(self, tmp_path):
        """Belt-and-suspenders: a LIVE file whose
        source_id is missing from the walk set (a path-normalization mismatch)
        must NOT be pruned — the stat of its stored source_path confirms it."""
        corpus = tmp_path / "ctx"; corpus.mkdir()
        live = corpus / "live.md"; live.write_text("# Live\n\n## S\n\nstill here\n")
        db = self._cell(tmp_path)
        conn = sqlite3.connect(str(db))
        index_file(conn, str(live), _mock_embed_fn, corpus_root=corpus); conn.commit()
        from flex.modules.docpac.compile.worker import _reconcile_deleted_sources
        # Non-empty walk set that deliberately EXCLUDES live.md's real source_id
        # (simulates the resolved-vs-raw / symlink normalization mismatch).
        deleted = _reconcile_deleted_sources(conn, {"deadbeefdeadbeef"})
        srcs = [r[0] for r in conn.execute("SELECT source_path FROM _raw_sources")]
        conn.close()
        assert deleted == 0
        assert any('live.md' in (s or '') for s in srcs), "a live file was over-pruned"

    def test_no_overprune_trailing_slash_stored_path(self, tmp_path):
        """A LIVE file whose stored
        source_path carries a trailing slash must NOT be pruned. os.path.exists
        of a trailing-slash path is False on Linux; normpath() fixes it."""
        corpus = tmp_path / "ctx"; corpus.mkdir()
        live = corpus / "s3.md"; live.write_text("# S3\n\n## S\n\nalive\n")
        db = self._cell(tmp_path)
        conn = sqlite3.connect(str(db))
        index_file(conn, str(live), _mock_embed_fn, corpus_root=corpus); conn.commit()
        # Force a trailing slash onto the stored source_path.
        conn.execute("UPDATE _raw_sources SET source_path = source_path || '/'")
        conn.commit()
        from flex.modules.docpac.compile.worker import _reconcile_deleted_sources
        deleted = _reconcile_deleted_sources(conn, {"deadbeefdeadbeef"})  # non-empty, excludes s3
        srcs = [r[0] for r in conn.execute("SELECT source_path FROM _raw_sources")]
        conn.close()
        assert deleted == 0
        assert any('s3.md' in (s or '') for s in srcs), "trailing-slash live path was over-pruned"


class TestPerCellExcludeDirs:
    """Per-cell exclude_dirs (from _meta): scope a subtree out of a cell's walk
    (e.g. a folder of teams that excludes 'places' → no double-index of the
    per-place cells)."""
    def _cell(self, tmp_path, exclude=None):
        db = tmp_path / f"c{id(exclude)}.db"
        c = sqlite3.connect(str(db)); c.executescript(DOCPAC_DDL)
        if exclude is not None:
            import json
            from flex.modules.docpac.compile.worker import set_cell_embed
            c.execute("INSERT OR REPLACE INTO _meta (key,value) VALUES ('exclude_dirs', ?)", (json.dumps(exclude),))
        c.commit(); c.close(); return db
    def _reg(self, mp, rows):
        import flex.registry as reg
        mp.setattr(reg, 'list_cells', lambda: rows)

    def test_1_exclude_places_not_indexed(self, tmp_path, monkeypatch):
        corpus = tmp_path/"root"; corpus.mkdir()
        (corpus/"teams").mkdir(); (corpus/"teams"/"TEAM.md").write_text("# T\n\n## S\n\nowner row\n")
        (corpus/"places").mkdir(); (corpus/"places"/"doc.md").write_text("# P\n\n## S\n\nplace content\n")
        db = self._cell(tmp_path, exclude=['places'])
        self._reg(monkeypatch, [{'name':'r1','cell_type':'docpac','corpus_path':str(corpus),'path':str(db),'lifecycle':'watch','watch_path':str(corpus),'active':1,'unlisted':1}])
        scan_docpac_cells(_mock_embed_fn, {})
        conn = sqlite3.connect(str(db)); srcs=[r[0] for r in conn.execute("SELECT source_path FROM _raw_sources")]; conn.close()
        assert any('/teams/' in (s or '') for s in srcs), "teams/ must be indexed"
        assert not any('/places/' in (s or '') for s in srcs), "places/ must be EXCLUDED"

    def test_2_no_exclude_walks_normally(self, tmp_path, monkeypatch):
        corpus = tmp_path/"root2"; corpus.mkdir()
        (corpus/"places").mkdir(); (corpus/"places"/"doc.md").write_text("# P\n\n## S\n\nx\n")
        db = self._cell(tmp_path, exclude=None)  # no exclude_dirs meta
        self._reg(monkeypatch, [{'name':'r2','cell_type':'docpac','corpus_path':str(corpus),'path':str(db),'lifecycle':'watch','watch_path':str(corpus),'active':1,'unlisted':1}])
        scan_docpac_cells(_mock_embed_fn, {})
        conn = sqlite3.connect(str(db)); srcs=[r[0] for r in conn.execute("SELECT source_path FROM _raw_sources")]; conn.close()
        assert any('/places/' in (s or '') for s in srcs), "no exclude → places/ walked normally (zero regression)"

    def test_3_exclude_is_per_cell(self, tmp_path, monkeypatch):
        # two cells over the SAME corpus, one excludes places, one doesn't
        corpus = tmp_path/"root3"; corpus.mkdir()
        (corpus/"places").mkdir(); (corpus/"places"/"doc.md").write_text("# P\n\n## S\n\nx\n")
        (corpus/"a.md").write_text("# A\n\n## S\n\nx\n")
        db_ex = self._cell(tmp_path, exclude=['places']); db_no = self._cell(tmp_path, exclude=None)
        self._reg(monkeypatch, [
            {'name':'ex','cell_type':'docpac','corpus_path':str(corpus),'path':str(db_ex),'lifecycle':'watch','watch_path':str(corpus),'active':1,'unlisted':1},
            {'name':'no','cell_type':'docpac','corpus_path':str(corpus),'path':str(db_no),'lifecycle':'watch','watch_path':str(corpus),'active':1,'unlisted':1}])
        scan_docpac_cells(_mock_embed_fn, {})
        ex=[r[0] for r in sqlite3.connect(str(db_ex)).execute("SELECT source_path FROM _raw_sources")]
        no=[r[0] for r in sqlite3.connect(str(db_no)).execute("SELECT source_path FROM _raw_sources")]
        assert not any('/places/' in (s or '') for s in ex), "excluding cell: no places"
        assert any('/places/' in (s or '') for s in no), "non-excluding cell: has places (independent)"
