"""The docpac watch-scan ingest path is tag-aware.

The daemon hands ONE shared MiniLM `encode_fn` to the drain for EVERY watched
cell. A cell tagged `nomic-v1.5` is served from the Nomic-768 column, so
embedding its new chunks with MiniLM-128 would silently corrupt it across
spaces. `index_file` therefore resolves the doc embedder PER CELL from that
cell's `vec:model` tag (as `flex.compile.embed._resolve_ingest_target` does
for the batch path). On minilm and untagged cells the caller's `encode_fn` is
used as it is.

Uses synthetic file-backed docpac cells under pytest's tmp_path, NEVER a real
~/.flex/cells/*.db, and a fake deterministic Nomic embedder (as the
`fake_nomic` fixture in tests/test_reembed.py does).
"""
import hashlib
import sqlite3

import numpy as np
import pytest

from flex.modules.docpac.compile.worker import index_file, scan_docpac_cells

MINILM_DIM = 128
NOMIC_DIM = 768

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


def _make_cell(db_path, tag=None):
    """A synthetic file-backed docpac cell — optionally `vec:model`-tagged."""
    conn = sqlite3.connect(str(db_path))
    conn.executescript(DOCPAC_DDL)
    if tag is not None:
        conn.execute("INSERT INTO _meta (key, value) VALUES ('vec:model', ?)", (tag,))
    conn.commit()
    conn.close()


def _write_md(path, content="# Title\n\n## Section\n\nSome fresh watched content.\n"):
    path.write_text(content, encoding='utf-8')
    return path


def _shared_minilm_encode_fn(texts):
    """The ONE shared MiniLM-shaped `encode_fn` that
    a caller hands to scan_docpac_cells -> index_file for EVERY watched cell — this is the tag-BLIND caller
    default that must not leak into nomic-tagged cells."""
    return np.array([[0.1] * MINILM_DIM for _ in texts], dtype=np.float32)


# ---------------------------------------------------------------------------
# Fake Nomic embedder — deterministic, no real ONNX model required.
# ---------------------------------------------------------------------------

def _fake_nomic_encode(texts, prefix=None, matryoshka_dim=None, **kw):
    single = isinstance(texts, str)
    items = [texts] if single else list(texts)
    dim = matryoshka_dim or NOMIC_DIM
    out = []
    for t in items:
        base = t
        for p in ("search_document: ", "search_query: "):
            if base.startswith(p):
                base = base[len(p):]
                break
        seed = int(hashlib.md5(base.encode("utf-8")).hexdigest(), 16) % (2 ** 32)
        rng = np.random.RandomState(seed)
        full = rng.randn(NOMIC_DIM).astype(np.float32)
        v = full[:dim]
        norm = np.linalg.norm(v)
        if norm > 0:
            v = v / norm
        out.append(v.astype(np.float32))
    arr = np.array(out, dtype=np.float32)
    return arr[0] if single else arr


class _FakeNomicEmbedder:
    def encode(self, text, prefix=None, matryoshka_dim=None, **kw):
        return _fake_nomic_encode(text, prefix=prefix, matryoshka_dim=matryoshka_dim, **kw)


@pytest.fixture
def fake_nomic(monkeypatch, tmp_path):
    """Make engine._query_embedder_for's Nomic branch resolve to the fake
    embedder — used by index_file's per-cell resolver — instead of requiring
    the real ONNX Nomic model on disk (same pattern as test_reembed.py)."""
    from flex import embedder as _engine
    fake_model_path = tmp_path / "fake_nomic_model.onnx"
    fake_model_path.write_text("existence-check only, never opened")
    monkeypatch.setattr(_engine, "_NOMIC_MODEL_PATH", fake_model_path)
    monkeypatch.setattr(_engine, "_get_nomic_embedder", lambda: _FakeNomicEmbedder())
    monkeypatch.setattr(_engine, "_nomic_embedder", None)
    return fake_model_path


def _chunk_embedding_dims(db_path):
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            "SELECT embedding FROM _raw_chunks WHERE embedding IS NOT NULL").fetchall()
        return [len(r[0]) // 4 for r in rows]  # float32 blobs
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# index_file — the per-file primitive both scan_docpac_cells and
# scan_docpac_cells funnel through.
# ---------------------------------------------------------------------------

class TestIndexFileTagAware:
    def test_nomic_tagged_cell_embeds_at_768(self, tmp_path, fake_nomic):
        db_path = tmp_path / "nomic_cell.db"
        _make_cell(db_path, tag='nomic-v1.5')

        corpus = tmp_path / "ctx"; corpus.mkdir()
        f = _write_md(corpus / "260710-new.md")

        conn = sqlite3.connect(str(db_path))
        # index_file is called with the SAME shared MiniLM encode_fn the real
        # watch-scan drain hands every watched cell. This
        # shared fn must not be used regardless of the cell's tag.
        result = index_file(conn, str(f), _shared_minilm_encode_fn, corpus_root=corpus)
        conn.commit()
        conn.close()

        assert result is True
        dims = _chunk_embedding_dims(db_path)
        assert dims, "expected at least one embedded chunk"
        assert all(d == NOMIC_DIM for d in dims), (
            f"nomic-tagged cell's new chunk(s) must be {NOMIC_DIM}-dim (Nomic), got {dims}")

    def test_minilm_tagged_cell_embeds_at_128_unchanged(self, tmp_path, fake_nomic):
        db_path = tmp_path / "minilm_cell.db"
        _make_cell(db_path, tag='minilm')

        corpus = tmp_path / "ctx"; corpus.mkdir()
        f = _write_md(corpus / "260710-new.md")

        conn = sqlite3.connect(str(db_path))
        result = index_file(conn, str(f), _shared_minilm_encode_fn, corpus_root=corpus)
        conn.commit()
        conn.close()

        assert result is True
        dims = _chunk_embedding_dims(db_path)
        assert dims and all(d == MINILM_DIM for d in dims)

    def test_untagged_cell_embeds_at_128_unchanged(self, tmp_path, fake_nomic):
        """Untagged == legacy path — the
        caller's shared encode_fn is used exactly as before, unresolved."""
        db_path = tmp_path / "untagged_cell.db"
        _make_cell(db_path, tag=None)

        corpus = tmp_path / "ctx"; corpus.mkdir()
        f = _write_md(corpus / "260710-new.md")

        conn = sqlite3.connect(str(db_path))
        result = index_file(conn, str(f), _shared_minilm_encode_fn, corpus_root=corpus)
        conn.commit()
        conn.close()

        assert result is True
        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT embedding FROM _raw_chunks WHERE embedding IS NOT NULL").fetchall()
        conn.close()
        # exact bytes match the shared mock's fixed 0.1-vector output — proves
        # the untagged path is untouched, not merely "same shape".
        expected = np.array([0.1] * MINILM_DIM, dtype=np.float32).tobytes()
        assert rows and all(r[0] == expected for r in rows)

    def test_nomic_model_missing_fails_closed_without_mixing_space(self, tmp_path, monkeypatch):
        import importlib
        monkeypatch.setattr(importlib.import_module("flex.embedder"), "_NOMIC_MODEL_PATH", tmp_path / "does-not-exist.onnx")

        db_path = tmp_path / "nomic_missing.db"
        _make_cell(db_path, tag='nomic-v1.5')

        corpus = tmp_path / "ctx"; corpus.mkdir()
        f = _write_md(corpus / "260710-new.md")

        conn = sqlite3.connect(str(db_path))
        with pytest.raises(RuntimeError, match="requires missing model"):
            index_file(conn, str(f), _shared_minilm_encode_fn, corpus_root=corpus)
        conn.close()

        assert _chunk_embedding_dims(db_path) == []


# ---------------------------------------------------------------------------
# scan_docpac_cells — the actual watch-scan entrypoint the daemon calls with
# ONE shared encode_fn, proving it holds end-to-end through the drain,
# not just at index_file's call boundary.
# ---------------------------------------------------------------------------

class TestScanDocpacCellsTagAware:
    def _reg(self, monkeypatch, cells):
        import flex.registry as reg
        monkeypatch.setattr(reg, 'list_cells', lambda: cells)
        monkeypatch.setattr(reg, 'update_refresh_status', lambda *a, **kw: None)

    def test_watch_scan_routes_nomic_and_minilm_cells_correctly(
            self, tmp_path, monkeypatch, fake_nomic):
        nomic_db = tmp_path / "nomic.db"
        _make_cell(nomic_db, tag='nomic-v1.5')
        nomic_corpus = tmp_path / "nomic_ctx"; nomic_corpus.mkdir()
        _write_md(nomic_corpus / "doc.md")

        minilm_db = tmp_path / "minilm.db"
        _make_cell(minilm_db, tag=None)  # untagged == minilm
        minilm_corpus = tmp_path / "minilm_ctx"; minilm_corpus.mkdir()
        _write_md(minilm_corpus / "doc.md")

        self._reg(monkeypatch, [
            {'name': 'nomic-cell', 'cell_type': 'docpac', 'corpus_path': str(nomic_corpus),
             'path': str(nomic_db), 'lifecycle': 'watch', 'watch_path': str(nomic_corpus),
             'active': 1, 'unlisted': 1},
            {'name': 'minilm-cell', 'cell_type': 'docpac', 'corpus_path': str(minilm_corpus),
             'path': str(minilm_db), 'lifecycle': 'watch', 'watch_path': str(minilm_corpus),
             'active': 1, 'unlisted': 1},
        ])

        # ONE shared encode_fn for the whole drain — exactly what
        # claude_code/compile/worker.py hands drain_corpus -> scan_docpac_cells.
        stats = scan_docpac_cells(_shared_minilm_encode_fn, {})

        assert stats['indexed'] == 2

        nomic_dims = _chunk_embedding_dims(nomic_db)
        minilm_dims = _chunk_embedding_dims(minilm_db)
        assert nomic_dims and all(d == NOMIC_DIM for d in nomic_dims), (
            "nomic-tagged watched cell must NOT be embedded with the shared "
            f"MiniLM encode_fn — got dims {nomic_dims}")
        assert minilm_dims and all(d == MINILM_DIM for d in minilm_dims)
