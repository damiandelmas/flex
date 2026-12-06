"""
Shared embedding pipeline for all cell modules.

embed_new(db) embeds NULL chunks, then mean-pools source embeddings.
Tries Rust binary (flex-embed) first for speed, falls back to Python ONNX.
Handles orphan recovery and batched commits (WAL safety).

Usage:
    from flex.compile.embed import embed_new
    embedded = embed_new(db)
"""

import numpy as np
import os
import shutil
import subprocess
import sys


def _cell_tag(db) -> str | None:
    """Read the cell's `vec:model` tag (None = untagged/default)."""
    from flex.core import get_meta

    return get_meta(db, "vec:model")


def _has_table(db, name: str) -> bool:
    return db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def _resolve_ingest_target(db):
    """Resolve (embed_doc_fn, dim) to embed NEW chunks with, from the cell's
    `vec:model` tag — routes through the same inline resolver engine.py/
    execute.py/cli.py use, so ingest never diverges from serving.

    minilm / absent -> bundled default embedder @ STORE_DIM (128) — unchanged,
    byte-identical to the legacy path.
    nomic-v1.5 / nomic-v1.5-fp32 -> the dedicated Nomic embedder (int8 or
    fp32, per tag) at its NATIVE 768 (no Matryoshka slice). serve_dim slicing
    happens at query/serve time, not at ingest time.
    Unknown explicit tags and missing tagged models fail closed in
    `_query_embedder_for`; falling back would silently mix vector spaces.
    """
    from flex.engine import _query_embedder_for
    from flex.onnx.embed import STORE_DIM

    tag = _cell_tag(db)
    dim = 768 if tag in ('nomic-v1.5', 'nomic-v1.5-fp32') else STORE_DIM
    from flex.limits import cell_window_tokens
    from flex.semantic_client import document_encoder, service_only_enabled
    # The window is the cell's own declaration (_meta vec:window_tokens).  A
    # cell that predates it keeps the embedder's own window, as before.
    window = cell_window_tokens(db)
    if service_only_enabled():
        # A cell with no vec:model tag is a legacy MiniLM cell (see above); the
        # client itself never chooses a model.
        return document_encoder(tag or 'minilm', dim, window_tokens=window), dim, tag
    _, embed_doc = _query_embedder_for(tag, serve_dim=dim)
    if window:
        _embed_doc = embed_doc
        embed_doc = lambda texts, **kw: _embed_doc(texts, **{"window_tokens": window, **kw})
    return embed_doc, dim, tag


def ensure_initial_vector_contract(db) -> str | None:
    """Declare the fp32 Nomic contract before a fresh cell's first vector.

    Existing untagged cells that already contain vectors remain legacy MiniLM
    cells.  The helper deliberately does *not* commit: ingestion may be inside
    a savepoint, and contract metadata must share that publication boundary.
    """
    tag = _cell_tag(db)
    if tag is not None:
        return tag

    # (a NEW cell also declares its window below, with the model)
    vector_tables = [
        table for table in ("_raw_chunks", "_raw_sources")
        if _has_table(db, table)
    ]
    if not vector_tables:
        return None

    for table in vector_tables:
        has_vectors = db.execute(
            f"SELECT EXISTS(SELECT 1 FROM {table} WHERE embedding IS NOT NULL)"
        ).fetchone()[0]
        if has_vectors:
            return None

    from flex.retrieve.embeddings import set_active_model

    # A surface with no vectors is new even when it still carries the legacy
    # `_meta` spelling. `set_active_model()` promotes that spelling to the
    # canonical metadata relation, preserving its compatibility view. Keep
    # the writes inside the caller's transaction: an aborted publication must
    # not leave a model contract without the rows it describes.
    set_active_model(db, "nomic-v1.5-fp32", 256, commit=False)
    from flex.envelope import metadata_relation

    relation = metadata_relation(db)
    assert relation is not None
    db.execute(
        f"INSERT INTO {relation}(key,value) VALUES('embedding_model',?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        ("nomic-embed-text-v1.5-fp32",),
    )
    db.execute(
        f"INSERT INTO {relation}(key,value) VALUES('embedding_dim','768') "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
    )
    from flex.limits import declare_cell_window_tokens
    declare_cell_window_tokens(db)
    return "nomic-v1.5-fp32"


def embed_new(db, batch_size=128, commit_every=500, enrich_fn=None):
    """Embed all chunks missing embeddings, then mean-pool sources.

    Priority: Rust flex-embed (subprocess) → Python ONNX (in-process).
    The Rust binary is tag-blind (fixed `flex-embed` binary, no per-cell model
    selection) — it is only used for untagged/minilm cells; a nomic-tagged
    cell is always routed to the Python path so it never gets MiniLM vectors
    via Rust.

    Args:
        enrich_fn: Optional callable(str) -> str that transforms content
            before embedding. The stored content in _raw_chunks is NOT
            modified — enrichment is applied only to what the embedder sees.
            When provided, forces the Python path (Rust binary embeds raw).

    Returns the number of chunks embedded.
    """
    # Check if there's work to do
    null_count = db.execute(
        "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
    ).fetchone()[0]

    if null_count == 0:
        _recover_orphaned_sources(db, commit_every)
        return 0

    tag = ensure_initial_vector_contract(db)
    tag_blind_ok = tag is None or tag == 'minilm'

    # enrich_fn requires Python path (Rust binary can't call Python); a
    # nomic-tagged cell also forces Python (Rust has no per-cell model
    # selection and would silently write MiniLM vectors).
    if enrich_fn is None and tag_blind_ok:
        # Release WAL locks so Rust subprocess can write
        db.commit()
        rust_count = _try_rust_embed(db)
        if rust_count is not None:
            return rust_count

    # Fallback: Python ONNX (or forced by enrich_fn / non-default tag)
    return _python_embed(db, batch_size, commit_every, enrich_fn=enrich_fn)


def _try_rust_embed(db):
    """Try flex-embed Rust binary via subprocess. Returns count or None.

    Caller MUST have already confirmed the cell's tag is tag-blind-safe
    (None/'minilm') — this function has no per-cell model awareness."""
    db_path = _get_db_path(db)
    if not db_path:
        return None

    binary = _find_rust_binary()
    if not binary:
        return None

    flex_home = os.environ.get("FLEX_HOME", os.path.expanduser("~/.flex"))
    model_dir = os.path.join(flex_home, "models")

    # Find ORT shared library (from Python onnxruntime package)
    ort_lib_dir = _find_ort_lib()
    env = os.environ.copy()
    if ort_lib_dir:
        env["ORT_DYLIB_PATH"] = ort_lib_dir
        env["LD_LIBRARY_PATH"] = ort_lib_dir + ":" + env.get("LD_LIBRARY_PATH", "")

    try:
        result = subprocess.run(
            [binary, db_path, "--model-dir", model_dir],
            capture_output=True, text=True, timeout=600, env=env,
        )
        if result.returncode == 0:
            for line in result.stdout.strip().split('\n'):
                if line.startswith('embedded '):
                    count = int(line.split()[1])
                    if count:
                        from flex.retrieve.vector_generation import bump_vector_generation
                        bump_vector_generation(db, "_raw_chunks")
                        db.commit()
                    print(f"[flex-embed] {count} chunks (Rust)", file=sys.stderr)
                    return count
            return 0
        else:
            print(f"[flex-embed] failed (exit {result.returncode}), falling back to Python",
                  file=sys.stderr)
            return None
    except (subprocess.TimeoutExpired, FileNotFoundError, OSError):
        return None


def _python_embed(db, batch_size=64, commit_every=500, enrich_fn=None):
    """Python ONNX fallback — streams in batches to bound memory.

    Embedder + dim are resolved from the cell's `vec:model` tag (see
    _resolve_ingest_target) — a nomic-tagged cell embeds new chunks with the
    Nomic embedder at native 768d, not the bundled MiniLM default."""
    total = db.execute(
        "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
    ).fetchone()[0]

    if total == 0:
        _recover_orphaned_sources(db, commit_every)
        return 0

    embed_doc, dim, _tag = _resolve_ingest_target(db)
    embedded = 0

    while True:
        rows = db.execute(
            "SELECT id, content FROM _raw_chunks WHERE embedding IS NULL "
            "ORDER BY LENGTH(content) LIMIT ?",
            (commit_every,)
        ).fetchall()

        if not rows:
            break

        chunk_ids = [r[0] for r in rows]
        texts = [r[1] for r in rows]

        # Optional enrichment — transform what the embedder sees, not what's stored
        if enrich_fn is not None:
            texts = [enrich_fn(t) for t in texts]

        from flex.compile.windows import (
            embed_with_windows, ensure_window_table, store_windows)
        embeddings, windows = embed_with_windows(
            embed_doc, texts, batch_size=batch_size)
        ensure_window_table(db)

        for i, chunk_id in enumerate(chunk_ids):
            blob = embeddings[i].astype(np.float32).tobytes()
            db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = ?",
                       (blob, chunk_id))
            store_windows(db, chunk_id, windows[i])

        from flex.retrieve.vector_generation import bump_vector_generation
        bump_vector_generation(db, "_raw_chunks")
        db.commit()
        embedded += len(chunk_ids)

        if total > 1000:
            print(f"\r  {embedded}/{total} ({embedded*100//total}%)",
                  end="", flush=True, file=sys.stderr)

    if total > 1000:
        print(file=sys.stderr)

    if _has_table(db, "_raw_sources") and _has_table(db, "_edges_source"):
        sources = db.execute("""
            SELECT DISTINCT e.source_id FROM _edges_source e
            JOIN _raw_sources s ON e.source_id = s.source_id
            WHERE s.embedding IS NULL
        """).fetchall()
        _mean_pool_sources(db, sources, commit_every)
    return embedded


def _get_db_path(db):
    """Extract file path from an open sqlite3 connection."""
    try:
        row = db.execute("PRAGMA database_list").fetchone()
        path = row[2] if row else None
        return path if path and path != ':memory:' and path != '' else None
    except Exception:
        return None


def _find_rust_binary():
    """Find flex-embed binary: ~/.flex/bin/ → PATH → adjacent to package."""
    flex_home = os.environ.get("FLEX_HOME", os.path.expanduser("~/.flex"))
    candidates = [
        os.path.join(flex_home, "bin", "flex-embed"),
        shutil.which("flex-embed"),
    ]
    # Also check if built locally (dev mode) — go up from flex/compile/ to repo root
    repo_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    candidates.append(os.path.join(repo_dir, "flex-embed", "target", "release", "flex-embed"))

    for c in candidates:
        if c and os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    return None


def _find_ort_lib():
    """Find libonnxruntime.so from the Python onnxruntime package."""
    try:
        import onnxruntime
        ort_dir = os.path.join(os.path.dirname(onnxruntime.__file__), "capi")
        if os.path.isdir(ort_dir):
            return ort_dir
    except ImportError:
        pass
    return None


def _recover_orphaned_sources(db, commit_every=500):
    """Find and mean-pool sources orphaned by a previous crash."""
    if not (_has_table(db, "_raw_sources") and _has_table(db, "_edges_source")):
        return
    sources = db.execute("""
        SELECT DISTINCT e.source_id FROM _edges_source e
        JOIN _raw_sources s ON e.source_id = s.source_id
        WHERE s.embedding IS NULL
    """).fetchall()
    if sources:
        _mean_pool_sources(db, sources, commit_every)


def _mean_pool_sources(db, sources, commit_every=500):
    """Compute mean-pooled embeddings for sources from their chunks.

    Commits in batches to keep WAL size bounded. Guards against a source
    whose chunks mix dims (e.g. old MiniLM-128 chunks + newly tag-aware
    Nomic-768 chunks landing in the same _raw_chunks.embedding column) — keeps
    only the dominant dim among that
    source's chunks, mirroring VectorCache.load_from_db's guard, so np.mean
    never sees ragged vectors.
    """
    for idx, (source_id,) in enumerate(sources):
        chunk_rows = db.execute("""
            SELECT c.embedding FROM _raw_chunks c
            JOIN _edges_source e ON c.id = e.chunk_id
            WHERE e.source_id = ? AND c.embedding IS NOT NULL
        """, (source_id,)).fetchall()

        if not chunk_rows:
            continue

        vecs = [np.frombuffer(r[0], dtype=np.float32) for r in chunk_rows]
        dims = [v.shape[0] for v in vecs]
        if len(set(dims)) > 1:
            dominant = max(set(dims), key=dims.count)
            vecs = [v for v, d in zip(vecs, dims) if d == dominant]
            print(f"_mean_pool_sources: source {source_id} has mixed-dim chunks "
                  f"(kept {dominant}d, dropped {len(dims) - len(vecs)})",
                  file=sys.stderr)

        mean_vec = np.mean(vecs, axis=0).astype(np.float32)
        norm = np.linalg.norm(mean_vec)
        if norm > 0:
            mean_vec = mean_vec / norm

        db.execute("UPDATE _raw_sources SET embedding = ? WHERE source_id = ?",
                   (mean_vec.tobytes(), source_id))

        if (idx + 1) % commit_every == 0:
            from flex.retrieve.vector_generation import bump_vector_generation
            bump_vector_generation(db, "_raw_sources")
            db.commit()
    if sources:
        from flex.retrieve.vector_generation import bump_vector_generation
        bump_vector_generation(db, "_raw_sources")
        db.commit()

    db.commit()
