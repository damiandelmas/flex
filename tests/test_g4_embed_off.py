"""Embed-off: index_file with no_embed (or a cell self-declaring _meta.embed=false)
produces a structurally byte-identical cell — the ONLY delta is the two embedding
columns (_raw_chunks.embedding + _raw_sources.embedding), a control-flow
difference only, so a docpac cell can serve structure with incremental refresh."""
import sqlite3
import tempfile
from pathlib import Path

from flex.modules.docpac.compile.worker import index_file, set_cell_embed, _cell_is_no_embed
from flex.modules.docpac.compile.init import SCHEMA_DDL

NOTES = {
    "a.md": "---\ndoc_type: changelog\n---\n# Alpha\n\nfirst body.\n\n## Detail\n\nnested body.\n",
    "b.md": "---\ndoc_type: plan\n---\n# Beta\n\nplan body here.\n",
}


def _corpus():
    d = Path(tempfile.mkdtemp())
    (d / "context.json").write_text('{"name":"g4"}')
    for name, txt in NOTES.items():
        (d / name).write_text(txt)
    return d


def _fake_embed(texts):
    import numpy as np
    return np.array([[float(len(t) % 7) + 0.1] * 8 for t in texts], dtype=np.float32)


def _stamp_identity(conn):
    """Reconstruct the SOMA fs-identity edge a REAL cell carries — one
    `_edges_fs_identity` row per source. Test corpora live under /tmp, which SOMA's
    identity-applicability EXCLUDES from minting (so fixtures never pollute the shared
    ~/.soma authority), so `index_file` deliberately skips the stamp and the table is
    never created. This fixture step rebuilds the edge deterministically (mirroring
    the product's `_deterministic_file_uuid` fallback) so the parity projection
    reflects a real cell. Uses the worker's canonical DDL verbatim (single-sourced)."""
    import hashlib
    from flex.modules.docpac.compile.worker import _FS_IDENTITY_DDL
    conn.execute(_FS_IDENTITY_DDL)
    for (sid,) in conn.execute("SELECT source_id FROM _raw_sources ORDER BY source_id").fetchall():
        uuid = hashlib.sha1(sid.encode()).hexdigest()
        conn.execute(
            "INSERT OR REPLACE INTO _edges_fs_identity (source_id, file_uuid) VALUES (?,?)",
            (sid, uuid),
        )


def _build(d, *, no_embed_param=False, declare_meta=False):
    conn = sqlite3.connect(":memory:")
    conn.executescript(SCHEMA_DDL)
    if declare_meta:
        set_cell_embed(conn, False)
    for f in sorted(d.glob("*.md")):
        index_file(conn, str(f), _fake_embed, corpus_root=str(d), no_embed=no_embed_param)
    _stamp_identity(conn)
    return conn


def _proj(conn):
    return dict(
        sources=conn.execute(
            "SELECT source_id,doc_type,temporal,title,type,status,keywords "
            "FROM _raw_sources ORDER BY source_id").fetchall(),
        chunks=conn.execute("SELECT id,content FROM _raw_chunks ORDER BY id").fetchall(),
        types=conn.execute(
            "SELECT chunk_id,temporal,doc_type,facet,section_title,yaml_type,yaml_status "
            "FROM _types_docpac ORDER BY chunk_id").fetchall(),
        edges_source=conn.execute(
            "SELECT chunk_id,source_id,source_type,position FROM _edges_source ORDER BY chunk_id").fetchall(),
        tree=conn.execute(
            "SELECT id,parent_id,relation,depth FROM _edges_tree ORDER BY id,parent_id").fetchall(),
        identity=conn.execute(
            "SELECT source_id,file_uuid FROM _edges_fs_identity ORDER BY source_id").fetchall(),
    )


def test_embed_off_param_invariant_projection_identical():
    d = _corpus()
    on = _build(d, no_embed_param=False)
    off = _build(d, no_embed_param=True)
    pon, poff = _proj(on), _proj(off)
    for k in pon:
        assert pon[k] == poff[k], f"invariant projection [{k}] diverged under embed-off"


def test_embed_off_only_delta_is_embeddings():
    d = _corpus()
    on = _build(d, no_embed_param=False)
    off = _build(d, no_embed_param=True)
    on_ch = [r[0] for r in on.execute("SELECT embedding FROM _raw_chunks")]
    off_ch = [r[0] for r in off.execute("SELECT embedding FROM _raw_chunks")]
    assert all(x is not None for x in on_ch) and all(x is None for x in off_ch)
    on_src = [r[0] for r in on.execute("SELECT embedding FROM _raw_sources")]
    off_src = [r[0] for r in off.execute("SELECT embedding FROM _raw_sources")]
    assert all(x is not None for x in on_src) and all(x is None for x in off_src)


def test_cell_self_declares_embed_off_wins_over_caller():
    # A cell stamped _meta.embed=false must stay embed-off even when a real
    # embed_fn is passed and no_embed=False — the cell's declaration is authoritative.
    d = _corpus()
    conn = _build(d, no_embed_param=False, declare_meta=True)
    assert _cell_is_no_embed(conn) is True
    ch = [r[0] for r in conn.execute("SELECT embedding FROM _raw_chunks")]
    assert all(x is None for x in ch), "self-declared embed-off cell must not embed"
