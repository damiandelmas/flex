"""Tests for flex/compile/reembed.py — the copy-then-atomic-swap MiniLM->Nomic
column upgrade from MiniLM to Nomic.

Uses a synthetic MiniLM-128 cell built from scratch under pytest's tmp_path —
NEVER a real ~/.flex/cells/*.db — and a fake deterministic embedder so no
real ONNX Nomic model is required. The fake preserves the Matryoshka-nesting
invariant the real model has (`normalize(v_full[:d]) == native-d encode`), so
the tool's own internal vec_ops sanity probe (query @128 vs a column stored
@768) stays meaningful under the fake exactly as it would under the real
model.
"""
import hashlib
import sqlite3
from pathlib import Path

import numpy as np
import pytest

try:
    from flex.compile.reembed import reembed_cell, STORE_DIM, SERVE_DIM, STORE_MODEL
    _can_import = True
except ImportError:
    _can_import = False

pytestmark = [
    pytest.mark.skipif(not _can_import, reason="flex.compile.reembed not importable"),
    pytest.mark.unit,
]


@pytest.fixture(autouse=True)
def _isolate_flex_home(tmp_path, monkeypatch):
    """`_backup_path` reads `FLEX_HOME` from the environment — force every
    backup in this file into a scratch dir, never the real ~/.flex/backups/."""
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / ".flex-scratch"))


MINILM_DIM = 128
N_CHUNKS = 6


# =============================================================================
# Fake embedder — deterministic, Matryoshka-consistent, no real ONNX model
# =============================================================================

def _fake_encode(texts, prefix=None, matryoshka_dim=768, **kw):
    """Same base text (prefix stripped) -> the same vector at ANY requested
    dim, via slice-then-renormalize of one full-width deterministic vector —
    mirrors the real Nomic Matryoshka invariant this tool's verify step
    relies on."""
    single = isinstance(texts, str)
    items = [texts] if single else list(texts)
    out = []
    for t in items:
        base = t
        for p in ("search_document: ", "search_query: "):
            if base.startswith(p):
                base = base[len(p):]
                break
        seed = int(hashlib.md5(base.encode("utf-8")).hexdigest(), 16) % (2 ** 32)
        rng = np.random.RandomState(seed)
        full = rng.randn(768).astype(np.float32)
        dim = matryoshka_dim or 768
        v = full[:dim]
        norm = np.linalg.norm(v)
        if norm > 0:
            v = v / norm
        out.append(v.astype(np.float32))
    arr = np.array(out, dtype=np.float32)
    return arr[0] if single else arr


def _fake_embed_doc(texts, **kw):
    return _fake_encode(texts, prefix="search_document: ", matryoshka_dim=STORE_DIM, **kw)


class _FakeNomicEmbedder:
    def encode(self, text, prefix=None, matryoshka_dim=None, **kw):
        return _fake_encode(text, prefix=prefix, matryoshka_dim=matryoshka_dim or STORE_DIM, **kw)


@pytest.fixture
def fake_nomic(monkeypatch, tmp_path):
    """Make embedder._query_embedder_for's Nomic branches (int8 AND fp32)
    resolve to the fake embedder — used by the reembed tool's internal
    verify-step vec_ops probe — instead of requiring either real ONNX Nomic
    model on disk. reembed.STORE_MODEL is 'nomic-v1.5-fp32', so the verify
    probe resolves through the fp32 branch; the int8 branch is patched too
    for tests that exercise the legacy int8 path directly."""
    from flex import embedder as _engine
    fake_model_path = tmp_path / "fake_nomic_model.onnx"
    fake_model_path.write_text("existence-check only, never opened")
    fake_fp32_model_path = tmp_path / "fake_nomic_fp32_model.onnx"
    fake_fp32_model_path.write_text("existence-check only, never opened")
    monkeypatch.setattr(_engine, "_NOMIC_MODEL_PATH", fake_model_path)
    monkeypatch.setattr(_engine, "_get_nomic_embedder", lambda: _FakeNomicEmbedder())
    monkeypatch.setattr(_engine, "_nomic_embedder", None)
    monkeypatch.setattr(_engine, "_NOMIC_FP32_MODEL_PATH", fake_fp32_model_path)
    monkeypatch.setattr(_engine, "_get_nomic_fp32_embedder", lambda: _FakeNomicEmbedder())
    monkeypatch.setattr(_engine, "_nomic_fp32_embedder", None)
    # Questions would otherwise go to the real sqlite-ai model, outside the fake's space.
    monkeypatch.setattr("flex.retrieve.question.available", lambda: False)
    return fake_model_path


@pytest.fixture
def tmp_registry(tmp_path, monkeypatch):
    """Redirect flex.registry to a scratch FLEX_HOME so tests never touch a
    real registry or real cells."""
    reg_home = tmp_path / ".flex"
    monkeypatch.setattr("flex.registry.FLEX_HOME", reg_home)
    monkeypatch.setattr("flex.registry.REGISTRY_DB", reg_home / "registry.db")
    monkeypatch.setattr("flex.registry.CELLS_DIR", reg_home / "cells")
    monkeypatch.setenv("FLEX_HOME", str(reg_home))
    return reg_home


# =============================================================================
# Synthetic cell builder
# =============================================================================

def _make_minilm_cell(path: Path, n_chunks: int = N_CHUNKS) -> None:
    """Build a synthetic MiniLM-128 cell — chunk-atom schema, no vec:model
    tag (untagged == minilm). Scratch only."""
    conn = sqlite3.connect(str(path))
    conn.execute("""
        CREATE TABLE _raw_chunks (
            id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
        )""")
    conn.execute("""
        CREATE TABLE _raw_sources (
            source_id TEXT PRIMARY KEY, title TEXT, embedding BLOB
        )""")
    conn.execute("""
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL, source_id TEXT NOT NULL, position INTEGER
        )""")
    conn.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO _meta VALUES ('description', 'synthetic reembed test cell')")

    rng = np.random.RandomState(42)
    sources = ["src-a", "src-b"]
    for i in range(n_chunks):
        cid = f"chunk-{i}"
        content = f"synthetic test content number {i} about topic {'alpha' if i % 2 == 0 else 'beta'}"
        vec = rng.randn(MINILM_DIM).astype(np.float32)
        vec /= np.linalg.norm(vec)
        conn.execute(
            "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?,?,?,?)",
            (cid, content, vec.tobytes(), 1000 + i))
        source_id = sources[i % 2]
        conn.execute(
            "INSERT INTO _edges_source (chunk_id, source_id, position) VALUES (?,?,?)",
            (cid, source_id, i))
    for source_id in sources:
        vec = rng.randn(MINILM_DIM).astype(np.float32)
        vec /= np.linalg.norm(vec)
        conn.execute(
            "INSERT INTO _raw_sources (source_id, title, embedding) VALUES (?,?,?)",
            (source_id, source_id, vec.tobytes()))
    conn.commit()
    conn.close()


def _fake_encode_space(space_salt: str):
    """A second, INDEPENDENT content-correlated fake encoder — same shape
    (deterministic per base text, Matryoshka-consistent) as `_fake_encode`,
    but salted so its vectors for the SAME text land in a genuinely
    different space (near-zero correlation with `_fake_encode`'s output) —
    standing in for "int8 space" vs "fp32 space" without needing either real
    ONNX model."""
    def _encode(texts, prefix=None, matryoshka_dim=768, **kw):
        single = isinstance(texts, str)
        items = [texts] if single else list(texts)
        out = []
        for t in items:
            base = t
            for p in ("search_document: ", "search_query: "):
                if base.startswith(p):
                    base = base[len(p):]
                    break
            seed = int(hashlib.md5((space_salt + base).encode("utf-8")).hexdigest(), 16) % (2 ** 32)
            rng = np.random.RandomState(seed)
            full = rng.randn(768).astype(np.float32)
            dim = matryoshka_dim or 768
            v = full[:dim]
            norm = np.linalg.norm(v)
            if norm > 0:
                v = v / norm
            out.append(v.astype(np.float32))
        arr = np.array(out, dtype=np.float32)
        return arr[0] if single else arr
    return _encode


# "int8 space" fake — 768d already (mirrors an int8 cell where every
# chunk is ALREADY native-768d, so width alone can't distinguish it from a
# freshly fp32-embedded chunk).
_fake_encode_int8_space = _fake_encode_space("int8-space")
_fake_encode_fp32_space = _fake_encode_space("fp32-space")


def _make_int8_native768_cell(path: Path, n_chunks: int = N_CHUNKS) -> None:
    """Build a synthetic cell tagged `vec:model=nomic-v1.5` (legacy int8) whose
    chunks are ALREADY at native 768d/3072 bytes. Width cannot tell such a cell
    from a converted one, unlike the 128d MiniLM fixture, where a 128d->768d
    conversion is width-distinguishable."""
    conn = sqlite3.connect(str(path))
    conn.execute("""
        CREATE TABLE _raw_chunks (
            id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
        )""")
    conn.execute("""
        CREATE TABLE _raw_sources (
            source_id TEXT PRIMARY KEY, title TEXT, embedding BLOB
        )""")
    conn.execute("""
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL, source_id TEXT NOT NULL, position INTEGER
        )""")
    conn.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO _meta VALUES ('description', 'synthetic int8-native-768 test cell')")
    conn.execute("INSERT INTO _meta VALUES ('vec:model', 'nomic-v1.5')")
    conn.execute("INSERT INTO _meta VALUES ('vec:serve_dim', '128')")

    sources = ["src-a", "src-b"]
    for i in range(n_chunks):
        cid = f"chunk-{i}"
        content = f"synthetic int8-space content number {i} about topic {'alpha' if i % 2 == 0 else 'beta'}"
        vec = _fake_encode_int8_space(content, matryoshka_dim=768)
        conn.execute(
            "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?,?,?,?)",
            (cid, content, vec.tobytes(), 1000 + i))
        source_id = sources[i % 2]
        conn.execute(
            "INSERT INTO _edges_source (chunk_id, source_id, position) VALUES (?,?,?)",
            (cid, source_id, i))
    for source_id in sources:
        vec = _fake_encode_int8_space(f"source {source_id}", matryoshka_dim=768)
        conn.execute(
            "INSERT INTO _raw_sources (source_id, title, embedding) VALUES (?,?,?)",
            (source_id, source_id, vec.tobytes()))
    conn.commit()
    conn.close()


def _snapshot(path: Path) -> dict:
    """Everything that matters for a non-destruction / non-mutation compare."""
    conn = sqlite3.connect(str(path))
    chunks = conn.execute(
        "SELECT id, content, embedding, timestamp FROM _raw_chunks ORDER BY id").fetchall()
    sources = conn.execute(
        "SELECT source_id, title, embedding FROM _raw_sources ORDER BY source_id").fetchall()
    meta = conn.execute("SELECT key, value FROM _meta ORDER BY key").fetchall()
    conn.close()
    return {"chunks": chunks, "sources": sources, "meta": meta}


# =============================================================================
# dry-run: reports without mutating
# =============================================================================

def test_dry_run_reports_without_mutating(tmp_path):
    db_path = tmp_path / "synthetic.db"
    _make_minilm_cell(db_path)
    before = _snapshot(db_path)

    result = reembed_cell(str(db_path), dry_run=True)

    assert result["status"] == "dry-run"
    assert result["chunks"] == N_CHUNKS
    assert result["pending"] == N_CHUNKS  # all still 128d, none at 3072 bytes
    assert "eta_seconds" in result

    after = _snapshot(db_path)
    assert after == before


# =============================================================================
# the full convert: atomic swap, non-destruction, stamp
# =============================================================================

def test_reembed_converts_atomically(tmp_path, fake_nomic):
    db_path = tmp_path / "synthetic.db"
    _make_minilm_cell(db_path)
    before = _snapshot(db_path)

    result = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc, commit_every=2)

    assert result["status"] == "converted"
    assert result["chunks"] == N_CHUNKS
    assert result["backup"] is not None
    backup_path = Path(result["backup"])
    assert backup_path.exists()

    # --- non-destruction: the backup IS the original, byte-for-byte content ---
    assert _snapshot(backup_path) == before

    # --- live db now holds Nomic-768, correctly stamped, structurally sound ---
    conn = sqlite3.connect(str(db_path))
    try:
        quick = conn.execute("PRAGMA quick_check").fetchone()[0]
        assert quick == "ok"

        model = conn.execute("SELECT value FROM _meta WHERE key='vec:model'").fetchone()[0]
        serve_dim = conn.execute("SELECT value FROM _meta WHERE key='vec:serve_dim'").fetchone()[0]
        assert model == STORE_MODEL
        assert int(serve_dim) == SERVE_DIM

        rows = conn.execute("SELECT id, embedding FROM _raw_chunks").fetchall()
        assert len(rows) == N_CHUNKS
        for cid, blob in rows:
            assert len(blob) == STORE_DIM * 4

        source_rows = conn.execute("SELECT source_id, embedding FROM _raw_sources").fetchall()
        assert len(source_rows) == 2
        for sid, blob in source_rows:
            assert blob is not None
            assert len(blob) == STORE_DIM * 4
    finally:
        conn.close()

    # --- no leftover scratch files ---
    assert not (tmp_path / "synthetic.reembed.tmp").exists()
    assert not (tmp_path / "synthetic.reembed.tmp-wal").exists()
    assert not (tmp_path / "synthetic.reembed.tmp-shm").exists()


def test_reembed_clears_unverifiable_source_vectors(tmp_path, fake_nomic):
    db_path = tmp_path / "synthetic.db"
    _make_minilm_cell(db_path)
    conn = sqlite3.connect(str(db_path))
    stale = np.ones(MINILM_DIM, dtype=np.float32).tobytes()
    conn.execute(
        "INSERT INTO _raw_sources (source_id, title, embedding) VALUES (?,?,?)",
        ("orphan-source", "no chunks", stale),
    )
    conn.commit()
    conn.close()

    result = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc)

    assert result["status"] == "converted"
    conn = sqlite3.connect(str(db_path))
    try:
        embedding = conn.execute(
            "SELECT embedding FROM _raw_sources WHERE source_id='orphan-source'"
        ).fetchone()[0]
        assert embedding is None
    finally:
        conn.close()


def test_reembed_skips_already_converted_without_force(tmp_path, fake_nomic):
    db_path = tmp_path / "synthetic.db"
    _make_minilm_cell(db_path)
    first = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc)
    assert first["status"] == "converted"

    second = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc)
    assert second["status"] == "skipped"

    forced = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc, force=True)
    assert forced["status"] == "converted"


# =============================================================================
# kill-before-swap: live db untouched on any failure prior to os.replace
# =============================================================================

def test_kill_mid_reembed_leaves_live_db_untouched(tmp_path, fake_nomic):
    db_path = tmp_path / "synthetic.db"
    _make_minilm_cell(db_path)
    before = _snapshot(db_path)

    call_count = {"n": 0}

    def _crashing_embed_doc(texts, **kw):
        call_count["n"] += 1
        if call_count["n"] >= 2:
            raise RuntimeError("simulated crash mid-reembed")
        return _fake_embed_doc(texts, **kw)

    result = reembed_cell(str(db_path), embed_doc_fn=_crashing_embed_doc, commit_every=2)

    assert result["status"] == "error"
    assert "simulated crash" in result["reason"]

    # live db: completely unchanged content — still MiniLM, still queryable
    after = _snapshot(db_path)
    assert after == before

    tag = sqlite3.connect(str(db_path)).execute(
        "SELECT value FROM _meta WHERE key='vec:model'").fetchone()
    assert tag is None  # never stamped — the tag+column flip together, or not at all

    # no orphaned tmp / wal / shm files left behind
    assert not (tmp_path / "synthetic.reembed.tmp").exists()
    assert not (tmp_path / "synthetic.reembed.tmp-wal").exists()
    assert not (tmp_path / "synthetic.reembed.tmp-shm").exists()

    # a backup WAS made (it precedes the copy/reembed step) and is intact
    assert result["backup"] is not None
    assert _snapshot(Path(result["backup"])) == before


def test_reembed_wrong_width_embedder_leaves_live_db_untouched(tmp_path, fake_nomic):
    """A misbehaving embedder that returns the wrong width must never reach
    the live path — caught immediately (a hard guard against the WHERE-
    clause resumability check re-selecting the same wrong-width rows
    forever) — same non-destruction guarantee as any other mid-run failure."""
    db_path = tmp_path / "synthetic.db"
    _make_minilm_cell(db_path)
    before = _snapshot(db_path)

    def _wrong_width_embed_doc(texts, **kw):
        # Returns 384d instead of 768d.
        vecs = _fake_embed_doc(texts, **kw)
        return vecs[:, :384] if vecs.ndim == 2 else vecs[:384]

    result = reembed_cell(str(db_path), embed_doc_fn=_wrong_width_embed_doc)

    assert result["status"] == "error"
    assert "expected 768d" in result["reason"]
    assert _snapshot(db_path) == before
    assert not (tmp_path / "synthetic.reembed.tmp").exists()


# =============================================================================
# freeze/unfreeze via the registry (name-resolved path)
# =============================================================================

def test_reembed_freezes_and_unfreezes_ingest(tmp_registry, fake_nomic):
    from flex.registry import register_cell, get_cell_metadata

    db_path = tmp_registry / "cells" / "mycell.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    _make_minilm_cell(db_path)
    register_cell("mycell", db_path, active=True)

    result = reembed_cell("mycell", embed_doc_fn=_fake_embed_doc)
    assert result["status"] == "converted"

    meta = get_cell_metadata("mycell")
    assert meta["active"] == 1  # unfrozen at the end


def test_reembed_restores_parked_cell_to_inactive(tmp_registry, fake_nomic):
    from flex.registry import register_cell, get_cell_metadata

    db_path = tmp_registry / "cells" / "parked.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    _make_minilm_cell(db_path)
    register_cell("parked", db_path, active=False)

    result = reembed_cell("parked", embed_doc_fn=_fake_embed_doc)
    assert result["status"] == "converted"
    assert get_cell_metadata("parked")["active"] == 0


def test_reembed_refuses_unknown_source_space(tmp_path):
    db_path = tmp_path / "unknown.db"
    _make_minilm_cell(db_path)
    conn = sqlite3.connect(str(db_path))
    conn.execute("INSERT INTO _meta VALUES ('vec:model', 'typo-model')")
    conn.commit()
    conn.close()

    before = _snapshot(db_path)
    result = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc)
    assert result["status"] == "error"
    assert "cannot be inferred safely" in result["reason"]
    assert _snapshot(db_path) == before


# =============================================================================
# empty cell edge case
# =============================================================================

def test_reembed_empty_cell_is_trivial_noop(tmp_path):
    db_path = tmp_path / "empty.db"
    _make_minilm_cell(db_path, n_chunks=0)

    result = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc)
    assert result["status"] == "converted"
    assert result["chunks"] == 0

    conn = sqlite3.connect(str(db_path))
    model = conn.execute("SELECT value FROM _meta WHERE key='vec:model'").fetchone()[0]
    assert model == STORE_MODEL
    conn.close()


# =============================================================================
# CLI wiring: flex reembed --dry-run
# =============================================================================

def test_cli_reembed_dry_run(tmp_path, capsys, monkeypatch):
    from flex import cli, registry

    db_path = tmp_path / "synthetic.db"
    _make_minilm_cell(db_path)

    monkeypatch.setattr(registry, "resolve_cell",
                        lambda n: db_path if n == "synthetic" else None)

    class Args:
        cells = ["synthetic"]
        dry_run = True
        force = False

    cli.cmd_reembed(Args())

    out = capsys.readouterr().out
    assert "pending" in out
    assert "total chunks" in out

    # confirm truly no mutation happened via the CLI path either
    tag = sqlite3.connect(str(db_path)).execute(
        "SELECT value FROM _meta WHERE key='vec:model'").fetchone()
    assert tag is None


def test_cli_reembed_passes_registry_name_to_preserve_freeze_semantics(
        tmp_path, monkeypatch):
    from flex import cli, registry

    db_path = tmp_path / "opaque-storage-name.db"
    _make_minilm_cell(db_path)
    monkeypatch.setattr(
        registry, "resolve_cell", lambda n: db_path if n == "friendly-name" else None
    )
    seen = []

    def fake_reembed(target, **kwargs):
        seen.append(target)
        return {"status": "converted", "chunks": 0, "backup": None}

    monkeypatch.setattr("flex.compile.reembed.reembed_cell", fake_reembed)
    monkeypatch.setattr(cli, "_quiesce_services_for_exclusive_work", lambda: {"stopped": [], "direct": False})
    monkeypatch.setattr(cli, "_resume_services_after_exclusive_work", lambda _receipt: None)

    class Args:
        cells = ["friendly-name"]
        dry_run = False
        force = False

    cli.cmd_reembed(Args())
    assert seen == ["friendly-name"]


def test_cli_reembed_quiesces_before_mutating_and_restores_after(monkeypatch):
    from flex import cli, registry

    events = []
    monkeypatch.setattr(registry, "resolve_cell", lambda _name: Path("/tmp/example.db"))
    monkeypatch.setattr(
        cli, "_quiesce_services_for_exclusive_work",
        lambda: events.append("pause") or {"stopped": ["flex-worker"], "direct": False},
    )
    monkeypatch.setattr(
        cli, "_resume_services_after_exclusive_work",
        lambda receipt: events.append(("resume", receipt["stopped"])),
    )
    monkeypatch.setattr(
        "flex.compile.reembed.reembed_cell",
        lambda *_args, **_kwargs: events.append("reembed") or {
            "status": "converted", "chunks": 1, "backup": None,
        },
    )

    class Args:
        cells = ["example"]
        dry_run = False
        force = False

    cli.cmd_reembed(Args())
    assert events == ["pause", "reembed", ("resume", ["flex-worker"])]


def test_cli_reembed_exits_nonzero_when_any_named_cell_is_unknown(monkeypatch):
    from flex import cli, registry

    monkeypatch.setattr(registry, "resolve_cell", lambda _name: None)

    class Args:
        cells = ["missing"]
        dry_run = True
        force = False

    with pytest.raises(SystemExit) as exc:
        cli.cmd_reembed(Args())
    assert exc.value.code == 1


def test_reembed_skips_structural_only_cell(tmp_path):
    db_path = tmp_path / "structural.db"
    _make_minilm_cell(db_path)
    conn = sqlite3.connect(str(db_path))
    conn.execute("INSERT INTO _meta VALUES ('embed', 'false')")
    conn.commit()
    conn.close()

    before = _snapshot(db_path)
    result = reembed_cell(str(db_path), embed_doc_fn=_fake_embed_doc)

    assert result == {
        "cell": "structural",
        "status": "skipped",
        "reason": "database is structural-only (embed=false)",
    }
    assert _snapshot(db_path) == before


# =============================================================================
# =============================================================================
# int8 -> fp32 at the same width must NOT silently no-op.
#
# Selecting only rows that are not 768d wide matches none of an int8 cell, yet
# the tag would be stamped on the int8 vectors. A loose vec_ops probe cannot
# catch it, since int8 and fp32 cosines are close. The test needs BOTH the
# 768d-native fixture and content-correlated fake vectors (a constant fake can't
# fail the cosine guard).
#

class _FakeSpaceEmbedder:
    """Like _FakeNomicEmbedder, but backed by a specific space-salted encode
    function -- so the verify step's vec_ops probe (which resolves a QUERY
    embedder independently of embed_doc_fn) stays consistent with whatever
    space embed_doc_fn actually wrote."""
    def __init__(self, encode_fn):
        self._encode_fn = encode_fn

    def encode(self, text, prefix=None, matryoshka_dim=None, **kw):
        return self._encode_fn(text, prefix=prefix, matryoshka_dim=matryoshka_dim or STORE_DIM, **kw)


def test_int8_native768_cell_actually_reembeds_not_silent_noop(tmp_path, fake_nomic, monkeypatch):
    # The verify step's vec_ops probe resolves its OWN query embedder via
    # embedder._get_nomic_fp32_embedder, independent of embed_doc_fn -- point
    # it at the same fp32-space encoder this test converts with, so the
    # probe is testing the conversion, not a fixture mismatch.
    from flex import embedder as _engine
    monkeypatch.setattr(_engine, "_get_nomic_fp32_embedder",
                         lambda: _FakeSpaceEmbedder(_fake_encode_fp32_space))
    monkeypatch.setattr(_engine, "_nomic_fp32_embedder", None)
    # Questions would otherwise go to the real sqlite-ai model, outside the fake's space.
    monkeypatch.setattr("flex.retrieve.question.available", lambda: False)

    db_path = tmp_path / "int8-synthetic.db"
    _make_int8_native768_cell(db_path)

    conn = sqlite3.connect(str(db_path))
    before_vecs = {
        cid: np.frombuffer(blob, dtype=np.float32)
        for cid, blob in conn.execute("SELECT id, embedding FROM _raw_chunks")
    }
    conn.close()

    result = reembed_cell(str(db_path), embed_doc_fn=_fake_encode_fp32_space)

    assert result["status"] == "converted"
    # chunks must be N_CHUNKS, not 0: a width-only
    # WHERE selects nothing because these rows are already 768d/3072 bytes.
    assert result["chunks"] == N_CHUNKS

    conn = sqlite3.connect(str(db_path))
    model = conn.execute("SELECT value FROM _meta WHERE key='vec:model'").fetchone()[0]
    assert model == STORE_MODEL  # nomic-v1.5-fp32

    after_rows = conn.execute("SELECT id, content, embedding FROM _raw_chunks").fetchall()
    conn.close()
    assert len(after_rows) == N_CHUNKS

    for cid, content, blob in after_rows:
        after_vec = np.frombuffer(blob, dtype=np.float32)
        assert len(blob) == STORE_DIM * 4

        # The stored vector must now be the FP32-space fake, not a leftover
        # of the original int8-space fake -- proves the conversion actually
        # ran, not just that the tag got stamped.
        expected_fp32 = _fake_encode_fp32_space(content, matryoshka_dim=STORE_DIM)
        cos_to_fp32 = float(np.dot(after_vec, expected_fp32) /
                             (np.linalg.norm(after_vec) * np.linalg.norm(expected_fp32)))
        assert cos_to_fp32 > 0.999, (
            f"chunk {cid!r}: stored vector doesn't match the fp32-space embedder "
            f"(cos={cos_to_fp32:.4f}) -- looks like a silent no-op")

        # And it must have MOVED from the original int8-space vector.
        before_vec = before_vecs[cid]
        cos_to_int8 = float(np.dot(after_vec, before_vec) /
                             (np.linalg.norm(after_vec) * np.linalg.norm(before_vec)))
        assert cos_to_int8 < 0.9, (
            f"chunk {cid!r}: stored vector barely moved from its int8-space original "
            f"(cos={cos_to_int8:.4f}) -- looks like a silent no-op")


def test_verify_sample_cosine_catches_leftover_different_space_vectors(tmp_path, fake_nomic):
    """Direct unit test of the strengthened structural guard: a TMP whose
    stored vectors are from a DIFFERENT space than its target embed_doc_fn
    (a conversion that silently does nothing, isolated from reembed_cell's
    control flow) must fail verify with a cosine reason, not pass a loose
    0.5 vec_ops probe."""
    from flex.compile.reembed import _verify_sample_cosine

    db_path = tmp_path / "leftover-int8.db"
    _make_int8_native768_cell(db_path)  # stored vectors are int8-space

    conn = sqlite3.connect(str(db_path))
    # Verify against the FP32-space embedder -- a different space than what's
    # actually stored, as when the tag is stamped but the
    # vectors are never re-embedded.
    ok, reason = _verify_sample_cosine(conn, _fake_encode_fp32_space, sample_n=N_CHUNKS)
    conn.close()

    assert ok is False
    assert "cos=" in reason
    assert "0.999" in reason


def test_verify_sample_cosine_passes_when_vectors_match_target(tmp_path, fake_nomic):
    """Sanity check the guard doesn't false-positive: a TMP whose stored
    vectors genuinely came from the target embedder passes."""
    from flex.compile.reembed import _verify_sample_cosine

    db_path = tmp_path / "genuine-fp32.db"
    _make_int8_native768_cell(db_path)  # builder stores int8-space vectors...

    # ...so re-stamp them with fp32-space vectors to simulate a GENUINE
    # (successful) conversion, then verify against that same fp32 embedder.
    conn = sqlite3.connect(str(db_path))
    rows = conn.execute("SELECT id, content FROM _raw_chunks").fetchall()
    for cid, content in rows:
        vec = _fake_encode_fp32_space(content, matryoshka_dim=STORE_DIM)
        conn.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = ?", (vec.tobytes(), cid))
    conn.commit()

    ok, reason = _verify_sample_cosine(conn, _fake_encode_fp32_space, sample_n=N_CHUNKS)
    conn.close()

    assert ok is True
    assert "ok" in reason


def test_dry_run_pending_reflects_full_reembed_for_same_width_tag_change(tmp_path):
    """The dry-run `pending` count must not go by width: for an int8 cell (already
    768d), a width-only count would report 0 pending on a cell about to be
    fully re-embedded."""
    db_path = tmp_path / "int8-dry-run.db"
    _make_int8_native768_cell(db_path)

    result = reembed_cell(str(db_path), dry_run=True)

    assert result["status"] == "dry-run"
    assert result["chunks"] == N_CHUNKS
    assert result["pending"] == N_CHUNKS  # NOT 0 -- every row needs a real re-embed


def test_the_search_probe_refuses_vectors_that_are_not_the_texts(tmp_path):
    from flex.compile.reembed import _probe_search

    def embed(texts, **_kw):
        out = np.zeros((len(texts), 768), dtype=np.float32)
        for row, text in enumerate(texts):
            out[row, sum(map(ord, text)) % 200] = 1.0
        return out

    path = tmp_path / "a copy.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB)")
        db.executemany("INSERT INTO _raw_chunks VALUES (?, ?, ?)", [(t, t, embed([t])[0].tobytes()) for t in ("a", "b", "c")])
    assert _probe_search(path, embed) == (True, "ok")
    with sqlite3.connect(path) as db:
        db.execute("UPDATE _raw_chunks SET embedding = ?", (np.eye(768, dtype=np.float32)[250].tobytes(),))
    assert _probe_search(path, embed)[0] is False
