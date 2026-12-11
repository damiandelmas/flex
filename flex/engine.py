"""Engine facade — single import point for retrieve + manage internals."""

import json
import gc
import hashlib
import os
import sqlite3
import sys
import threading
import time
import uuid
from pathlib import Path


# ============================================================
# Embedder (singleton)
# ============================================================

_embedder = None
_embedder_lock = threading.Lock()
_embedder_last_used: dict[str, float] = {}
_inference_lock = threading.Lock()


def _touch_embedder(name: str) -> None:
    _embedder_last_used[name] = time.monotonic()


_query_waiting = 0
_query_cv = threading.Condition()


def _encode_with_owner(name: str, embedder, text, **kwargs):
    """Serialize inference so one owner cannot multiply peak workspaces.

    threading.Lock is not FIFO, so a document drain would re-take it after
    every slice. Query encodes (prefix 'search_query: ') therefore announce
    themselves, and document encodes wait until none is pending.
    """
    global _query_waiting
    is_query = kwargs.get('prefix') == 'search_query: '
    with _query_cv:
        if is_query:
            _query_waiting += 1
        else:
            # Bounded: a steady query stream delays a drain slice, never starves it.
            _query_cv.wait_for(lambda: _query_waiting == 0, timeout=10)
    def _let_queries_in():
        # Between two window batches of a document encode: if a query is waiting,
        # hand it the model and take it back when no query is pending. A query
        # then waits for one batch of windows, not for a whole long document.
        if _query_waiting == 0:
            return
        _inference_lock.release()
        try:
            with _query_cv:
                _query_cv.wait_for(lambda: _query_waiting == 0, timeout=10)
        finally:
            _inference_lock.acquire()

    if not is_query and 'between_batches' not in kwargs:
        try:
            import inspect
            if 'between_batches' in inspect.signature(embedder.encode).parameters:
                kwargs = {**kwargs, 'between_batches': _let_queries_in}
        except (TypeError, ValueError):
            pass
    try:
        with _inference_lock:
            _touch_embedder(name)
            try:
                return embedder.encode(text, **kwargs)
            finally:
                _touch_embedder(name)
    finally:
        if is_query:
            with _query_cv:
                _query_waiting -= 1
                _query_cv.notify_all()


def get_embedder():
    """Lazy-load ONNX embedder singleton (thread-safe)."""
    global _embedder
    if _embedder is not None:
        _touch_embedder('default')
        return _embedder
    with _embedder_lock:
        if _embedder is not None:
            return _embedder
        try:
            from flex.onnx import get_model
            _embedder = get_model()
            _touch_embedder('default')
            return _embedder
        except ImportError:
            print("[flex-engine] Embedding not available", file=sys.stderr)
            return None


def warm_embedder():
    """Force ONNX session init by encoding a dummy string."""
    embedder = get_embedder()
    if embedder:
        embedder.encode("warmup")
        print("[flex-engine] ONNX embedder warmed", file=sys.stderr)
    return embedder


# ============================================================
# Inline tag resolver (minilm | nomic-v1.5 | nomic-v1.5-fp32)
# ============================================================
#
# Three serving models use a small explicit switch: tag 'minilm'/absent ->
# the bundled default embedder; tag 'nomic-v1.5' -> the legacy int8 Nomic
# ONNX embedder; tag 'nomic-v1.5-fp32' -> the fp32 Nomic embedder. int8 is
# NOT reproducible cross-ISA (ORT's dynamic
# quantization kernels saturate differently by ISA -- rank correlation ~0
# cross-machine, measured) and has no CUDA kernels, so it cannot be GPU-
# accelerated. fp32 and fp16 are the SAME embedding space (cos 1.000000) --
# fp32 serves queries on CPU (no fp16 upcast overhead), fp16 embeds docs on
# GPU (tensor cores) -- but int8 vs float is cos ~0.96, a DIFFERENT space.
# An int8-tagged cell MUST keep the int8 embedder until it is explicitly
# re-embedded (flex.compile.reembed) and re-stamped `nomic-v1.5-fp32` --
# there is never a mixed-space window where a cell's stored (int8) vectors
# and its live query embedder disagree on space.
#
# Every branch is guarded by an explicit path-exists check (NOT a try/except
# around construction -- ONNXEmbedder.__init__ never touches disk; the model
# file is opened lazily in the `session` property at first `.encode()`). A
# missing model fails closed: falling back would silently query another vector
# space while appearing healthy.

_NOMIC_MODEL_PATH = (
    Path(os.environ.get("FLEX_HOME", str(Path.home() / ".flex")))
    / "models" / "nomic-v1.5" / "model.onnx"
)
_NOMIC_TOKENIZER_PATH = _NOMIC_MODEL_PATH.parent / "tokenizer.json"

# fp32 model dir uses basename `model.onnx` (NOT `model_fp16.onnx` -- that
# basename is specific to the fp16 dir); tokenizer is identical across all
# three Nomic dirs but we read fp32's own copy for locality.
_NOMIC_FP32_MODEL_PATH = (
    Path(os.environ.get("FLEX_HOME", str(Path.home() / ".flex")))
    / "models" / "nomic-v1.5-fp32" / "model.onnx"
)
_NOMIC_FP32_TOKENIZER_PATH = _NOMIC_FP32_MODEL_PATH.parent / "tokenizer.json"

# The pre-0.52 default MiniLM artifact remains a compatibility reader only.
# Upgrades retain it at ~/.flex/models; clean installs do not download it.
_LEGACY_MODEL_PATH = (
    Path(os.environ.get("FLEX_HOME", str(Path.home() / ".flex")))
    / "models" / "model.onnx"
)
_LEGACY_TOKENIZER_PATH = _LEGACY_MODEL_PATH.parent / "tokenizer.json"
if not _LEGACY_MODEL_PATH.exists():
    _LEGACY_MODEL_PATH = Path(__file__).parent / "onnx" / "model.onnx"
if not _LEGACY_TOKENIZER_PATH.exists():
    _LEGACY_TOKENIZER_PATH = Path(__file__).parent / "onnx" / "tokenizer.json"

_nomic_embedder = None
_nomic_embedder_lock = threading.Lock()

_nomic_fp32_embedder = None
_nomic_fp32_embedder_lock = threading.Lock()

_legacy_embedder = None
_legacy_embedder_lock = threading.Lock()


def _get_legacy_embedder():
    """Load the retained pre-0.52 MiniLM model for legacy cells only."""
    global _legacy_embedder
    if _legacy_embedder is not None:
        _touch_embedder('legacy')
        return _legacy_embedder
    with _legacy_embedder_lock:
        if _legacy_embedder is None:
            from flex.onnx.embed import ONNXEmbedder
            _legacy_embedder = ONNXEmbedder(
                model_path=_LEGACY_MODEL_PATH,
                tokenizer_path=_LEGACY_TOKENIZER_PATH,
                # Retained MiniLM space: its own sequence length, not nomic's.
                window_tokens=512,
            )
        _touch_embedder('legacy')
        return _legacy_embedder


def _get_nomic_embedder():
    """Lazy-load the Nomic (int8) ONNX embedder singleton (thread-safe).
    Caller MUST have already verified `_NOMIC_MODEL_PATH.exists()` -- this
    does not re-check, it only constructs+caches."""
    global _nomic_embedder
    if _nomic_embedder is not None:
        _touch_embedder('nomic')
        return _nomic_embedder
    with _nomic_embedder_lock:
        if _nomic_embedder is not None:
            return _nomic_embedder
        from flex.onnx.embed import ONNXEmbedder
        _nomic_embedder = ONNXEmbedder(
            model_path=_NOMIC_MODEL_PATH, tokenizer_path=_NOMIC_TOKENIZER_PATH)
        _touch_embedder('nomic')
        return _nomic_embedder


def _get_nomic_fp32_embedder():
    """Lazy-load the Nomic fp32 ONNX embedder singleton (thread-safe).
    Caller MUST have already verified `_NOMIC_FP32_MODEL_PATH.exists()` --
    this does not re-check, it only constructs+caches."""
    global _nomic_fp32_embedder
    if _nomic_fp32_embedder is not None:
        _touch_embedder('nomic-fp32')
        return _nomic_fp32_embedder
    with _nomic_fp32_embedder_lock:
        if _nomic_fp32_embedder is not None:
            return _nomic_fp32_embedder
        from flex.onnx.embed import ONNXEmbedder
        _nomic_fp32_embedder = ONNXEmbedder(
            model_path=_NOMIC_FP32_MODEL_PATH,
            tokenizer_path=_NOMIC_FP32_TOKENIZER_PATH)
        _touch_embedder('nomic-fp32')
        return _nomic_fp32_embedder


def embedder_state() -> dict[str, object]:
    """Return process-local model residency without initializing a model."""
    return {
        'resident': [
            name for name, value in (
                ('default', _embedder),
                ('legacy', _legacy_embedder),
                ('nomic', _nomic_embedder),
                ('nomic-fp32', _nomic_fp32_embedder),
            ) if value is not None
        ],
        'last_used': dict(_embedder_last_used),
    }


def release_idle_embedders(idle_seconds: float | None = None) -> list[str]:
    """Release singleton ownership after inactivity.

    In-flight encode closures retain their own reference, so clearing the
    singleton cannot invalidate a running inference.  It only allows the ONNX
    session to be collected after that call completes.
    """
    global _embedder, _legacy_embedder, _nomic_embedder, _nomic_fp32_embedder
    try:
        idle = float(
            idle_seconds if idle_seconds is not None
            else os.environ.get('FLEX_EMBED_IDLE_SEC', '300')
        )
    except (TypeError, ValueError):
        idle = 300.0
    idle = max(0.0, idle)
    now = time.monotonic()
    released = []
    slots = (
        ('default', _embedder_lock, '_embedder'),
        ('legacy', _legacy_embedder_lock, '_legacy_embedder'),
        ('nomic', _nomic_embedder_lock, '_nomic_embedder'),
        ('nomic-fp32', _nomic_fp32_embedder_lock, '_nomic_fp32_embedder'),
    )
    namespace = globals()
    for name, lock, variable in slots:
        used = _embedder_last_used.get(name)
        if namespace[variable] is None or used is None or now - used < idle:
            continue
        with lock:
            used = _embedder_last_used.get(name)
            if namespace[variable] is not None and used is not None and now - used >= idle:
                namespace[variable] = None
                _embedder_last_used.pop(name, None)
                released.append(name)
    if released:
        gc.collect()
    return released


def _query_embedder_for(tag: str | None, serve_dim: int | None = None):
    """Resolve (embed_query_fn, embed_doc_fn) for a cell's `vec:model` tag.

    tag 'minilm' / None -> bundled default embedder, symmetric prefixes,
    dim 128 (byte-identical to the legacy untagged path).
    tag 'nomic-v1.5' -> legacy int8 Nomic embedder, asymmetric
    `search_query:`/`search_document:` prefixes, at `serve_dim` (defaults to
    128). Kept serving int8-tagged cells until they
    are explicitly re-embedded -- never silently upgraded to a different
    space.
    tag 'nomic-v1.5-fp32' -> fp32 Nomic embedder (same space as fp16, the
    GPU doc-embed precision -- cos 1.000000), same prefixes/dim contract.

    Explicit tags fail closed. A vector space is invisible in its bytes, so
    neither an unknown tag nor a missing tagged model may fall back to another
    embedder: doing so would query or ingest in the wrong space while appearing
    healthy.
    """
    from flex.onnx.embed import STORE_DIM

    dim = serve_dim or STORE_DIM

    if tag == 'nomic-v1.5-fp32':
        if not _NOMIC_FP32_MODEL_PATH.exists():
            raise RuntimeError(
                f"vec:model={tag!r} requires missing model {_NOMIC_FP32_MODEL_PATH}")
        emb = _get_nomic_fp32_embedder()
        from flex.retrieve import question
        if question.available():
            # Questions: sqlite-ai, as on every other door (same model, same space).
            embed_query = lambda text, **kw: question.embed(text, dim)
        else:
            embed_query = lambda text, **kw: _encode_with_owner(
                'nomic-fp32', emb, text,
                prefix='search_query: ', matryoshka_dim=dim, **kw)
        embed_doc = lambda text, **kw: _encode_with_owner(
            'nomic-fp32', emb, text,
            prefix='search_document: ', matryoshka_dim=dim, **kw)
        return embed_query, embed_doc

    elif tag == 'nomic-v1.5':
        if not _NOMIC_MODEL_PATH.exists():
            raise RuntimeError(
                f"vec:model={tag!r} requires missing model {_NOMIC_MODEL_PATH}")
        emb = _get_nomic_embedder()
        embed_query = lambda text, **kw: _encode_with_owner(
            'nomic', emb, text,
            prefix='search_query: ', matryoshka_dim=dim, **kw)
        embed_doc = lambda text, **kw: _encode_with_owner(
            'nomic', emb, text,
            prefix='search_document: ', matryoshka_dim=dim, **kw)
        return embed_query, embed_doc

    elif tag not in (None, 'minilm'):
        raise ValueError(f"unrecognized vec:model tag {tag!r}")

    # Only 'minilm' or absent use the retained pre-0.52 space. Never route
    # these bytes through the new fp32 default model.
    if not _LEGACY_MODEL_PATH.exists() or not _LEGACY_TOKENIZER_PATH.exists():
        raise RuntimeError(
            "legacy minilm cell requires its retained pre-0.52 model; "
            "the model is not installed"
        )
    embedder = _get_legacy_embedder()
    embed_query = lambda text, **kw: _encode_with_owner(
        'legacy', embedder, text,
        prefix='search_query: ', matryoshka_dim=dim, **kw)
    embed_doc = lambda text, **kw: _encode_with_owner(
        'legacy', embedder, text,
        prefix='search_document: ', matryoshka_dim=dim, **kw)
    return embed_query, embed_doc


# ============================================================
# Vector configuration
# ============================================================

def _read_vec_config(db) -> dict:
    """Read vec:* keys from _meta for modulation config."""
    config = {}
    try:
        rows = db.execute(
            "SELECT key, value FROM _meta WHERE key LIKE 'vec:%'"
        ).fetchall()
        for row in rows:
            config[row[0]] = row[1]
    except Exception:
        pass
    return config


# ============================================================
# Query execution
# ============================================================

def execute_preset(
    db: sqlite3.Connection,
    query: str,
    *,
    materializer=None,
    cell_name: str | None = None,
    params: dict | None = None,
) -> str:
    """Execute a SQL program from the selected cell. Returns JSON.

    Parameters arrive two ways and keep the type they arrive with.  ``params``
    is a typed dict (the MCP ``params`` argument) and is bound as given.
    ``name=value`` words in the query text are strings, read as integers only
    where the preset says so: an integer default declares an integer, a text
    default declares text, and with no default a word is an integer only when
    it is written as one in canonical form (``12``, not ``012`` or ``1e3``).
    A typed ``params`` value wins over a word of the same name.
    """
    from flex.mcp_core import json_default
    from flex.retrieve.presets import PresetLoader

    parts = query[1:].split()
    preset_name = parts[0]

    # Alias common guesses to orient
    if preset_name in ('help', 'info', 'about', 'introspect', 'orientation'):
        preset_name = 'orient'
    words = {}
    positional = []
    for p in parts[1:]:
        if '=' in p:
            k, v = p.split('=', 1)
            words[k] = v
        else:
            positional.append(p)

    loader = PresetLoader(db, cell_name=cell_name)
    available_presets = loader.list_presets()
    if preset_name == "orient" and materializer is not None:
        if positional and str(positional[0]).lower() == "global":
            positional.pop(0)
        elif "self-orient" in available_presets:
            preset_name = "self-orient"
    if preset_name not in available_presets:
        available = available_presets
        return json.dumps({"error": f"Preset not found: {preset_name}",
                            "available": available})

    preset = loader.load(preset_name)
    defaults = preset.get('defaults', {})

    def _typed(name, text):
        declared = defaults.get(name)
        if isinstance(declared, str):
            return text
        try:
            number = int(text)
        except ValueError:
            return text
        if isinstance(declared, int) or str(number) == text:
            return number
        return text

    bound = {k: _typed(k, v) for k, v in words.items()}

    # Bind positional args to required params (in declaration order)
    if positional:
        param_str = preset.get('params', '')
        if param_str:
            declared = [p.strip().split()[0] for p in param_str.split(',')]
            for name, value in zip(declared, positional):
                if name not in bound:
                    bound[name] = _typed(name, value)

    for key, value in (params or {}).items():
        if isinstance(value, (dict, list)):
            return json.dumps({
                "error": f"Parameter {key!r} must be a number, string, "
                         "boolean or null; SQLite cannot bind a "
                         + ("list" if isinstance(value, list) else "object"),
            })
        bound[key] = int(value) if isinstance(value, bool) else value

    results = loader.execute(
        db,
        preset_name,
        bound,
        materializer=materializer,
    )
    return json.dumps(results, indent=2, default=json_default)


def materialize(db: sqlite3.Connection, sql: str, *, context=None) -> str:
    """Run materializers without making a read-only cell writable.

    MCP query connections use SQLite ``query_only`` so publication bytes stay
    immutable. Materializers still need query-local TEMP relations. SQLite
    blocks TEMP DDL while ``query_only`` is enabled, so briefly disable that
    connection-local guard around the trusted materializer chain; the staging
    authorizer below continues to deny every durable write and the guard is
    restored before user SQL executes.
    """
    was_query_only = False
    try:
        # MCP enters this function with the staging authorizer already set.
        # ``query_only`` is a connection-local guard, not user SQL; inspect it
        # through the trusted engine boundary before the materializer chain
        # installs its own authorizer.
        db.set_authorizer(None)
        row = db.execute("PRAGMA query_only").fetchone()
        was_query_only = bool(row and row[0])
        if was_query_only:
            db.execute("PRAGMA query_only=OFF")
        return _materialize(db, sql, context=context)
    finally:
        if was_query_only:
            # The materializer chain leaves its staging authorizer installed;
            # clear it for this connection-local PRAGMA, then the MCP wrapper
            # installs the final search authorizer before user SQL runs.
            db.set_authorizer(None)
            db.execute("PRAGMA query_only=ON")


def _materialize(db: sqlite3.Connection, sql: str, *, context=None) -> str:
    """Run the trusted materializer chain. ``materialize`` owns the guard."""
    from flex.mcp_core import materialize_authorizer
    from flex.meta import attach_registered_cells
    from flex.retrieve.doc_mounts import materialize_docs
    from flex.retrieve.vec_ops import materialize_vec_ops
    from flex.retrieve.keyword import materialize_keyword
    from flex.self import MaterializationContext, materialize_self

    context = context or MaterializationContext()

    # Meta is the same materializer primitive at database grain. Attachment is
    # trusted core work; restore the narrow staging authorizer before any
    # ordinary or plugin materializer runs.
    try:
        db.set_authorizer(None)
        sql, error = attach_registered_cells(
            db,
            sql,
            explicit_cells=context.explicit_cells,
            available_cells=context.available_cells,
        )
    finally:
        db.set_authorizer(materialize_authorizer)
    if error:
        return json.dumps({"error": error})

    sql = materialize_self(
        db,
        sql,
        context=context,
        restore_authorizer=materialize_authorizer,
    )
    if sql.startswith('{"error"'):
        return sql

    for fn in (materialize_docs, materialize_vec_ops, materialize_keyword):
        db.set_authorizer(materialize_authorizer)
        sql = fn(db, sql)
        if sql.startswith('{"error"'):
            return sql

    try:
        from flex.modules.query import get_materializers
        for fn in get_materializers():
            db.set_authorizer(materialize_authorizer)
            sql = fn(db, sql)
            if sql.startswith('{"error"'):
                return sql
    except ImportError:
        pass

    return sql


# ============================================================
# Background indexer
# ============================================================

def drain_primary_cell(cell_path: Path):
    """Run the primary claude_code stat-scan path once. Synchronous."""
    try:
        from flex.modules.engines import drain_primary_cell as _drain
        _drain(cell_path)
    except ImportError:
        pass


def drain_local_cells():
    """Drain local cell sources. Synchronous."""
    try:
        from flex.modules.engines import drain_local_cells as _drain
        _drain()
    except ImportError:
        pass


def run_enrichment(cell_path: Path):
    """Run background enrichment cycle. Synchronous."""
    try:
        from flex.modules.engines import run_enrichment as _enrich
        _enrich(cell_path)
    except ImportError:
        pass
