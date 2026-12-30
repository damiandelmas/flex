"""The embedding models: loaded once, used by one caller at a time, released when idle.

The embedding service and ingestion take their models from here. A database's
`vec:model` names the model, and a missing or unknown one is an error.
"""

import gc
import os
import threading
import time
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
            "legacy minilm database requires its retained pre-0.52 model; "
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
