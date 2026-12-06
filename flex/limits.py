"""Declared resource values: the one place the engine's defaults live.

A resource limit says what a request may cost the machine.  It is never a cut
of what a caller receives (those stay removed, see docs/engine-contract.md).
Every value here is read from the environment of the process that owns the
thing it governs, and falls back to the default declared in ``SETTINGS``.

    unset or empty   the declared default
    0                no limit (an operator's explicit, visible choice)
    unreadable       an error, never a silent fall-back

Exceeding a value refuses visibly, at the boundary that owns it.  The contract
page lists the same table; ``tests/test_declared_limits.py`` pins both.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

MiB = 1024 * 1024


@dataclass(frozen=True)
class Setting:
    name: str
    default: float | int | None
    cast: type
    unit: str
    governs: str


def _s(name, default, cast, unit, governs):
    return Setting(name, default, cast, unit, governs)


_DECLARED = [
    # Serving: queries
    _s("FLEX_QUERY_TIMEOUT_S", 120, float, "s", "seconds one query may run"),
    _s("FLEX_QUERY_CONCURRENCY", 8, int, "queries", "queries in flight before further ones are refused"),
    _s("FLEX_HTTP_CONCURRENCY", 200, int, "connections", "connections in flight (uvicorn answers 503 beyond)"),
    _s("FLEX_MAX_QUERY_BYTES", 16 * MiB, int, "bytes", "largest query text"),
    _s("FLEX_MAX_REQUEST_BYTES", 64 * MiB, int, "bytes", "largest HTTP request body (also the embedding request)"),
    _s("FLEX_RESULT_MAX_BYTES", 512 * MiB, int, "bytes", "largest serialised result; larger is refused whole, never cut"),
    _s("FLEX_EXECUTOR_THREADS", 28, int, "threads", "worker threads running queries"),
    _s("FLEX_HTTP_KEEPALIVE_S", 120, int, "s", "idle seconds before an HTTP connection is closed"),
    # Serving: vector cache
    _s("FLEX_VEC_BUDGET_MB", 8192, int, "MiB", "resident vector-cache memory (matrix and window vectors) before eviction"),
    _s("FLEX_VEC_DEBOUNCE_S", 60, float, "s", "how long a stale warm matrix is served before a rebuild is considered"),
    _s("FLEX_VEC_REBUILD_MIN_S", 300, float, "s", "least time between rebuilds of one matrix"),
    _s("FLEX_STRUCTURE_MAX_CANDIDATES", 5000, int, "candidates", "candidates a structural token may compare pairwise in one query"),
    # Serving: held result windows (apply only when a gate is declared)
    _s("FLEX_RESULT_WINDOW_TTL", 600, float, "s", "lifetime of a held result window"),
    _s("FLEX_RESULT_WINDOW_COUNT", 32, int, "windows", "held result windows kept"),
    # Serving: query history log
    _s("FLEX_QUERY_LOG_MAX_BYTES", 50 * MiB, int, "bytes", "size at which the query history log rotates"),
    _s("FLEX_QUERY_LOG_MAX_AGE_DAYS", 7, float, "days", "age at which the query history log rotates (rotated, not removed)"),
    # Embedding owner and its clients
    _s("FLEX_EMBED_MAX_TEXTS", 64, int, "texts", "texts in one embedding request (clients split a commit)"),
    _s("FLEX_EMBED_TIMEOUT_S", 300, float, "s", "base seconds one embedding request may run"),
    _s("FLEX_EMBED_PER_WINDOW_TIMEOUT_S", 30, float, "s", "seconds added per estimated window beyond the first"),
    _s("FLEX_EMBED_QUERY_BATCH", 64, int, "texts", "query texts encoded per model call"),
    _s("FLEX_EMBED_DOC_SLICE", 8, int, "texts", "document texts encoded per model call (the inference lock is released between slices)"),
    _s("FLEX_EMBED_WINDOW_TOKENS", 2048, int, "tokens", "window for a NEW cell; each cell then declares its own in _meta vec:window_tokens"),
    # Ingestion
    _s("FLEX_SESSION_FILE_MAX_BYTES", 512 * MiB, int, "bytes", "largest session file read whole; larger is refused and recorded in _ingest_debt"),
    _s("FLEX_FILE_BODY_MAX_CHARS", None, int, "chars", "largest file body ingested; a skipped body is recorded in _ingest_debt"),
]

SETTINGS: dict[str, Setting] = {s.name: s for s in _DECLARED}

# A cell's own declarations (registry column and _meta key).
REFRESH_STALE_AFTER_S = 3600
REFRESH_STALE_AFTER_S_BY_CELL = {"pi": 14400, "codex": 14400, "claude_code": 14400}
WINDOW_TOKENS_META_KEY = "vec:window_tokens"
WINDOW_TOKENS_RANGE = (8, 8192)  # the embedding model's own declared input limit


def refresh_stale_after_s(cell_name: str) -> int:
    """The seconds a running refresh may run before it is reported stale."""
    return REFRESH_STALE_AFTER_S_BY_CELL.get(cell_name, REFRESH_STALE_AFTER_S)


def declared(name: str):
    """The declared value of ``name``, or None when explicitly unlimited."""
    setting = SETTINGS[name]
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None if setting.default is None else setting.cast(setting.default)
    try:
        value = setting.cast(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number, got {raw!r}") from None
    return value if value > 0 else None


def validate_window_tokens(value) -> int:
    low, high = WINDOW_TOKENS_RANGE
    value = int(value)
    if not low <= value <= high:
        raise ValueError(
            f"window_tokens={value} is outside {low}..{high}, "
            "the embedding model's declared input limit"
        )
    return value


def cell_window_tokens(db) -> int | None:
    """The window a cell declares in ``_meta`` (``vec:window_tokens``), else None.

    None means the cell predates the declaration and keeps the behaviour it has
    today (the embedder's own window).  A value that cannot be read is an error.
    """
    from flex.core import get_meta
    row = (get_meta(db, WINDOW_TOKENS_META_KEY),)
    if row[0] is None or str(row[0]).strip() == "":
        return None
    try:
        return validate_window_tokens(row[0])
    except ValueError as exc:
        raise ValueError(f"_meta {WINDOW_TOKENS_META_KEY}: {exc}") from None


def declare_cell_window_tokens(db) -> int:
    """Stamp a NEW cell with the window it will embed under (no commit).

    The process value is only the starting point for a new cell; an existing
    declaration is never changed (it would change what the stored vectors mean).
    """
    current = cell_window_tokens(db)
    if current is not None:
        return current
    value = validate_window_tokens(declared("FLEX_EMBED_WINDOW_TOKENS") or SETTINGS["FLEX_EMBED_WINDOW_TOKENS"].default)
    from flex.envelope import metadata_relation
    relation = metadata_relation(db)
    if relation is None:
        raise ValueError("a cell without _meta cannot declare vec:window_tokens")
    db.execute(
        f"INSERT OR IGNORE INTO {relation}(key, value) VALUES (?, ?)",
        (WINDOW_TOKENS_META_KEY, str(value)),
    )
    return value


def table() -> list[tuple[str, object, str, str]]:
    """(name, default, unit, governs) for the contract page and its test."""
    return [(s.name, s.default, s.unit, s.governs) for s in _DECLARED]
