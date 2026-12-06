#!/usr/bin/env python3
"""
Flex MCP Server — one tool, SQL endpoint.

The AI writes SQL. Cells own their query contracts; Ledger additionally owns
its annotation write contract.
vec_ops registered as a function for semantic queries.

Usage:
    python -m flex.serve                               # stdio (Claude Code)
    python -m flex.serve --http --port 7134             # streamable HTTP
    python -m flex.serve --cell claude_code --cell my_data # multi-cell
"""

import asyncio
import hashlib
import json
import os
import sqlite3
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

from mcp.server.lowlevel import Server
import mcp.types as types

from flex import limits
from flex.core import get_meta, open_cell_readonly
from flex.meta import attach_registered_cells
from flex.mcp_core import execute_query as _execute_mcp_query
from flex.retrieve.result_window import ResultWindowStore
from flex.self import MaterializationContext
from flex.runtime_context import (
    environment_from_request_metadata,
    resolve_runtime_seed,
)
from flex.registry import (
    resolve_cell as registry_resolve,
    discover_cells as registry_discover,
    get_cell_metadata as registry_cell_metadata,
    query_target_opener as registry_query_target_opener,
)

# Engine facade — degrades gracefully when .whl engine not installed
try:
    from flex.engine import (
        get_embedder as _engine_get_embedder,
        warm_embedder,
        build_vec_state as _engine_build_vec_state,
        refresh_vec_state as _engine_refresh_vec_state,
        vector_state_is_current as _engine_vector_state_is_current,
        register_vec_udf,
        execute_preset as _engine_execute_preset,
        materialize as _engine_materialize,
    )
    HAS_ENGINE = True
except ImportError:
    HAS_ENGINE = False

# Single source of truth for embed-off (same _meta.embed signal set_cell_embed
# writes and @orient branches on). An embed-off cell has only NULL embeddings, so
# warming a VectorCache would build a phantom empty matrix — skip it. Fails safe
# to embed-on (never worse than today's unconditional warm) if the import breaks.
try:
    from flex.modules.docpac.compile.worker import cell_is_no_embed
except Exception:
    def cell_is_no_embed(conn):
        return False

# ============================================================
# Configuration
# ============================================================

def _declared_limit(name: str, cast=float):
    """A limit the operator declared in the environment, else None.

    Every mechanism limit in this server is a declared value on the thing it
    governs and is unlimited unless set.  An unset variable, an empty one, or
    zero all mean "no limit".  A value that cannot be read is an error, never
    a silent fall-back to some other number.
    """
    if name in limits.SETTINGS:
        # Resource values carry a declared default, stated in flex/limits.py
        # and docs/engine-contract.md; the environment overrides it, 0 = none.
        return limits.declared(name)
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    try:
        value = cast(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number, got {raw!r}") from None
    return value if value > 0 else None


# ============================================================
# Cell Management
# ============================================================

# VectorCache state — long-lived embedding matrices, independent of connections.
# {cell_name: {'caches': {table: VectorCache}, 'config': dict, 'mtime': float}}
_vec_state: dict = {}
_vec_locks: dict[str, threading.Lock] = {}  # per-cell locks (avoids global serialization)
_vec_locks_guard = threading.Lock()  # protects _vec_locks dict creation only

# Freshness of a warm VectorCache is a declared value.  Unset (the default)
# means a cache that has drifted from its cell is refreshed in the background
# at once, and any query served from the older matrix meanwhile says so (see
# _note_vector_staleness).  FLEX_VEC_DEBOUNCE_S and FLEX_VEC_REBUILD_MIN_S let
# an operator trade freshness for rebuild cost; the notice still applies.
_VEC_REBUILD_DEBOUNCE_S = _declared_limit("FLEX_VEC_DEBOUNCE_S") or 0.0


def _vec_rebuild_min_s() -> float:
    """Minimum age of a warm cache before generation drift alone rebuilds it.

    Declared by FLEX_VEC_REBUILD_MIN_S; zero unless set.
    """
    return _declared_limit("FLEX_VEC_REBUILD_MIN_S") or 0.0


# A query served from a matrix that is behind its cell records that here, on
# the serving thread, and the response says so.  Staleness is never invisible.
_served = threading.local()


def _note_vector_staleness(state, name: str) -> None:
    built = None
    try:
        built = max(
            (c.loaded_at for c in (state.get('caches') or {}).values()
             if getattr(c, 'loaded_at', None)),
            default=None,
        )
    except Exception:
        pass
    notes = getattr(_served, 'notes', None)
    if notes is None:
        notes = _served.notes = []
    when = (
        datetime.fromtimestamp(built, timezone.utc).isoformat(timespec='seconds')
        if built else "an earlier time"
    )
    notes.append(
        f"vectors for {name} are behind the cell: served from the matrix "
        f"loaded {when}; a refresh is in progress"
    )


def _take_vector_notices() -> list[str]:
    notes = getattr(_served, 'notes', None) or []
    _served.notes = []
    return notes


def _vec_drift_within_floor(state, db, now: float | None = None) -> bool:
    """True when a warm cache is behind ONLY on vector generation and was
    built/loaded less than FLEX_VEC_REBUILD_MIN_S ago.

    A generation-aware cache rebuilds in full (not append) on any generation
    move, so a cell embedding continuously would rebuild back to back. Serving
    the slightly stale matrix inside the floor bounds that cost. Config, model
    and serve_dim drift are not covered: they make the cache invalid, not merely
    behind, and still rebuild immediately.
    """
    if not (HAS_ENGINE and state):
        return False
    try:
        built = max(
            (c.loaded_at for c in (state.get('caches') or {}).values()
             if getattr(c, 'loaded_at', None)),
            default=None,
        )
        recorded = state.get('vector_generations')
        if built is None or not isinstance(recorded, dict) or not recorded:
            return False
        if ((time.time() if now is None else now) - built) >= _vec_rebuild_min_s():
            return False
        from flex.retrieve.vector_generation import vector_generation
        probe = dict(state)
        probe['vector_generations'] = {
            t: vector_generation(db, t) for t in recorded
        }
        return _engine_vector_state_is_current(probe, db) is True
    except Exception:
        return False

def _effective_memory_mb() -> int:
    values = []
    try:
        values.append(
            int(os.sysconf('SC_PAGE_SIZE')) * int(os.sysconf('SC_PHYS_PAGES'))
        )
    except (AttributeError, OSError, ValueError):
        pass
    for path in (
        Path('/sys/fs/cgroup/memory.max'),
        Path('/sys/fs/cgroup/memory/memory.limit_in_bytes'),
    ):
        try:
            raw = path.read_text().strip()
            if raw != 'max':
                value = int(raw)
                if 0 < value < (1 << 60):
                    values.append(value)
        except (OSError, ValueError):
            pass
    return (min(values) // (1024 * 1024)) if values else 8192


def _default_vec_budget_mb() -> int:
    effective = _effective_memory_mb()
    service_cap = max(1536, min(4096, effective // 4))
    # Keep cache admission inside the service's own MemoryMax, not merely
    # inside host RAM. The fp32 model is ~910MB steady-state; reserve 1280MB
    # for it, Python, SQLite, transports, and inference temporaries.
    return max(256, min(2048, effective // 8, service_cap - 1280))


# Resident cache budget includes matrices, timestamps, ID strings, list, and
# dict storage.  It intentionally excludes the separately-observed model owner.
# The budget is a declared value (FLEX_VEC_BUDGET_MB, default in flex/limits.py,
# 0 = none).  It counts the matrix and the window vectors (VectorCache.
# memory_bytes).  _default_vec_budget_mb() is the old computed suggestion; it
# is not applied.
_VEC_BUDGET_BYTES = int(
    (_declared_limit('FLEX_VEC_BUDGET_MB') or 0) * 1024 * 1024
)


def _state_matrix_bytes(state: dict) -> int:
    """Estimated retained cache bytes for one cell's state."""
    total = 0
    for cache in (state.get('caches') or {}).values():
        m = getattr(cache, 'matrix', None)
        if m is not None:
            total += int(getattr(cache, 'memory_bytes', m.nbytes))
    return total


def _enforce_vec_budget(current: str | None = None):
    """Evict least-recently-used cell caches until under _VEC_BUDGET_BYTES.

    Never evicts `current` (the cell being served right now). Dict deletion
    is atomic; a concurrently rebuilding cell simply re-inserts afterward
    and the next sweep re-evaluates. In-flight queries hold their own
    state references and are unaffected by eviction.
    """
    if _VEC_BUDGET_BYTES <= 0:
        return
    try:
        sizes = {name: _state_matrix_bytes(s) for name, s in list(_vec_state.items())}
        total = sum(sizes.values())
        if total <= _VEC_BUDGET_BYTES:
            return
        by_age = sorted(
            (name for name in sizes if name != current),
            key=lambda n: _vec_state.get(n, {}).get('last_used', 0.0),
        )
        for name in by_age:
            if total <= _VEC_BUDGET_BYTES:
                break
            state = _vec_state.pop(name, None)
            if state is None:
                continue
            total -= sizes.get(name, 0)
            print(f"[flex-mcp]   {name}: vec_cache evicted "
                  f"({sizes.get(name, 0) // (1024*1024)}MB, LRU over budget)",
                  file=sys.stderr)
    except Exception:
        pass  # budget enforcement must never break a query


# Background VectorCache refresh — the rebuild must NEVER run on the query
# thread. A drifted cell serves its existing (slightly stale) matrix immediately
# and refreshes in a daemon thread; the result swaps in atomically (append =
# per-table dict swap; full rebuild = whole-state swap). One refresh per cell at
# a time. This is what keeps warm queries at ~ms instead of paying a 30s rebuild.
_vec_bg_inflight: set[str] = set()
_vec_bg_guard = threading.Lock()


_length_fill_inflight: set[str] = set()


def _schedule_length_fill(name: str) -> None:
    """Complete a cell's cached text lengths off the query path.

    The first fill reads every row's text once, which for a large cell is a
    long pass over the database. Later builds adopt the saved lengths and look
    up only the rows that are new.
    """
    state = _vec_state.get(name)
    cache = ((state or {}).get('caches') or {}).get('_raw_chunks')
    if cache is None:
        return
    lengths = getattr(cache, 'content_lengths', None)
    if lengths is not None and not (lengths < 0).any():
        return
    with _vec_bg_guard:
        if name in _length_fill_inflight:
            return
        _length_fill_inflight.add(name)

    def _worker():
        try:
            bgdb = _open_query_cell(_db_path(name))
            try:
                started = time.time()
                remaining = cache.load_content_lengths(bgdb, '_raw_chunks', full_scan=True)
                if remaining is not None:
                    print(f"[flex-mcp]   {name}: text lengths ready "
                          f"({remaining} unknown, {time.time() - started:.0f}s)", file=sys.stderr)
            finally:
                bgdb.close()
        except Exception as e:
            print(f"[flex-mcp]   {name}: text length fill failed: {e}", file=sys.stderr)
        finally:
            with _vec_bg_guard:
                _length_fill_inflight.discard(name)

    threading.Thread(target=_worker, daemon=True, name=f"lengths-{name}").start()


def _schedule_vec_refresh(name: str, cell_lock: threading.Lock) -> None:
    """Refresh a cell's VectorCache off the query thread. No-op if one is
    already running for this cell. Uses its OWN connection — sqlite handles are
    not shareable across threads."""
    with _vec_bg_guard:
        if name in _vec_bg_inflight:
            return
        _vec_bg_inflight.add(name)

    def _worker():
        try:
            if not cell_lock.acquire(blocking=False):
                return  # a build is already in progress; it will pick up the drift
            try:
                p = _db_path(name)
                if not p.exists():
                    return
                cur_mtime = p.stat().st_mtime
                state = _vec_state.get(name)
                bgdb = _open_query_cell(p)
                try:
                    generation_current = (
                        _engine_vector_state_is_current(state, bgdb)
                        if state else None
                    )
                    if state and (
                        generation_current is True
                        or (generation_current is None
                            and state.get('mtime') == cur_mtime)
                    ):
                        state['mtime'] = cur_mtime
                        return  # already fresh
                    if generation_current is False and _vec_drift_within_floor(state, bgdb):
                        return  # warm, generation-only drift: floor not elapsed
                    refreshed = None
                    if state:
                        try:
                            refreshed = _engine_refresh_vec_state(state, bgdb)
                        except Exception:
                            refreshed = None
                    if refreshed == 'appended':
                        state['mtime'] = cur_mtime
                        state['last_used'] = time.time()
                        print(f"[flex-mcp]   {name}: vec_cache appended (bg)", file=sys.stderr)
                    else:
                        new_state = _engine_build_vec_state(name, bgdb, cur_mtime)
                        served = set((state or {}).get('caches') or {})
                        if new_state and not served <= set(new_state.get('caches') or {}):
                            # A rebuild that lost a table is not an improvement on
                            # the matrix being served: keep serving, and say so.
                            lost = sorted(served - set(new_state.get('caches') or {}))
                            print(f"[flex-mcp]   {name}: bg rebuild lost {lost}; "
                                  "keeping the served cache", file=sys.stderr)
                        elif new_state:
                            new_state['last_used'] = time.time()
                            _vec_state[name] = new_state
                            print(f"[flex-mcp]   {name}: vec_cache rebuilt (bg)", file=sys.stderr)
                            _enforce_vec_budget(current=name)
                            _schedule_length_fill(name)
                finally:
                    bgdb.close()
            finally:
                cell_lock.release()
        except Exception as e:
            print(f"[flex-mcp]   {name}: bg vec refresh failed: {e}", file=sys.stderr)
        finally:
            with _vec_bg_guard:
                _vec_bg_inflight.discard(name)

    threading.Thread(target=_worker, name=f"vec-refresh-{name}", daemon=True).start()


# Known cells (just names, for instructions). Populated at startup + lazily.
_known_cells: set[str] = set()
_explicit_cells: set[str] = set()  # cells explicitly requested via --cell

_warmup_lock = threading.Lock()
_warmup_state = {
    'status': 'idle',
    'total': 0,
    'completed': 0,
    'current': None,
    'cells': [],
    'errors': [],
    'started_at': None,
    'completed_at': None,
}


def _set_warmup_state(**updates):
    with _warmup_lock:
        _warmup_state.update(updates)


def get_warmup_state() -> dict:
    """Return a snapshot of background VectorCache warmup progress."""
    with _warmup_lock:
        state = dict(_warmup_state)
        state['cells'] = list(state.get('cells') or [])
        state['errors'] = list(state.get('errors') or [])
    state['vec_cached_cells'] = sorted(_vec_state.keys())
    state['vec_cached_count'] = len(_vec_state)
    return state


def discover_cells() -> list[str]:
    """Discover current cells, excluding the retired static skill mirror."""
    return [
        name for name in registry_discover()
        if (registry_cell_metadata(name) or {}).get("cell_type") != "instructions"
    ]


_unresolvable_logged: set[str] = set()


def _skip_unavailable_cell(name: str, reason: str) -> None:
    """Drop an unusable cell from discovery and log it once."""
    _known_cells.discard(name)
    if name not in _unresolvable_logged:
        _unresolvable_logged.add(name)
        print(f"[flex-mcp] Skipping cell '{name}': {reason}", file=sys.stderr)


def _db_path(name: str) -> Path:
    p = registry_resolve(name)
    if p is None:
        raise FileNotFoundError(f"Cell '{name}' not found in registry")
    return p


def _db_mtime(name: str) -> float:
    """Get mtime of cell db file. Returns 0 if missing."""
    p = _db_path(name)
    return p.stat().st_mtime if p.exists() else 0


def _open_query_cell(path: Path) -> sqlite3.Connection:
    """Open a cell for MCP reads, tolerating read-only sandboxes."""
    return open_cell_readonly(path)


@contextmanager
def get_cell(name: str, warm_vec: bool = True):
    """Open a fresh connection to a cell. Registers vec_ops UDF if cached.

    Yields None if cell doesn't exist on disk.
    Fresh connection every call = always see latest data.
    warm_vec=False is used by MCP schema generation so startup/list_tools can
    inspect cell metadata without forcing VectorCache construction.
    Usage: with get_cell('claude_code') as db: ...
    """
    # If cells were explicitly selected, reject requests for other cells
    if _explicit_cells and name not in _explicit_cells:
        yield None
        return

    metadata = registry_cell_metadata(name)
    if not metadata or not metadata.get("active", 1):
        yield None
        return
    if metadata.get("cell_type") == "instructions":
        # Older installations may retain instructions.db on disk.  It is an
        # obsolete copied skill, not a current query cell; preserve the file
        # recoverably but never present it as a second authority.
        yield None
        return

    # An active cell whose path the registry will not resolve (outside
    # FLEX_HOME without allow_external, or missing) is unavailable, not fatal:
    # it must not take down schema generation for every other cell.
    p = registry_resolve(name)
    if p is None:
        _skip_unavailable_cell(name, "path does not resolve to a trusted location")
        yield None
        return
    if not p.exists():
        _known_cells.discard(name)
        yield None
        return

    # A path that resolves but is not a usable SQLite database is equally
    # unavailable. Probe it once, here, so schema generation and other cells'
    # queries never see the failure.
    try:
        db = _open_query_cell(p)
        try:
            db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        except Exception:
            db.close()
            raise
    except Exception as e:
        _skip_unavailable_cell(name, f"cannot open: {e}")
        yield None
        return
    try:
        is_listed = not bool(metadata.get("unlisted", 0))
        is_new = is_listed and name not in _known_cells
        if is_listed:
            _known_cells.add(name)

        # Rebuild instructions when a new cell is discovered lazily
        if is_new:
            try:
                server.instructions = build_instructions()
            except Exception:
                pass  # server may not be initialized yet during startup

        # Check if VectorCache needs warming or refreshing.
        # The daemon writes to cell .db every ~2s (mtime changes), but embedding
        # rows change much less often. Debounce: only rebuild if mtime drifted
        # by more than _VEC_REBUILD_DEBOUNCE_S, or if no cache exists yet (warmup).
        current_mtime = p.stat().st_mtime
        state = _vec_state.get(name)
        generation_current = (
            _engine_vector_state_is_current(state, db)
            if HAS_ENGINE and state else None
        )

        if not warm_vec or cell_is_no_embed(db):
            # embed-off cell → only NULL embeddings; never warm a VectorCache
            # (would be a phantom empty scoring surface). Serve FTS/SQL/structural
            # only — the query surface @orient marks semantic-scoring INERT.
            pass
        elif HAS_ENGINE and state and (
            generation_current is True
            or (generation_current is None and state['mtime'] == current_mtime)
        ):
            # Cache is fresh — just register UDF on this connection
            state['mtime'] = current_mtime
            state['last_used'] = time.time()
            register_vec_udf(db, state)
        elif HAS_ENGINE and not _no_embed:
            # Debounce: if cache exists and mtime drift is small, reuse stale cache.
            # Embeddings are mostly append-only — a slightly stale cache misses new
            # rows but doesn't return wrong results. First warmup (state None) always runs.
            if (
                state
                and (
                    (generation_current is not False
                     and (current_mtime - state['mtime']) < _VEC_REBUILD_DEBOUNCE_S)
                    or (generation_current is False
                        and _vec_drift_within_floor(state, db))
                )
            ):
                state['last_used'] = time.time()
                register_vec_udf(db, state)
                _note_vector_staleness(state, name)
            else:
                # Per-cell lock — rebuilding one cell doesn't block queries on others
                with _vec_locks_guard:
                    if name not in _vec_locks:
                        _vec_locks[name] = threading.Lock()
                    cell_lock = _vec_locks[name]

                if state is not None:
                    # WARM but drifted: serve the existing matrix NOW (~ms), and
                    # refresh in the background. The query NEVER blocks on a
                    # rebuild — staleness is bounded to the newest rows, never
                    # wrong results. This is the fix for the 30s timeouts: the
                    # fetchall+vstack rebuild no longer runs on the query thread.
                    state['last_used'] = time.time()
                    register_vec_udf(db, state)
                    _note_vector_staleness(state, name)
                    _schedule_vec_refresh(name, cell_lock)
                else:
                    # COLD (no cache yet — first warmup or post-eviction): there
                    # is nothing to serve, so build synchronously under the lock.
                    # Rare; only the very first touch of a cell pays this.
                    with cell_lock:
                        state = _vec_state.get(name)
                        if state is not None:
                            state['last_used'] = time.time()
                            register_vec_udf(db, state)
                        else:
                            new_state = _engine_build_vec_state(name, db, current_mtime)
                            if new_state:
                                new_state['last_used'] = time.time()
                                _vec_state[name] = new_state
                                register_vec_udf(db, new_state)
                                print(f"[flex-mcp]   {name}: vec_cache warmed"
                                      f" ({list(new_state['caches'].keys())})", file=sys.stderr)
                                _enforce_vec_budget(current=name)
                                _schedule_length_fill(name)

        yield db
    finally:
        db.close()


def _resolve_current_vector_state(name: str) -> dict | None:
    """Synchronously return vector state for an exact current cell generation.

    Physical-cell queries may serve a slightly stale warm cache while a daemon
    refreshes it. A composed retrieval world cannot: all member vectors must
    describe the same accepted member generations before one global scoring
    pass. This resolver therefore rebuilds a drifted member synchronously and
    publishes it to the ordinary process cache only when the database mtime was
    stable across the build.
    """
    if _no_embed or not HAS_ENGINE:
        return None
    metadata = registry_cell_metadata(name)
    if not metadata or not metadata.get("active", 1):
        return None
    try:
        path = _db_path(name)
    except FileNotFoundError:
        return None
    if not path.is_file():
        return None
    resolved_path = str(path.resolve())

    with _vec_locks_guard:
        cell_lock = _vec_locks.setdefault(name, threading.Lock())

    with cell_lock:
        current_mtime = path.stat().st_mtime
        state = _vec_state.get(name)
        if state is not None and state.get("path") == resolved_path:
            probe = _open_query_cell(path)
            try:
                generation_current = _engine_vector_state_is_current(state, probe)
            finally:
                probe.close()
            if (
                generation_current is True
                or (generation_current is None
                    and state.get("mtime") == current_mtime)
            ):
                state["mtime"] = current_mtime
                state["last_used"] = time.time()
                return state

        for _attempt in range(2):
            before_mtime = path.stat().st_mtime
            db = _open_query_cell(path)
            try:
                if cell_is_no_embed(db):
                    return None
                new_state = _engine_build_vec_state(name, db, before_mtime)
            finally:
                db.close()
            after_mtime = path.stat().st_mtime
            if before_mtime != after_mtime:
                continue
            if new_state is None:
                return None
            built_path = new_state.get("path")
            if built_path is not None and str(Path(built_path).resolve()) != resolved_path:
                continue
            new_state["mtime"] = after_mtime
            # This resolver opened the exact Registry path itself. Stamp that
            # boundary even for legacy/test builders that predate state-path
            # metadata; a mismatched non-empty builder path is rejected above.
            new_state["path"] = resolved_path
            new_state["last_used"] = time.time()
            _vec_state[name] = new_state
            _enforce_vec_budget(current=name)
            return new_state
        return None


_no_embed = False


def init(
    cell_names: list[str],
    active_names: list[str] | None = None,
    no_embed: bool = False,
    warm: bool = True,
    restrict_to_cells: bool = False,
):
    """Initialize the server: discover cells, optionally warm caches, set instructions.

    Called by serve.py (the entrypoint) before transport starts.
    cell_names: default-discoverable cells (appear in tool enum/schema).
    active_names: compatibility name for the subset whose VectorCaches should
                  be pre-warmed. Query availability is read from Registry
                  ``active``; unlisted active cells remain addressable by name.
    restrict_to_cells: True only for explicit --cell startup selection; when
                       False, exact-name active unlisted cells can still query.
    warm: when False, defer VectorCache warmup until after the MCP transport is
          accepting initialization/list_tools requests.
    """
    global _no_embed
    _no_embed = no_embed

    if active_names is None:
        active_names = cell_names  # backward compat: activate everything

    _known_cells.update(cell_names)
    if restrict_to_cells:
        _explicit_cells.update(cell_names)

    if no_embed:
        _set_warmup_state(
            status='skipped',
            total=0,
            completed=0,
            current=None,
            cells=[],
            errors=[],
            started_at=None,
            completed_at=time.time(),
        )
        print("[flex-mcp] Skipping embeddings", file=sys.stderr)
    elif warm:
        print(f"[flex-mcp] Warming {len(active_names)} of {len(cell_names)} cells...", file=sys.stderr)
        _warm_all(active_names)
    else:
        _set_warmup_state(
            status='deferred',
            total=len(active_names),
            completed=0,
            current=None,
            cells=list(active_names),
            errors=[],
            started_at=None,
            completed_at=None,
        )
        print(f"[flex-mcp] Deferring warmup for {len(active_names)} of {len(cell_names)} cells", file=sys.stderr)

    server.instructions = build_instructions()
    print(f"[flex-mcp] {len(_known_cells)} cells, {len(_vec_state)} cached", file=sys.stderr)


def get_server() -> Server:
    """Return the MCP Server instance for transport wiring."""
    return server


def _warm_all(cell_names: list[str]):
    """Pre-warm explicitly selected VectorCaches without loading a model.

    Cache construction reads stored vectors.  Query/document embedders remain
    lazy so a prewarm roster cannot pin a per-process ONNX session before any
    semantic request exists.
    """
    if not HAS_ENGINE:
        _set_warmup_state(
            status='skipped',
            total=0,
            completed=0,
            current=None,
            cells=[],
            errors=[],
            completed_at=time.time(),
        )
        print("[flex-mcp] Engine not installed — skipping warmup", file=sys.stderr)
        return
    _set_warmup_state(
        status='running',
        total=len(cell_names),
        completed=0,
        current=None,
        cells=list(cell_names),
        errors=[],
        started_at=time.time(),
        completed_at=None,
    )
    completed = 0
    errors = []
    for name in cell_names:
        _set_warmup_state(current=name)
        try:
            with get_cell(name):
                pass  # just warming the cache, context manager closes connection
        except Exception as e:
            msg = f"{name}: {e}"
            errors.append(msg)
            print(f"[flex-mcp]   {msg}", file=sys.stderr)
        completed += 1
        _set_warmup_state(completed=completed, errors=list(errors))
    _set_warmup_state(
        status='error' if errors else 'complete',
        current=None,
        completed=completed,
        errors=list(errors),
        completed_at=time.time(),
    )


def warm_cells(cell_names: list[str]):
    """Public lifecycle hook for deferred VectorCache warmup."""
    if not cell_names:
        return
    print(f"[flex-mcp] Warming {len(cell_names)} cells in background...", file=sys.stderr)
    try:
        _warm_all(cell_names)
    except Exception as e:
        print(f"[flex-mcp] background warmup error: {e}", file=sys.stderr)
        return
    state = get_warmup_state()
    if state.get('status') == 'error':
        print(
            f"[flex-mcp] Background warmup finished with "
            f"{len(state.get('errors') or [])} error(s) ({len(_vec_state)} cached)",
            file=sys.stderr,
        )
    else:
        print(f"[flex-mcp] Background warmup complete ({len(_vec_state)} cached)", file=sys.stderr)


def execute_preset(
    db: sqlite3.Connection,
    query: str,
    *,
    materializer=None,
    cell: str | None = None,
    params: dict | None = None,
) -> str:
    """Execute a @preset query. Delegates to engine."""
    if not HAS_ENGINE:
        return json.dumps({"error": "Engine not installed. Presets unavailable.",
                           "hint": "Install flex via: curl -sSL https://getflex.dev/install.sh | bash"})
    return _engine_execute_preset(
        db,
        query,
        materializer=materializer,
        cell_name=cell,
        params=params,
    )


def _execute_attaches(db: sqlite3.Connection, sql: str) -> tuple[str, str | None]:
    """Compatibility wrapper for the Flex Meta read-composition primitive."""
    return attach_registered_cells(
        db,
        sql,
        explicit_cells=_explicit_cells,
        available_cells=_known_cells,
    )


def execute_query(
    db: sqlite3.Connection,
    query: str,
    *,
    cell: str | None = None,
    runtime_environ: dict[str, str] | None = None,
    params: dict | None = None,
) -> str:
    """Execute read-only SQL or @preset on a cell. Returns JSON string."""
    sql = query.strip()

    materializer = None
    preset_executor = execute_preset
    if HAS_ENGINE:
        query_environ = dict(os.environ)
        query_environ.update(runtime_environ or {})
        context = MaterializationContext(
            primary_cell=cell,
            explicit_cells=tuple(sorted(_explicit_cells)),
            available_cells=tuple(sorted(_known_cells)),
            environ=query_environ,
        )

        def materializer(conn, statement):
            return _engine_materialize(conn, statement, context=context)

        def preset_executor(conn, statement):
            return execute_preset(
                conn,
                statement,
                materializer=materializer,
                cell=cell,
                params=params,
            )
    else:
        # Engine-less compatibility builds retain the Phase 1 Meta prelude.
        sql, err = _execute_attaches(db, sql)
        if err:
            return json.dumps({"error": err})

    return _execute_mcp_query(
        db,
        sql,
        preset_executor=preset_executor,
        materializer=materializer,
        parameters=params,
    )


# ============================================================
# Build Instructions
# ============================================================

def build_instructions() -> str:
    """Build server instructions — identity only.

    Query docs moved to the query parameter description to avoid
    the 2KB server-instructions cap (v2.1.84).
    """
    return (
        "Flex indexes the user's conversations and knowledge bases. "
        "Each cell is a self-describing SQLite database with chunks, embeddings, "
        "and graph intelligence. Use when the user asks to 'flex' or search their "
        "conversations, memories, changes, documentation, or knowledge."
    )


def _build_query_description() -> str:
    """Build the query parameter description for the public MCP surface."""
    parts = [
        "Read-only query for one Flex knowledge cell. Always pass both cell and query. Use SQL, an @preset, or SQL with keyword()/vec_ops(); plain English alone is not a query.",
        "",
        "CELLS:",
    ]

    # --- Generated: cells + descriptions ---
    cell_views = {}  # {name: set of view names}
    for name in sorted(_known_cells):
        with get_cell(name, warm_vec=False) as db:
            if db:
                desc = get_meta(db, 'description') or f"Cell: {name}"
                parts.append(f"  {name}: {desc}")
                try:
                    views = {r[0] for r in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='view'"
                    ).fetchall()}
                    cell_views[name] = views
                except Exception:
                    cell_views[name] = set()

    # --- Generated: cell types grouped by view signature ---
    from collections import defaultdict
    sig_to_cells = defaultdict(list)
    for name, views in cell_views.items():
        sig = tuple(sorted(views))
        sig_to_cells[sig].append(name)

    parts.extend(["", "CELL TYPES:"])
    for sig, cells in sorted(sig_to_cells.items(), key=lambda x: x[1][0]):
        view_list = ', '.join(sig) if sig else '(no views)'
        cell_list = ', '.join(cells)
        parts.append(f"  {view_list}:  {cell_list}")

    parts.extend([
        "",
        "MCP STARTER:",
        "- Normal path: choose the cell that matches the user's task, then call `@orient` in that cell.",
        "- `@orient` is the cell manual: schema, views, presets, examples, traps, packaged cell instructions, and local notes when present.",
        "- Structural question: write SELECTs against the listed tables/views such as chunks, sections, sessions, files, or typed views.",
        "- Exact term, id, path, symbol, or quoted string: use `keyword('literal', 'SELECT id FROM ...')` as a table source.",
        "- Multi-word names/phrases: quote the phrase inside keyword, for example `keyword('\"Northstar Coffee\"', 'SELECT id FROM chunks')`.",
        "- Semantic question: use `vec_ops('similar:natural language target', 'SELECT id FROM ...')` as a table source.",
        "- Put scope limits in the second argument to `keyword` or `vec_ops`; do not depend on a later WHERE clause to shrink a huge pool.",
        "- Join returned ids back to cell views so answers include concrete source, session, file, timestamp, and excerpt evidence.",
        "- Coding-agent cells: `chunks.content` is a search clue and may be clipped. Use `@full id=...` to recover source bodies from `messages.file_body`.",
        "- Coding-agent path recovery: use `@observed-file path=...` for Bash/stdout reads and `@file-history path=...` for ordered captures.",
        "- Treat ranks/scores as local ordering signals within one query, not stable values across searches.",
        "- Use the public Flex skills for deeper playbooks: general retrieval (`flex`), Claude Code sessions (`flex:sessions:claudecode`), and Codex sessions (`flex:sessions:codex`).",
        "",
        "STARTER EXAMPLES:",
        "@orient",
        "SELECT name, description, params FROM _presets ORDER BY name",
        "SELECT k.id, k.rank, k.snippet, c.session_id, c.position FROM keyword('\"release boundary\"', 'SELECT id FROM chunks') k JOIN chunks c ON c.id = k.id LIMIT 10",
        "SELECT v.id, v.score, c.session_id, c.position, substr(c.content,1,500) AS preview FROM vec_ops('similar:release readiness', 'SELECT id FROM chunks') v JOIN chunks c ON c.id = v.id LIMIT 10",
        "@full id=<message_or_chunk_id>",
        "@observed-file path=<path-fragment>",
    ])
    return "\n".join(parts)


# ============================================================
# Tool Description & Schema
# ============================================================

def _build_tool_description() -> str:
    """Build tool description — concise activation guidance for agents."""
    return (
        "Flex indexes the user's conversations and knowledge bases. Each cell is a "
        "self-describing SQLite database with chunks, embeddings, and graph intelligence; "
        "use Flex to search conversations, memories, changes, docs, coding-agent sessions, "
        "or project knowledge with SQL, @presets, keyword(), or vec_ops(). Choose the "
        "cell that matches the task, then call @orient in that cell first."
    )


def _build_tool_schema() -> dict:
    """Build JSON Schema. The query parameter description carries the starter contract."""
    # Describe first: visiting each cell drops unusable ones from _known_cells.
    query_description = _build_query_description()
    cell_list = sorted(_known_cells)
    return {
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "description": query_description,
            },
            "cell": {
                "type": "string",
                "description": (
                    "Knowledge cell to query by exact name. Discoverable cells: "
                    + (", ".join(cell_list) if cell_list else DEFAULT_CELL)
                    + ". Active unlisted cells are accepted by exact name even though hidden from discovery."
                ),
                "default": DEFAULT_CELL,
                "examples": cell_list if cell_list else [DEFAULT_CELL],
            },
            "params": {
                "type": "object",
                "description": "Named parameters for preset queries (e.g. {\"days\": 7} for @digest)",
                "additionalProperties": True,
            },
        },
        "required": ["query"],
    }


# ============================================================
# MCP Server
# ============================================================

server = Server("flex")


def _log_max_bytes() -> int | None:
    """Declared size at which a history file rotates (FLEX_QUERY_LOG_MAX_BYTES)."""
    return _declared_limit("FLEX_QUERY_LOG_MAX_BYTES")


def _log_max_age_days() -> float | None:
    """Declared age at which a history file rotates (FLEX_QUERY_LOG_MAX_AGE_DAYS)."""
    return _declared_limit("FLEX_QUERY_LOG_MAX_AGE_DAYS")


def _log_query(cell: str, query: str, result_json: str, elapsed_ms: float):
    """Append query to cell's history JSONL. Fire-and-forget.

    Rotation: if the file exceeds the declared size or its oldest entry the
    declared age (flex/limits.py), rotate to {stem}-history.{date}.jsonl and start fresh.
    """
    try:
        cell_path = _db_path(cell)
        history_path = cell_path.parent / f"{cell_path.stem}-history.jsonl"
        parsed = json.loads(result_json)
        if isinstance(parsed, list):
            result_count = len(parsed)
        elif isinstance(parsed, dict) and 'error' in parsed:
            result_count = -1
        else:
            result_count = 0
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "cell": cell,
            "query": query,
            "result_count": result_count,
            "elapsed_ms": round(elapsed_ms, 1),
            "result": parsed,
        }

        # Rotate if file is too large or too old
        if history_path.exists():
            rotate = False
            max_bytes = _log_max_bytes()
            max_age_days = _log_max_age_days()
            if max_bytes is not None and history_path.stat().st_size > max_bytes:
                rotate = True
            else:
                # Check age of first line
                try:
                    if max_age_days is None:
                        raise StopIteration
                    with open(history_path, 'r') as f:
                        first_line = f.readline()
                    if first_line:
                        first_ts = json.loads(first_line).get("timestamp", "")
                        if first_ts:
                            from datetime import timedelta
                            first_dt = datetime.fromisoformat(first_ts)
                            if datetime.now(timezone.utc) - first_dt > timedelta(days=max_age_days):
                                rotate = True
                except Exception:
                    pass
            if rotate:
                rotated = cell_path.parent / f"{cell_path.stem}-history.{datetime.now().strftime('%Y%m%d')}.jsonl"
                history_path.rename(rotated)

        # Write with restrictive permissions
        fd = os.open(str(history_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, 'a') as f:
            f.write(json.dumps(entry, default=str) + '\n')
    except Exception:
        pass  # never break queries for logging


def _relay_tool_available() -> bool:
    """Only expose flex_relay when the websockets extra is installed."""
    try:
        import websockets  # noqa: F401
        return True
    except ImportError:
        return False


_RELAY_TOOL = types.Tool(
    name="flex_relay",
    description=(
        "Enable or disable remote MCP access. When enabled, this flex "
        "server is reachable via a stable remote endpoint usable from "
        "claude.ai and any MCP client. Per-machine, opt-in, reversible. "
        "The MCP service must be restarted (systemctl --user restart "
        "flex-mcp) for state changes to take effect — the tool returns "
        "restart_required=true on start/stop."
    ),
    inputSchema={
        "type": "object",
        "properties": {
            "action": {
                "type": "string",
                "enum": ["start", "stop", "status"],
                "description": "start = enable relay, stop = disable, status = check current state",
            },
        },
        "required": ["action"],
    },
)


@server.list_tools()
async def handle_list_tools() -> list[types.Tool]:
    """Return the canonical Flex query tool with dynamic description and schema."""
    tools = [
        types.Tool(
            name="flex",
            description=_build_tool_description(),
            inputSchema=_build_tool_schema(),
        )
    ]
    if _relay_tool_available():
        tools.append(_RELAY_TOOL)
    return tools


async def _handle_flex_relay(arguments: dict | None) -> list[types.TextContent]:
    """Toggle the relay state. Mirrors `flex relay` CLI behavior.

    The MCP server cannot cleanly restart itself from inside a tool handler,
    so start/stop actions return ``restart_required: true`` and expect the
    caller to restart flex-mcp out-of-band.
    """
    arguments = arguments or {}
    action = arguments.get("action", "status")

    if not _relay_tool_available():
        return [types.TextContent(type="text", text=json.dumps({
            "error": "relay_unavailable",
            "message": "relay requires the websockets package",
        }))]

    from flex.registry import FLEX_HOME
    machine_id_path = FLEX_HOME / "machine_id"
    flag_path = FLEX_HOME / "relay_enabled"

    # Inline relay-state check keeps the public MCP tool self-contained.
    def _enabled() -> bool:
        if flag_path.exists():
            return True
        if machine_id_path.exists():
            try:
                flag_path.touch()
            except OSError:
                return False
            return True
        return False

    if action == "status":
        if _enabled() and machine_id_path.exists():
            mid = machine_id_path.read_text().strip()
            return [types.TextContent(type="text", text=json.dumps({
                "enabled": True,
                "machine_id": mid,
                "endpoint": f"https://{mid}.getflex.dev/sse",
            }))]
        return [types.TextContent(type="text", text=json.dumps({"enabled": False}))]

    if action == "stop":
        # Preserve machine_id as persistent identity — just drop the flag.
        # Keeps the claude.ai Connector URL stable across toggle cycles.
        if flag_path.exists():
            flag_path.unlink()
        return [types.TextContent(type="text", text=json.dumps({
            "enabled": False,
            "restart_required": True,
            "message": "Relay disabled. Restart flex-mcp service for changes to take effect.",
        }))]

    if action == "start":
        FLEX_HOME.mkdir(parents=True, exist_ok=True)
        if not machine_id_path.exists():
            import uuid
            machine_id_path.write_text(uuid.uuid4().hex[:8])
        flag_path.touch()
        mid = machine_id_path.read_text().strip()
        return [types.TextContent(type="text", text=json.dumps({
            "enabled": True,
            "machine_id": mid,
            "endpoint": f"https://{mid}.getflex.dev/sse",
            "restart_required": True,
            "message": "Relay enabled. Restart flex-mcp service to connect.",
        }))]

    return [types.TextContent(type="text", text=json.dumps({
        "error": "unknown_action", "action": action,
    }))]


# Every limit below is a declared value: a default in flex/limits.py, overridden
# by the environment (0 = none).
# The size of a result that reaches the model is Claude Code's own rule to
# state; this server does not restate it.
#   FLEX_QUERY_TIMEOUT_S     seconds one query may run before it is cancelled
#   FLEX_QUERY_CONCURRENCY   queries in flight before further ones are refused
#   FLEX_GATE_TOKEN_LIMIT    deliver results over this many tokens in windows
#   FLEX_GATE_FORCE_TOKEN_LIMIT  largest result a gate will hold or return
_QUERY_TIMEOUT_S = _declared_limit("FLEX_QUERY_TIMEOUT_S")
_QUERY_CONCURRENCY = _declared_limit("FLEX_QUERY_CONCURRENCY", int)
_QUERY_SEMAPHORE = (
    asyncio.Semaphore(_QUERY_CONCURRENCY) if _QUERY_CONCURRENCY else None
)

# The cell a call addresses when it names none.  Declared here, shown in the
# tool schema, and used by every entry point.
DEFAULT_CELL = os.environ.get("FLEX_DEFAULT_CELL") or "claude_code"

# Response gate — off unless declared.  A declared gate delivers a large result
# as lossless, labelled windows; it never discards rows.
_CHARS_PER_TOKEN = 3.5
_GATE_TOKEN_LIMIT = _declared_limit("FLEX_GATE_TOKEN_LIMIT", int)
_GATE_CHAR_LIMIT = (
    int(_GATE_TOKEN_LIMIT * _CHARS_PER_TOKEN) if _GATE_TOKEN_LIMIT else None
)
_GATE_FORCE_LIMIT = _declared_limit("FLEX_GATE_FORCE_TOKEN_LIMIT", int)
_GATE_FORCE_CHAR_LIMIT = (
    int(_GATE_FORCE_LIMIT * _CHARS_PER_TOKEN) if _GATE_FORCE_LIMIT else None
)
# Presets exempt from the response gate. orient is the introspection entry
# point — it must always return whole. Aliases mirror engine.execute_preset.
_UNGATED_PRESETS = frozenset({
    'orient', 'help', 'info', 'about', 'introspect', 'orientation',
})


def _is_ungated_preset(query: str) -> bool:
    """True if query is a gate-exempt preset (orient + aliases)."""
    q = query.lstrip()
    if not q.startswith('@'):
        return False
    return q[1:].split()[0].lower() in _UNGATED_PRESETS if len(q) > 1 else False


# Window sizes apply only when a gate is declared.
_PREVIEW_CHAR_BUDGET = int(os.environ.get("FLEX_GATE_FIRST_WINDOW_CHARS") or 2000)
_CONTINUATION_CHAR_BUDGET = int(
    os.environ.get("FLEX_GATE_WINDOW_CHARS") or 28_000
)
_RESULT_WINDOWS = ResultWindowStore(
    ttl_seconds=_declared_limit("FLEX_RESULT_WINDOW_TTL"),
    max_entries=_declared_limit("FLEX_RESULT_WINDOW_COUNT", int),
    max_result_chars=_GATE_FORCE_CHAR_LIMIT,
)


def _query_needs_vectors(
    db: sqlite3.Connection,
    query: str,
    *,
    cell: str | None = None,
) -> bool:
    """Return whether a query actually needs the per-cell VectorCache.

    Structural SQL, FTS, and most presets must stay cheap on a cold MCP
    process.  In particular, source-recovery presets such as ``@full`` should
    never allocate a multi-gigabyte embedding matrix merely to fetch one row.
    Preset SQL is inspected before execution so custom semantic presets still
    warm on demand.
    """
    from flex.retrieve.vec_ops import query_uses_vector_form as query_uses_vec_ops

    sql = query.strip().lstrip("!").lstrip()
    if query_uses_vec_ops(sql):
        return True
    if not sql.startswith("@"):
        return False

    name = sql[1:].split(None, 1)[0].lower() if len(sql) > 1 else ""
    if not name:
        return False
    try:
        from flex.retrieve.presets import PresetLoader

        preset = PresetLoader(db).load(name)
    except (KeyError, ValueError, sqlite3.Error):
        # A few pre-envelope cells retained only ``name, sql``; keep their
        # vector warmup behavior until those artifacts are rebuilt.
        try:
            row = db.execute(
                "SELECT sql FROM _presets WHERE lower(name) = ?", (name,)
            ).fetchone()
        except sqlite3.Error:
            return False
        return bool(row and row[0] and query_uses_vec_ops(str(row[0])))
    return any(
        query_uses_vec_ops(str(item.get("sql") or ""))
        for item in preset.get("queries", [])
    )


def _refuse_oversized_result(result: str) -> str | None:
    """The refusal for a result over FLEX_RESULT_MAX_BYTES, else None.

    A result is returned whole or refused whole: it is never cut.  The refusal
    names the size, the declared limit and how to narrow (a query: WHERE,
    selected columns, a range).
    """
    max_bytes = _declared_limit("FLEX_RESULT_MAX_BYTES", int)
    if max_bytes is None or not isinstance(result, str):
        return None
    if len(result) * 4 <= max_bytes:
        return None  # cannot exceed: at most 4 bytes per character
    size = len(result) if len(result) > max_bytes else len(result.encode("utf-8"))
    if size <= max_bytes:
        return None
    return json.dumps({
        "error": "result too large",
        "result_bytes": size,
        "limit_bytes": max_bytes,
        "declared_by": "FLEX_RESULT_MAX_BYTES",
        "hint": "Narrow the query (WHERE, selected columns, a range); "
                "the result was refused whole, not cut.",
    })


def _execute_open_cell_query(
    cell: str,
    query: str,
    db: sqlite3.Connection,
    runtime_environ: dict[str, str] | None = None,
    params: dict | None = None,
) -> str:
    """Execute one query against an already opened cell connection."""
    # Time budget: declared (FLEX_QUERY_TIMEOUT_S, default in flex/limits.py).
    timeout_s = _QUERY_TIMEOUT_S
    if timeout_s is not None:
        deadline = time.monotonic() + timeout_s

        def _check_timeout():
            if time.monotonic() > deadline:
                return 1  # non-zero = abort
            return 0

        db.set_progress_handler(_check_timeout, 1000)  # check every 1K opcodes
    else:
        db.set_progress_handler(None, 0)

    start = time.monotonic()
    try:
        result = execute_query(
            db, query, cell=cell, runtime_environ=runtime_environ,
            params=params,
        )
        elapsed_ms = (time.monotonic() - start) * 1000
        refusal = _refuse_oversized_result(result)
        if refusal is not None:
            result = refusal
        _log_query(cell, query, result, elapsed_ms)
        return result
    except sqlite3.OperationalError as e:
        if 'interrupt' in str(e).lower() and timeout_s is not None:
            error_msg = json.dumps({"error": f"Query timed out after {timeout_s}s"})
        else:
            msg = str(e)
            hint = None
            if "no such column" in msg or "no such table" in msg:
                hint = 'Use @orient to see available views, columns, and tables.'
            elif "not valid SQL" in msg.lower() or "near " in msg:
                hint = 'Use @orient to see query examples and syntax.'
            error_msg = json.dumps({"error": msg, **({"hint": hint} if hint else {})})
        _log_query(cell, query, error_msg, (time.monotonic() - start) * 1000)
        return error_msg
    except Exception as e:
        error_msg = json.dumps({"error": f"{type(e).__name__}: {e}"})
        _log_query(cell, query, error_msg, (time.monotonic() - start) * 1000)
        return error_msg


def _unknown_cell_result(cell: str) -> str:
    from flex.registry import retired_cell_message

    retired = retired_cell_message(cell)
    if retired:
        return json.dumps({"error": retired, "retired": True})
    available = sorted(_known_cells)
    on_disk = set(discover_cells()) - set(available) - _unresolvable_logged
    msg = {"error": f"Unknown cell: {cell}", "available": available}
    if on_disk:
        msg["also_on_disk"] = sorted(on_disk)
    return json.dumps(msg)


def _ensure_ledger_query_cell() -> bool:
    """Provision Ledger on its first query without a separate install command.

    Ledger owns its schema and registration lifecycle.  Once its bespoke CLI is
    removed, ``cell=ledger`` itself must be a sufficient entry point for a new
    Flex installation.  Existing inactive or retired registrations remain
    unavailable; only an as-yet unregistered Ledger cell is created here.
    """
    metadata = registry_cell_metadata("ledger")
    if metadata is not None:
        active = bool(metadata.get("active", 1))
        if active:
            _known_cells.add("ledger")
        return active

    from flex.registry import retired_cell_message

    if retired_cell_message("ledger"):
        return False

    from flex.modules.extension.ledger.install import open_ledger

    conn = open_ledger()
    conn.close()
    metadata = registry_cell_metadata("ledger")
    if metadata and metadata.get("active", 1):
        _known_cells.add("ledger")
        return True
    return False


def _execute_ledger_mutation_query(
    cell: str,
    query: str,
    runtime_environ: dict[str, str] | None = None,
) -> str:
    """Execute the writable contract owned by the Ledger cell."""
    if _explicit_cells and cell not in _explicit_cells:
        return _unknown_cell_result(cell)
    if not _ensure_ledger_query_cell():
        return _unknown_cell_result(cell)

    from flex.modules.extension.ledger.install import open_ledger
    from flex.modules.extension.ledger.sql import (
        execute_mutation,
        register_functions,
    )

    query_environ = dict(os.environ)
    query_environ.update(runtime_environ or {})
    try:
        author = resolve_runtime_seed(
            environ=query_environ, require_cell_id=False
        )
    except ValueError:
        author = None

    start = time.monotonic()
    conn = open_ledger()
    try:
        register_functions(
            conn,
            author_provider=author.cell if author else None,
            author_session_id=author.session_id if author else None,
            author_source=author.source if author else None,
        )
        try:
            result = execute_mutation(conn, query)
        except sqlite3.DatabaseError as exc:
            result = json.dumps({"error": str(exc)})
        _log_query(cell, query, result, (time.monotonic() - start) * 1000)
        return result
    finally:
        conn.close()


def _execute_cell_query(
    cell: str,
    query: str,
    runtime_environ: dict[str, str] | None = None,
    params: dict | None = None,
) -> str:
    """Synchronous cell query — warm vectors only for semantic execution."""
    target_opener = registry_query_target_opener(cell)
    if target_opener is not None:
        if _explicit_cells and cell not in _explicit_cells:
            return _unknown_cell_result(cell)
        try:
            with target_opener(
                query=query,
                vector_state_resolver=_resolve_current_vector_state,
                explicit_cells=tuple(sorted(_explicit_cells)),
                available_cells=tuple(sorted(_known_cells)),
            ) as db:
                return _execute_open_cell_query(
                    cell, query, db, runtime_environ=runtime_environ,
                    params=params,
                )
        except (OSError, RuntimeError, sqlite3.DatabaseError) as exc:
            result = json.dumps({"error": str(exc)})
            _log_query(cell, query, result, 0.0)
            return result

    if cell == "ledger":
        if _explicit_cells and cell not in _explicit_cells:
            return _unknown_cell_result(cell)
        from flex.modules.extension.ledger.sql import mutation_operation
        if mutation_operation(query) is not None:
            return _execute_ledger_mutation_query(
                cell, query, runtime_environ=runtime_environ
            )
        if not _ensure_ledger_query_cell():
            return _unknown_cell_result(cell)
    with get_cell(cell, warm_vec=False) as db:
        if db is None:
            return _unknown_cell_result(cell)
        if not _query_needs_vectors(db, query, cell=cell):
            return _execute_open_cell_query(
                cell, query, db, runtime_environ=runtime_environ,
                params=params,
            )

    # Semantic queries pay the cold-cache cost for their selected cell only.
    with get_cell(cell, warm_vec=True) as db:
        if db is None:
            return _unknown_cell_result(cell)
        return _execute_open_cell_query(
            cell, query, db, runtime_environ=runtime_environ,
            params=params,
        )


def _token_header(result_json: str) -> tuple[int, int, str]:
    """Parse result and build token estimate header.

    Returns (row_count, est_tokens, header_line).
    """
    n_chars = len(result_json)
    est_tokens = int(n_chars / _CHARS_PER_TOKEN)

    try:
        parsed = json.loads(result_json)
    except (json.JSONDecodeError, ValueError):
        parsed = None

    if isinstance(parsed, list):
        row_count = len(parsed)
    elif isinstance(parsed, dict) and isinstance(parsed.get("results"), list):
        row_count = len(parsed["results"])
    else:
        row_count = 0

    if est_tokens >= 1000:
        tok_str = f"~{est_tokens / 1000:.1f}K tok"
    else:
        tok_str = f"~{est_tokens} tok"

    header = f"[{row_count} rows, {tok_str}]"
    return row_count, est_tokens, header


def _continuation_owner(runtime_environ: dict[str, str]) -> str:
    """Return a process-local caller key without exposing runtime identity."""
    if runtime_environ:
        encoded = json.dumps(
            sorted(runtime_environ.items()), separators=(",", ":")
        ).encode("utf-8")
        return "runtime:" + hashlib.sha256(encoded).hexdigest()
    try:
        return f"mcp-session:{id(server.request_context.session)}"
    except (AttributeError, LookupError):
        return "anonymous"


def _window_response(payload: dict, *, continuation: bool = False) -> str:
    label = "continuation" if continuation else "windowed"
    return (
        f"[{payload.get('row_count', 0)} rows, "
        f"~{payload.get('estimated_tokens', 0) / 1000:.1f}K tok — {label}]\n"
        + json.dumps(payload, indent=2, ensure_ascii=False, default=str)
    )


@server.call_tool()
async def handle_call_tool(
    name: str, arguments: dict | None
) -> list[types.TextContent]:
    """Handle flex tool calls. Runs DB work in executor to avoid blocking."""
    if name == "flex_relay":
        return await _handle_flex_relay(arguments)

    # ``flex_search`` remains callable for already-installed clients, but is
    # deliberately not advertised: new clients should receive one universal
    # tool named ``flex``.
    if name not in {"flex", "flex_search"}:
        return [types.TextContent(type="text", text=json.dumps({"error": f"Unknown tool: {name}"}))]

    if not arguments or "query" not in arguments:
        return [types.TextContent(type="text", text=json.dumps({"error": "Missing required argument: query"}))]

    query = arguments["query"]
    max_query_bytes = _declared_limit("FLEX_MAX_QUERY_BYTES", int)
    if max_query_bytes is not None and len(query.encode("utf-8")) > max_query_bytes:
        return [types.TextContent(type="text", text=json.dumps({
            "error": "Query too large",
            "limit_bytes": max_query_bytes,
            "declared_by": "FLEX_MAX_QUERY_BYTES",
        }))]
    cell = arguments.get("cell", DEFAULT_CELL)
    try:
        request_meta = server.request_context.meta
        runtime_environ = environment_from_request_metadata(
            request_meta.model_dump(exclude_none=True) if request_meta else None
        )
    except LookupError:
        runtime_environ = {}

    # Named parameters travel as a typed dict, never re-serialised as text:
    # an integer stays an integer and a string stays a string, whatever it
    # looks like.  Preset queries read them by name; plain SQL binds them.
    params_arg = arguments.get("params") or {}
    if not isinstance(params_arg, dict):
        return [types.TextContent(type="text", text=json.dumps({
            "error": "params must be an object of named values",
        }))]

    # ``!`` continues the immutable result snapshot created by the same
    # unprefixed query.  It never executes the SQL a second time.
    continuation_requested = False
    if query.startswith('!'):
        continuation_requested = True
        query = query[1:].lstrip()

    # orient (+ aliases) is never gated — introspection must return whole.
    ungated = _is_ungated_preset(query)
    owner = _continuation_owner(runtime_environ)

    if continuation_requested:
        payload = _RESULT_WINDOWS.continue_result(
            owner=owner,
            cell=cell,
            query=query,
            page_chars=_CONTINUATION_CHAR_BUDGET,
        )
        return [types.TextContent(
            type="text", text=_window_response(payload, continuation=True)
        )]

    semaphore = _QUERY_SEMAPHORE
    if semaphore is not None and semaphore.locked():
        return [types.TextContent(type="text", text=json.dumps({
            "error": "Flex query concurrency limit reached",
            "limit": _QUERY_CONCURRENCY,
            "declared_by": "FLEX_QUERY_CONCURRENCY",
            "hint": "Retry shortly; MCP handshakes and health checks remain available.",
        }))]

    loop = asyncio.get_running_loop()
    if semaphore is not None:
        await semaphore.acquire()
    try:
        outcome = await loop.run_in_executor(
            None,
            partial(
                _execute_with_notices, cell, query, runtime_environ,
                params_arg or None,
            ),
        )
    finally:
        if semaphore is not None:
            semaphore.release()
    result, notices = outcome

    # Token estimate header + gate
    row_count, est_tokens, header = _token_header(result)
    if notices:
        header = header[:-1] + " — " + "; ".join(notices) + "]"

    if (
        _GATE_TOKEN_LIMIT is not None
        and not ungated
        and est_tokens > _GATE_TOKEN_LIMIT
    ):
        payload = _RESULT_WINDOWS.start(
            owner=owner,
            cell=cell,
            query=query,
            result_json=result,
            row_count=row_count,
            estimated_tokens=est_tokens,
            page_chars=_PREVIEW_CHAR_BUDGET,
        )
        return [types.TextContent(type="text", text=_window_response(payload))]

    # A fresh unprefixed query always supersedes any older continuation with
    # the same caller/cell/query address.
    _RESULT_WINDOWS.discard(owner, cell, query)

    # Only a declared force limit can refuse an orientation, and then with
    # valid JSON rather than a slice through the serialized result.
    if (
        ungated
        and _GATE_FORCE_LIMIT is not None
        and est_tokens > _GATE_FORCE_LIMIT
    ):
        error = {
            "status": "result_too_large",
            "row_count": row_count,
            "estimated_tokens": est_tokens,
            "limit_tokens": _GATE_FORCE_LIMIT,
            "declared_by": "FLEX_GATE_FORCE_TOKEN_LIMIT",
        }
        return [types.TextContent(
            type="text", text=f"{header}\n{json.dumps(error, indent=2)}"
        )]

    return [types.TextContent(type="text", text=f"{header}\n{result}")]


def _execute_with_notices(cell, query, runtime_environ, params):
    """Executor entry: run the query and collect notices on the same thread."""
    _take_vector_notices()
    if params:
        result = _execute_cell_query(cell, query, runtime_environ, params)
    else:
        result = _execute_cell_query(cell, query, runtime_environ)
    return result, _take_vector_notices()


# ============================================================
# Backward compat: python -m flex.mcp_server still works
# ============================================================

if __name__ == "__main__":
    from flex.serve import main
    main()


# ============================================================
# Transport and lifecycle moved to serve.py
# ============================================================
