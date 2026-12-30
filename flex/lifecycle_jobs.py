"""Scoped provider jobs. Scheduling lives in lifecycle_worker, never here.

Each job runs in a disposable process, uses the common physical-cell lease,
and delegates interpretation and publication to the existing provider writer.
"""
from __future__ import annotations

import importlib
import inspect
import json
import os
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path


DOCUMENT_TYPES = {"filesystem", "docpac", "markdown", "obsidian"}
SESSION_TYPES = {"claude_code", "claude-code", "codex", "goose", "pi"}
# Document cells that may hold NULL vectors in _raw_chunks; _semantic admits one
# only if it actually has the table, the column and a vector tag.
SEMANTIC_DOCUMENT_TYPES = {"filesystem", "markdown", "docpac"}
SEMANTIC_TYPES = SESSION_TYPES | SEMANTIC_DOCUMENT_TYPES
SEMANTIC_BUDGET_S = 20
SEMANTIC_MORE_EXIT = 76     # budget spent with debt left: run again soon
ENRICHMENT_INTERVAL_S = 86400
PACE_KEY = "embedding_pace"
LOAD_BUDGET_S = 120         # one pass over a long history; the next goes on after a pause


_ASKED: dict = {}           # path -> (when, whether the database has vectors made)


def only_vectors(cell) -> bool:
    """Whether this is a database that agents write into and that wants vectors.

    There is no source to read it from, so making them is all the worker does
    for it. Its row says `mutable`; the database itself says that it has vectors
    (flex/compile/embed.py, make_vectors).
    """
    if cell.get("lifecycle") != "mutable" or not cell.get("path"):
        return False
    asked = _ASKED.get(cell["path"])
    if asked is None or time.monotonic() - asked[0] > 60:
        from flex.core import get_meta
        try:
            with closing(sqlite3.connect(f"file:{cell['path']}?mode=ro", uri=True, timeout=0.2)) as db:
                wants = bool(get_meta(db, "vec:model")) and get_meta(db, "embed") not in {None, "false", "0"}
        except sqlite3.Error:
            wants = bool(asked and asked[1])        # busy or away: as it was
        asked = _ASKED[cell["path"]] = (time.monotonic(), wants)
    return asked[1]


def local_cells(cells):
    """Rootless external publishers are deliberately not local compilers.

    claude_code is followed by its name; a static clone of a session database
    must not accidentally start ingesting. Listing is a discovery presentation
    setting, not source-update authority.
    """
    return [c for c in cells if c.get("active", 1) and (
        (c.get("lifecycle") == "watch" and (
            (c.get("cell_type") in DOCUMENT_TYPES | SESSION_TYPES
             and (c.get("watch_path") or c.get("corpus_path")))
            or c.get("refresh_module") or c.get("refresh_script")
        )) or c.get("name") == "claude_code" or only_vectors(c)
    )]


def made_from(cell) -> list[str]:
    """The databases a derived one is made from, as its row names them: detector_config {"after": ["name", …]}."""
    try:
        after = json.loads(cell.get("detector_config") or "{}").get("after", [])
    except (ValueError, AttributeError):
        return []
    return after if isinstance(after, list) else []


def _connection(cell):
    db = sqlite3.connect(cell["path"], timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=30000")
    db.execute("PRAGMA synchronous=NORMAL")  # WAL is already on; fewer fsyncs per commit
    return db


def _module(cell, *, semantic=False):
    """Module owns its signature short circuit; no parent-process probe imports."""
    from flex.refresh import _is_safe_refresh_module
    module = cell.get("refresh_module")
    if not module:
        raise RuntimeError(f"No provider adapter for {cell['name']}")
    safe, reason = _is_safe_refresh_module(module)
    if not safe:
        raise RuntimeError(reason)
    from flex.registry import load_plugins
    load_plugins()
    from flex.modules.specs import discover_install_modules
    discover_install_modules()
    mod = importlib.import_module(module)
    fn = mod.refresh
    kwargs = {"graph": False, "dry_run": False}
    if "semantic" in inspect.signature(fn).parameters:
        kwargs["semantic"] = semantic
    stats = fn(cell["path"], **kwargs)
    if stats is None:
        raise RuntimeError("Provider returned no completion")
    if stats.get("skipped") in {"source missing", "stat failed"}:
        raise RuntimeError(stats["skipped"])
    return stats


def _reconcile(cell, operation):
    name, kind = cell["name"], cell.get("cell_type")
    root = cell.get("watch_path") or cell.get("corpus_path")
    if root and not Path(root).expanduser().exists():
        raise FileNotFoundError(f"Declared source missing: {root}")
    if kind in SESSION_TYPES and operation == "reconcile":
        from flex import settings
        with _connection(cell) as db:
            settings.into_views(db, name)
    # A database with Claude Code's type and views may hold another source's chats: its row names what updates it.
    if kind in {"claude_code", "claude-code"} and not cell.get("refresh_module"):
        from flex.modules.claude_code.compile.worker import scan_beside_sessions, scan_sessions
        deadline = time.time() + LOAD_BUDGET_S
        with _connection(cell) as db:
            stats = scan_sessions(db, {}, {}, deadline)
            if not stats.get("deadline_hit"):       # what was said comes before what lies beside it
                stats["beside"] = scan_beside_sessions(db, max(deadline, time.time() + LOAD_BUDGET_S / 4))
                stats["deadline_hit"] = stats["beside"].get("deadline_hit", 0)
        if stats.get("failed") or stats.get("backoff_pending"):
            raise RuntimeError(f"Claude reconciliation incomplete: {stats}")
        return stats
    if kind == "codex":
        from flex.modules.codex.compile.worker import scan_codex_cells
        return scan_codex_cells(
            deadline=time.time() + (2 if operation == "tick" else 20),
            embed=False, discover=operation != "tick", cell_names={name},
        )
    if kind == "filesystem":
        from flex.modules.fs.compile.worker import scan_filesystem_cells
        return scan_filesystem_cells(cell_names={name})
    if kind in {"docpac", "markdown", "obsidian"}:
        from flex.modules.markdown.compile.profile import profile_name_for_cell
        profile = profile_name_for_cell(cell)
        if profile in {"markdown", "obsidian"}:
            from flex.modules.markdown.compile.worker import scan_markdown_cells
            return scan_markdown_cells(cell_names={name})
        from flex.modules.docpac.compile.worker import scan_docpac_cells
        return scan_docpac_cells(None, {}, cell_names={name})
    if cell.get("refresh_script"):
        from flex.refresh import _refresh_cell
        stats = _refresh_cell(name, quiet=True)
        if stats is None:
            raise RuntimeError("Provider script failed")
        return stats
    return _module(cell)


def _events(cell, paths):
    kind = cell.get("cell_type")
    if kind in {"claude_code", "claude-code"} and not cell.get("refresh_module"):
        from flex.modules.claude_code.compile.worker import sync_session_paths
        with _connection(cell) as db:
            stats = sync_session_paths(db, paths, {}, {})
        if stats.get("failed") or stats.get("backoff_pending"):
            raise RuntimeError(f"Claude events incomplete: {stats}")
        return stats
    if kind not in DOCUMENT_TYPES | {"codex", "goose", "pi"}:
        # Derived modules understand complete input signatures, not source paths.
        return _reconcile(cell, "reconcile")
    from flex.watch import Invalidation
    invalidations = [
        Invalidation(cell["name"], Path(p), time.monotonic(), "modified")
        for p in paths
    ]
    if kind == "filesystem":
        # The public Filesystem compiler must not depend on optional
        # engine glue being installed merely to consume an exact path event.
        from flex.modules.fs.compile.worker import drain_filesystem_invalidations
        stats = drain_filesystem_invalidations(invalidations)
    else:
        try:
            from flex.modules.engines import drain_corpus_paths
        except ImportError:
            return _reconcile(cell, "reconcile")
        stats = drain_corpus_paths(invalidations)
    if stats.get("failed") or stats.get("deferred"):
        raise RuntimeError("Provider event batch incomplete")
    return {k: v for k, v in stats.items() if k not in {"deferred", "failed_events"}}


def _embeddable(db, cell):
    """True when the cell has NULL-able chunk vectors this job may fill.

    Session cells predate vector tags and are stamped on first write. A document
    cell without a tag has no declared vector space, so it is left alone.
    """
    columns = {r[1] for r in db.execute("PRAGMA table_info(_raw_chunks)")}
    if not {"embedding", "content", "timestamp"} <= columns:
        return False
    if cell.get("cell_type") in SESSION_TYPES:
        return True
    from flex.core import get_meta
    return bool(get_meta(db, "vec:model"))


def _apply_serving_store(cell):
    """Bring this cell's table in the serving store up to date from its change log.

    Only a table the store already holds is updated; a cell enters the store by an
    explicit build. A failure is reported and never fails the semantic turn: queries
    read rows newer than the store from the source meanwhile.
    """
    try:
        from flex.registry import resolve_cell
        from flex.retrieve import serving_store
        # A cell that keeps its serving tables inside its own database is updated there.
        with sqlite3.connect(f"file:{cell['path']}?mode=ro", uri=True) as own:
            kept = own.execute("SELECT 1 FROM sqlite_schema WHERE name = ?", (serving_store.INSIDE_META,)).fetchone()
            logged = own.execute("SELECT 1 FROM sqlite_schema WHERE name = '_vector_changes'").fetchone()
        if kept:
            return serving_store.apply(cell["path"], cell["path"], cell["name"], inside=True) if logged else None
        store = resolve_cell("v256")
        if store is None or not Path(store).is_file():
            return None
        table = serving_store.table_name(cell["name"])
        with sqlite3.connect(f"file:{store}?mode=ro", uri=True) as probe:
            if not probe.execute("SELECT 1 FROM sqlite_schema WHERE name = ?", (table,)).fetchone():
                return None
        # Without a change log an update would be a full build on every turn; the
        # coverage timer refreshes such a table instead.
        with sqlite3.connect(f"file:{cell['path']}?mode=ro", uri=True) as src:
            if not src.execute("SELECT 1 FROM sqlite_schema WHERE name = '_vector_changes'").fetchone():
                return None
        return serving_store.apply(str(store), cell["path"], cell["name"])
    except Exception as exc:
        print(f"[lifecycle-job] {cell['name']}: serving store not updated: {exc}", file=sys.stderr)
        return {"error": str(exc)}


def _keep_pace(db, seconds, tally):
    """Add one turn to the record from which the time left is estimated.

    ``worked`` is the time spent embedding, ``passed`` that with the pauses
    between turns, of which one longer than a minute counts as a minute: the
    computer was off, or there was nothing to do. It is halved after an hour of
    work, so that it follows the pace of today.
    """
    from flex.core import get_meta, set_meta
    if not tally.get("texts"):
        return
    try:
        pace = json.loads(get_meta(db, PACE_KEY) or "{}")
    except ValueError:
        pace = {}
    now = time.time()
    pause = min(60, max(0, now - seconds - pace.get("at", now - seconds)))
    pace = {"worked": pace.get("worked", 0) + seconds, "passed": pace.get("passed", 0) + pause + seconds,
            "texts": pace.get("texts", 0) + tally["texts"], "chars": pace.get("chars", 0) + tally["chars"]}
    if pace["worked"] > 3600:
        pace = {k: v / 2 for k, v in pace.items()}
    set_meta(db, PACE_KEY, json.dumps({**pace, "at": now}))


def _semantic(cell):
    from flex.admission import try_heavy_lease
    with try_heavy_lease(detail=f"lifecycle semantic:{cell['name']}") as lease:
        if not lease.acquired:
            return {"deferred": True}
        from flex.modules.claude_code.compile.worker import _batch_embed_chunks
        from flex.core import get_meta, set_meta
        with _connection(cell) as db:
            if not _embeddable(db, cell):
                return {"skipped": "no embeddable chunks"}
            if get_meta(db, "embed") in {"false", "0"}:
                return {"skipped": "embed disabled"}
            from flex.compile.embed import RUN_KEY, RUN_QUIET_S
            if only_vectors(cell) and time.time() - float(get_meta(db, RUN_KEY) or 0) < RUN_QUIET_S:
                return {"skipped": "a Modal run is making them"}       # new and old alike: it has no history apart
            try:
                # Must stay in step with the selection query in
                # _batch_embed_chunks or the planner will not use it.
                db.execute(
                    "CREATE INDEX IF NOT EXISTS idx_raw_chunks_null_embedding "
                    "ON _raw_chunks(timestamp) "
                    "WHERE embedding IS NULL AND content IS NOT NULL"
                )
                # Document cells were created without it; newest-row and lag
                # queries otherwise scan the whole table.
                db.execute(
                    "CREATE INDEX IF NOT EXISTS idx_raw_chunks_timestamp "
                    "ON _raw_chunks(timestamp)"
                )
                db.commit()
            except sqlite3.OperationalError as exc:
                print(f"[lifecycle-job] {cell['name']}: null-embedding index skipped: {exc}",
                      file=sys.stderr)
            tally, began = {}, time.time()
            embedded = _batch_embed_chunks(
                db, batch_size=64, quiet=True, deadline=began + SEMANTIC_BUDGET_S, tally=tally,
            )
            db.commit()
            _keep_pace(db, time.time() - began, tally)
            served = _apply_serving_store(cell)
            # Debt left after real progress: the scheduler should come back soon.
            more = embedded > 0 and db.execute(
                "SELECT 1 FROM _raw_chunks WHERE embedding IS NULL "
                "AND content IS NOT NULL LIMIT 1"
            ).fetchone() is not None
            # Graph/fingerprint/source-pooling work is admitted here, not on
            # structural capture, and waits until the backlog is drained.
            if not more and cell.get("cell_type") in SESSION_TYPES:
                last = float(get_meta(db, "last_enrichment_ts") or 0)
                if time.time() - last >= ENRICHMENT_INTERVAL_S:
                    from flex.modules.claude_code import run_enrichment
                    # Stamp the attempt first: a run killed by the child timeout
                    # must wait its interval, not retake the semantic turn forever.
                    set_meta(db, "last_enrichment_ts", str(time.time()))
                    db.commit()
                    run_enrichment(db, cell_type=cell.get("cell_type"))
                    db.commit()
            result = {"embedded": embedded, "more": more}
            if served:
                result["served"] = served
            return result


def execute_job(name, operation="reconcile", paths=(), *, admitted=False):
    from flex.admission import try_cell_lease
    from flex.registry import (
        get_cell_metadata, mark_refresh_started, mark_refresh_failed,
        mark_refresh_committed,
    )
    cell = get_cell_metadata(name)
    if not cell or not cell.get("active", 1):
        return {"skipped": "inactive or missing"}
    if not Path(cell["path"]).is_file():
        mark_refresh_failed(name, f"Database missing: {cell['path']}", pending=1)
        raise FileNotFoundError(cell["path"])
    from contextlib import nullcontext
    from types import SimpleNamespace
    admission = nullcontext(SimpleNamespace(acquired=True)) if admitted else try_cell_lease(cell["path"])
    with admission as lease:
        if not lease.acquired:
            return {"deferred": True}
        if operation == "semantic":
            # Semantic availability is not structural freshness.
            return _semantic(cell)
        if operation == "remote":
            from flex.refresh import refresh_cell
            stats = refresh_cell(name, quiet=True, _cell_admitted=True)
            if stats is None:
                raise RuntimeError("Remote refresh failed")
            return stats
        if operation == "tick":
            # The provider already commits changed append generations. A warm
            # no-op stat check must not manufacture a Registry generation or
            # erase full-source debt on every two-second heartbeat.
            try:
                stats = _reconcile(cell, operation)
            except Exception as exc:
                mark_refresh_failed(name, str(exc), pending=1)
                raise
            pending = max(int(stats.get("reconciliation_deferred") or 0),
                          int(stats.get("deadline_hit") or 0),
                          int(cell.get("refresh_pending") or 0) if cell.get("reconciliation_required") else 0)
            if pending:
                mark_refresh_started(name, pending=pending, reconciliation_required=True)
            return {**stats, "pending": pending}
        mark_refresh_started(name, pending=1,
                             reconciliation_required=True if operation == "reconcile" else None)
        try:
            stats = _events(cell, paths) if operation == "events" else _reconcile(cell, operation)
            current = get_cell_metadata(name)
            if str(current.get("refresh_status") or "").startswith("error"):
                raise RuntimeError(current.get("refresh_error") or current["refresh_status"])
            pending = max(int(stats.get("pending") or 0),
                          int(stats.get("reconciliation_deferred") or 0),
                          int(stats.get("deadline_hit") or 0))
            if cell.get("cell_type") in DOCUMENT_TYPES:
                # These adapters own scoped completion receipts. Never turn a
                # partial legacy scanner into a clean full reconciliation.
                pending = max(pending, int(current.get("refresh_pending") or 0))
                if operation == "reconcile" and current.get("reconciliation_required"):
                    pending = max(1, pending)
            if operation != "reconcile" and cell.get("reconciliation_required"):
                pending = max(1, pending)
            if pending:
                mark_refresh_started(name, pending=pending, reconciliation_required=True)
            else:
                mark_refresh_committed(
                    name, source_signature=stats.get("source_signature") or current.get("source_signature"),
                    source_high_water=stats.get("source_high_water") or current.get("source_high_water"),
                )
        except Exception as exc:
            mark_refresh_failed(name, str(exc), pending=1)
            raise
    if stats.get("indexed") or stats.get("deleted"):
        _refresh_derived(name)
    return {**stats, "pending": pending}


def _refresh_derived(name):
    """Bring the watched databases that are made from this one up to date, now that it has changed.

    Each records its own status. A failure there is its own and not this job's, and
    its regular check tries again.
    """
    from flex.registry import list_cells
    for cell in list_cells():
        if cell.get("lifecycle") == "watch" and cell.get("active", 1) and cell["name"] != name and name in made_from(cell):
            try:
                execute_job(cell["name"])
            except Exception as exc:
                print(f"[lifecycle-job] {cell['name']}, made from {name}: {exc}", file=sys.stderr)


def main():
    os.environ["FLEX_EMBED_SERVICE_ONLY"] = "1"
    payload = json.load(sys.stdin)
    try:
        result = execute_job(payload["cell"], payload["operation"], payload.get("paths", ()))
    except Exception as exc:
        print(f"[lifecycle-job] {payload['cell']}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, default=str))
    if result.get("deferred"):
        return 75
    return SEMANTIC_MORE_EXIT if result.get("more") else 0


if __name__ == "__main__":
    raise SystemExit(main())
