"""Applies file events to the databases of the older document readers."""

import hashlib
import sqlite3
import sys
import time
from pathlib import Path


def _bounded_paths(paths, deadline, leftover):
    """Yield paths until the wall-clock deadline; park the rest in `leftover`.

    Per-file cost varies widely (a four-line note vs a transcript that has to be
    embedded), so a count bound is not a time bound. Only the clock is.
    """
    for i, path in enumerate(paths):
        if deadline is not None and time.time() >= deadline:
            leftover.extend(paths[i:])
            return
        yield path


def _source_module(name):
    """A session source's refresh module, packaged with flex or installed in ~/.flex/modules."""
    import importlib
    try:
        return importlib.import_module(f"flex.modules.{name}.refresh")
    except ModuleNotFoundError:
        from flex.modules.specs import discover_install_modules
        discover_install_modules()
        return importlib.import_module(f"flex.modules.{name}.refresh")


def drain_corpus_paths(invalidations, encode_fn=None, deadline=None,
                       *, semantic_allowed: bool = True) -> dict:
    """Apply local filesystem invalidations through each cell's per-file writer.

    Events choose *when* to try a path; the writer revalidates membership and
    content. Periodic scanners remain the deletion and missed-event authority.

    `deadline` bounds the wall-clock this may spend. This phase runs first in the
    daemon's single serial tick, so an unbounded drain starves every phase behind
    it. Whatever does not fit comes back in stats['deferred'] for the caller to
    re-queue: work is parked, never dropped.
    """
    from collections import defaultdict
    from flex.registry import (
        list_cells, mark_refresh_committed, mark_refresh_failed,
        mark_refresh_started,
    )

    by_name = defaultdict(list)
    inv_by_key = {}
    for inv in invalidations:
        path = Path(inv.source_path)
        by_name[inv.cell_name].append(path)
        inv_by_key[(inv.cell_name, str(path))] = inv
    cells = {c['name']: c for c in list_cells()}
    stats = {'indexed': 0, 'skipped': 0, 'failed': 0,
             'deferred': [], 'failed_events': []}

    def _defer(cell_name, paths):
        for path in paths:
            inv = inv_by_key.get((cell_name, str(path)))
            if inv is not None:
                stats['deferred'].append(inv)

    # ORDER IS THE CONTRACT: embed-OFF cells first.
    #
    # This loop is bounded, and a bounded loop in arbitrary order just relocates
    # the starvation: a docpac cell embeds INLINE per file, so one such cell
    # cell is reached, and dict insertion order decides who eats. Filesystem
    # cells are pure FTS + structure here — they never needed a vector, and
    # must not queue behind semantic compute to become fresh. They are cheap, so
    # serving them first costs the embed-on cells only milliseconds.
    _STRUCTURAL_FIRST = {
        'codex': -1, 'goose': -1, 'pi': -1,
        'filesystem': 0,
    }

    def _drain_order(item):
        name, _ = item
        cell_type = (cells.get(name) or {}).get('cell_type')
        # Re-queued work keeps its original observed_at. Use that age inside
        # each cost lane so a repeatedly busy alphabetic prefix cannot consume
        # every bounded tick while an older semantic consumer waits forever.
        oldest = min(
            (getattr(inv_by_key.get((name, str(path))), 'observed_at', float('inf'))
             for path in item[1]),
            default=float('inf'),
        )
        return (_STRUCTURAL_FIRST.get(cell_type, 1), oldest, name)

    for name, paths in sorted(by_name.items(), key=_drain_order):
        if deadline is not None and time.time() >= deadline:
            _defer(name, paths)
            continue
        cell = cells.get(name)
        if not cell or not cell.get('active', 1):
            stats['skipped'] += len(paths)
            continue
        cell_type = cell.get('cell_type')
        if cell_type not in ('filesystem', 'docpac', 'markdown', 'obsidian', 'codex', 'goose', 'pi'):
            stats['skipped'] += len(paths)
            continue
        # These per-file writers can embed inline.  Keep their event freshness
        # queued behind the same semantic admission as the periodic corpus
        # drain, while filesystem structural work remains live.
        if not semantic_allowed and cell_type in {
            'docpac', 'markdown', 'obsidian',
        }:
            _defer(name, paths)
            continue
        # Event work and full reconciliation share one registry lifecycle row.
        # Preserve an existing periodic-scan debt: a cheap/no-op event must not
        # publish `ok` and erase hundreds of files the reconciler has not tried.
        reconciliation_owed = bool(cell.get('reconciliation_required'))
        reconciliation_pending = int(cell.get('refresh_pending') or 0)
        mark_refresh_started(
            name, pending=max(len(paths), reconciliation_pending),
        )
        conn = sqlite3.connect(cell['path'], timeout=30)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        changed = 0
        deferred_paths: list = []
        try:
            if cell_type == 'filesystem':
                from flex.modules.fs.compile.worker import (
                    _is_structural_profile, _json_meta, drain_paths, _state_signature,
                )
                root = Path(cell.get('watch_path') or cell.get('corpus_path')).resolve()
                if _is_structural_profile(conn):
                    # The selection recipe, not a watcher payload, owns
                    # multi-root deletion truth.  Reconcile the complete union
                    # so events from any declared root remain immediately live.
                    from flex.modules.fs.compile.structural import reconcile_structural_cell
                    event_stats = reconcile_structural_cell(
                        conn, exclude=_json_meta(conn, "exclude", []),
                    )
                else:
                    kinds_value = _json_meta(conn, "file_kinds", None)
                    file_kinds = tuple(kinds_value) if isinstance(kinds_value, list) else None
                    event_stats = drain_paths(
                        conn, root, paths, embed_fn=None, file_kinds=file_kinds,
                    )
                changed += event_stats['indexed'] + event_stats['empty'] + event_stats['deleted']
                stats['skipped'] += event_stats['skipped'] + event_stats['unchanged']
            elif cell_type == 'codex':
                from flex.modules.codex.compile.worker import (
                    CodexSessionCollision, sync_rollout_path,
                )
                from flex.modules.codex.sources import resolve_sources
                sources = [source for source in resolve_sources(conn) if source.usable]
                for path in _bounded_paths(paths, deadline, deferred_paths):
                    resolved = path.resolve()
                    source = next((s for s in sources
                                   if resolved.is_relative_to(s.sessions_dir.resolve())), None)
                    if (source is None or not resolved.name.startswith('rollout-')
                            or resolved.suffix != '.jsonl'):
                        stats['skipped'] += 1; continue
                    try:
                        changed += sync_rollout_path(
                            conn, resolved, state_db=source.state_db,
                            source_meta={
                                'source_kind': source.source_kind,
                                'codex_home': str(source.codex_home),
                                'sessions_dir': str(source.sessions_dir),
                                'state_db': str(source.state_db),
                                'rollout_path': str(resolved),
                            },
                        )
                    except CodexSessionCollision as exc:
                        print(f"[codex] skipped {resolved}: {exc}", file=sys.stderr)
                        stats['skipped'] += 1
                # Event publication ends at the structural commit. Embeddings
                # are represented by NULL debt and converge in the separately
                # admitted semantic sweep; never make the watcher wait here.
            elif cell_type == 'goose':
                sync_source_path = _source_module('goose').sync_source_path
                for path in _bounded_paths(paths, deadline, deferred_paths):
                    changed += sync_source_path(conn, path)
                # Like Codex and Claude Code, Goose event publication ends at
                # the structural commit. Its refresh lane sees NULL-vector debt
                # independently of source drift and converges semantics later.
            elif cell_type == 'pi':
                sync_source_path = _source_module('pi').sync_source_path
                for path in _bounded_paths(paths, deadline, deferred_paths):
                    changed += sync_source_path(conn, path)
            elif cell_type == 'docpac':
                from flex.modules.docpac.compile.worker import (
                    _ensure_docpac_views, cell_is_no_embed, index_file,
                )
                from flex.manage.install_presets import ensure_cell_presets
                root = Path(cell.get('corpus_path') or cell.get('watch_path')).resolve()
                _ensure_docpac_views(conn)
                ensure_cell_presets(conn, 'docpac', corpus_root=root)
                for path in _bounded_paths(paths, deadline, deferred_paths):
                    resolved = path.resolve()
                    if resolved.suffix.lower() != '.md' or not resolved.is_relative_to(root):
                        stats['skipped'] += 1; continue
                    if index_file(conn, str(resolved), encode_fn, corpus_root=root,
                                  no_embed=cell_is_no_embed(conn)):
                        changed += 1
                    else:
                        stats['skipped'] += 1
            else:
                from flex.modules.markdown.compile.walker import entry_for_path
                from flex.modules.markdown.compile.worker import _index_file
                root = Path(cell.get('watch_path') or cell.get('corpus_path')).resolve()
                for path in _bounded_paths(paths, deadline, deferred_paths):
                    entry = entry_for_path(root, path)
                    if entry is None:
                        stats['skipped'] += 1; continue
                    if _index_file(conn, entry, embed_fn=encode_fn):
                        changed += 1
                    else:
                        stats['skipped'] += 1
            if changed:
                if cell_type in ('markdown', 'obsidian'):
                    from flex.compile.embed import embed_new
                    embed_new(conn)
                conn.commit()
                stats['indexed'] += changed
            # Attest only to what was actually written. A deferred path is still
            # dirty; folding it into the signature would claim work we skipped.
            _deferred_keys = {str(p) for p in deferred_paths}
            _done = [p for p in paths if str(p) not in _deferred_keys]
            if cell_type == 'filesystem':
                # Reconciliation attests the complete durable filesystem state;
                # event delivery must publish the same receipt or every page
                # event makes the registry oscillate against the next scan.
                source_signature, source_high_water = _state_signature(conn)
            elif cell_type == 'goose':
                row = conn.execute(
                    "SELECT value FROM _meta WHERE key='goose_source_signature'"
                ).fetchone()
                source_signature = row[0] if row else None
                source_high_water = source_signature
            else:
                signature = hashlib.sha256()
                high_water = 0
                for path in sorted(_done, key=lambda p: str(p)):
                    try:
                        resolved = path.resolve()
                        stat = resolved.stat()
                        signature.update(str(resolved).encode())
                        signature.update(resolved.read_bytes())
                        high_water = max(high_water, stat.st_mtime_ns)
                    except OSError:
                        continue
                source_signature = (
                    f"sha256:{signature.hexdigest()}" if high_water else None
                )
                source_high_water = str(high_water) if high_water else None
            _defer(name, deferred_paths)
            if reconciliation_owed:
                mark_refresh_started(
                    name,
                    pending=max(1, reconciliation_pending, len(deferred_paths)),
                    reconciliation_required=True,
                )
            elif deferred_paths:
                # Re-queued event work is still dirty. Publish only after the
                # final deferred path lands; an intermediate slice is not fresh.
                mark_refresh_started(name, pending=len(deferred_paths))
            else:
                mark_refresh_committed(
                    name,
                    source_signature=source_signature,
                    source_high_water=source_high_water,
                )
        except Exception as exc:
            conn.rollback()
            stats['failed'] += len(paths)
            stats['failed_events'].extend(
                inv_by_key[(name, str(path))]
                for path in paths if (name, str(path)) in inv_by_key
            )
            mark_refresh_failed(name, str(exc), pending=len(paths))
            print(f"[engine] event drain {name}: {exc}", file=sys.stderr)
        finally:
            conn.close()
    if stats['deferred']:
        print(f"[engine] event drain: budget hit — {len(stats['deferred'])} "
              f"path(s) re-queued for next tick", file=sys.stderr)
    return stats


