"""Public install-time enrichment pipeline for coding-agent cells.

Runs the CC enrichment sequence — warmup classification, source pooling,
source/file/delegation graphs, fingerprints, repo attribution, community
labels — plus preset + view installation. Exposed here (not hidden in
install.py) so other coding-agent modules can reuse the pipeline in place.

`claude_code/install.py::_run_enrichment_quiet` is a back-compat shim that
forwards here.
"""

from __future__ import annotations

import contextlib
import io
import sqlite3


def _has_rollup(conn: sqlite3.Connection) -> bool:
    try:
        return conn.execute("SELECT 1 FROM _enrich_chunk_rollup LIMIT 1").fetchone() is not None
    except sqlite3.OperationalError:
        return False


def run_enrichment(
    conn: sqlite3.Connection,
    *,
    cell_type: str = "claude-code",
    skip_delegation: bool = False,
    progress_cb=None,
) -> tuple[int, list[str]]:
    """Run the CC enrichment pipeline on a coding-agent cell.

    Args:
        conn: open cell connection (CC canonical schema).
        cell_type: which module's presets to install.
            Defaults to 'claude-code'. Other coding-agent modules pass their
            own cell_type.
        skip_delegation: omit `rebuild_delegation_graph`.
        progress_cb: optional callable(step_name: str).

    Returns (n_communities, failed_step_names).
    """
    try:
        from flex.modules.claude_code.manage.rebuild_all import (
            rebuild_warmup_types, reembed_sources, rebuild_source_graph,
            rebuild_community_labels, rebuild_file_graph, rebuild_delegation_graph,
            rebuild_chunk_rollup,
        )
        from flex.modules.claude_code.manage.enrich_summary import run as run_fingerprints
        from flex.modules.claude_code.manage.enrich_soma_repos import run as _register_soma_repos
        from flex.modules.claude_code.manage.enrich_repo_project import run as run_repo_project
        from flex.views import regenerate_views, install_views
    except ImportError:
        return 0, []

    steps: list[tuple[str, callable]] = [
        ("warmup types",     lambda: rebuild_warmup_types(conn)),
        ("source pooling",   lambda: reembed_sources(conn)),
        ("source graph",     lambda: rebuild_source_graph(conn)),
    ]
    if not skip_delegation:
        steps.append(("delegation graph", lambda: rebuild_delegation_graph(conn)))
    # What readers use comes first: the job has a time limit, and on a busy day
    # the later steps may be cut off.
    steps.append(("repo attribution", lambda: run_repo_project(conn)))
    steps.append(("file graph",       lambda: rebuild_file_graph(conn)))
    # The Claude Code loader keeps each row's rollup as it stores it. Rewriting
    # every row holds the write lock for minutes on a large database, and new
    # messages wait; so it is built here only where there is none yet.
    if cell_type != "claude-code" or not _has_rollup(conn):
        steps.append(("chunk rollup", lambda: rebuild_chunk_rollup(conn)))
    # Fingerprints last: a backlog of them can use up the job's time.
    steps.extend([
        ("repo registry",    lambda: _register_soma_repos(conn)),
        ("community labels", lambda: rebuild_community_labels(conn)),
        ("fingerprints",     lambda: run_fingerprints(conn)),
    ])

    # A database can declare that it keeps no session graph and no fingerprints,
    # as it can declare that it has no vectors: on a large one the graph reads
    # every vector.
    from flex.core import get_meta
    if get_meta(conn, "graph") in {"false", "0"}:
        steps = [s for s in steps if s[0] not in ("source pooling", "source graph", "community labels", "fingerprints")]

    failures: list[str] = []
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
        for step, fn in steps:
            if progress_cb:
                progress_cb(step)
            try:
                fn()
                # A step may end on a log row of its own. Left open, it would
                # hold the write lock through all the next step works out.
                conn.commit()
            except Exception:
                conn.rollback()
                failures.append(step)

        if progress_cb:
            progress_cb("preset contract")
        try:
            from flex.manage.install_presets import ensure_cell_presets
            ensure_cell_presets(conn, cell_type)
        except Exception:
            failures.append("preset contract")

        if progress_cb:
            progress_cb("views")
        try:
            from flex.cli import _find_view_dirs
            # Stock lives under CC; compatible coding-agent modules reuse it.
            view_dirs = _find_view_dirs("claude_code", cell_type)
            if not view_dirs:
                view_dirs = _find_view_dirs("claude_code", "claude-code")
            for view_dir in view_dirs:
                install_views(conn, view_dir)
            regenerate_views(conn)
            conn.commit()
            # The views over Claude Code's own records, when a file has changed;
            # a database that does not keep those records gets none.
            from flex.modules.claude_code.compile.worker import install_native_views
            install_native_views(conn, force=True)
        except Exception:
            failures.append("views")

    try:
        row = conn.execute(
            "SELECT COUNT(DISTINCT community_id) FROM _enrich_source_graph"
            " WHERE community_id IS NOT NULL"
        ).fetchone()
        return (row[0] if row else 0), failures
    except Exception:
        return 0, failures
