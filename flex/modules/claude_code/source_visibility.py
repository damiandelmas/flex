"""Config-driven source visibility for coding-agent cells.

Raw tables remain the recovery surface. This sidecar marks source-level
visibility for ordinary views and retrieval primitives.
"""

from __future__ import annotations

import hashlib
import json
import os
import posixpath
import sqlite3
import time
from pathlib import Path
from typing import Iterable

from flex.retrieve.store_sql import HIDDEN_ROWS, Store

VISIBILITY_TABLE = "_coding_agent_source_visibility"


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def _has_column(conn: sqlite3.Connection, table: str, column: str) -> bool:
    if not _has_table(conn, table):
        return False
    # Avoid PRAGMA table_info: the MCP materialization authorizer deliberately
    # blocks broad PRAGMAs. LIMIT 0 exposes the schema without reading rows.
    cursor = conn.execute(f"SELECT * FROM [{table}] LIMIT 0")
    return any(item[0] == column for item in (cursor.description or ()))


def normalize_session_root(value: object) -> str | None:
    """Normalize a configured local source/session root without resolving it."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if "://" in text or text.startswith(("codex:", "claude_code:", "goose:")):
        return None
    text = os.path.expanduser(text)
    if not os.path.isabs(text):
        text = os.path.abspath(text)
    return posixpath.normpath(Path(text).as_posix())


def excluded_session_roots(conn: sqlite3.Connection) -> list[str]:
    """The folders whose sessions are hidden in this database: the setting's list
    for all of flex and this database's own."""
    from flex import settings
    roots = (normalize_session_root(item) for item in settings.get("exclude_session_roots", settings.database_of(conn)))
    return list(dict.fromkeys(root for root in roots if root))


def _generation(roots: Iterable[str]) -> int:
    payload = json.dumps(list(roots), separators=(",", ":"), sort_keys=True)
    # Keep inside signed sqlite INTEGER range.
    return int(hashlib.sha256(payload.encode("utf-8")).hexdigest()[:15], 16)


def ensure_source_visibility_schema(conn: sqlite3.Connection) -> None:
    # Individual execute calls are savepoint-safe. executescript() performs an
    # implicit COMMIT and would destroy Codex's active-append publication fence.
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {VISIBILITY_TABLE} (
            source_id TEXT PRIMARY KEY,
            visible INTEGER NOT NULL DEFAULT 1,
            reason TEXT,
            basis TEXT NOT NULL,
            generation INTEGER NOT NULL DEFAULT 0,
            updated_at INTEGER NOT NULL DEFAULT (strftime('%s','now'))
        )
    """)
    conn.execute(f"""
        CREATE INDEX IF NOT EXISTS idx_ca_source_visibility_visible
            ON {VISIBILITY_TABLE}(visible)
    """)


def _shown(source: str) -> str:
    return f"EXISTS (SELECT 1 FROM {VISIBILITY_TABLE} WHERE source_id = {source} AND visible = 1)"


# Where nothing is hidden, a source without a row is not a hidden one; where something is, it is hidden until it has one.
_POLICY = f"EXISTS (SELECT 1 FROM {VISIBILITY_TABLE} WHERE visible = 0)"


def _keepers() -> dict[str, str]:
    """The triggers that keep _hidden_chunks: a chunk stands in it when a source of it is not shown.

    They are in the database, so they hold for every program that writes to it,
    a statement written by hand among them. An OR clause of the statement that
    fires a trigger would replace one in here, so a row is removed before it is
    put in.
    """
    def judge(ids: str) -> str:
        """Settle these chunks from the start."""
        return (f"DELETE FROM {HIDDEN_ROWS} WHERE id IN ({ids}); "
                f"INSERT INTO {HIDDEN_ROWS}(rid, id) SELECT c.rowid, c.id FROM _raw_chunks AS c WHERE c.id IN ({ids}) AND {_POLICY} "
                f"AND EXISTS (SELECT 1 FROM _edges_source AS e WHERE e.chunk_id = c.id AND NOT {_shown('e.source_id')});")

    def of(source: str) -> str:
        return f"SELECT chunk_id FROM _edges_source WHERE source_id = {source}"

    # The first source hidden, or the last one shown again, changes what a missing row means for all the others.
    # That reads every source, so it has triggers of its own, which fire at no other time.
    unnamed = f"SELECT e.chunk_id FROM _edges_source AS e WHERE e.source_id NOT IN (SELECT source_id FROM {VISIBILITY_TABLE})"
    first = f"NEW.visible = 0 AND NOT EXISTS (SELECT 1 FROM {VISIBILITY_TABLE} WHERE visible = 0 AND source_id <> NEW.source_id)"
    last = f"OLD.visible = 0 AND NOT {_POLICY}"
    hide = (f"DELETE FROM {HIDDEN_ROWS} WHERE id IN ({unnamed}); "
            f"INSERT INTO {HIDDEN_ROWS}(rid, id) SELECT c.rowid, c.id FROM _raw_chunks AS c WHERE c.id IN ({unnamed});")

    # Nearly every new row belongs to a shown source, and costs one look at its row.
    new_edge = f"{_POLICY} AND NOT {_shown('NEW.source_id')}"
    held = lambda row: f"EXISTS (SELECT 1 FROM {HIDDEN_ROWS} WHERE id = {row}.chunk_id)"
    return {
        "hidden_by_edge_insert": f"AFTER INSERT ON _edges_source WHEN {new_edge} BEGIN {judge('NEW.chunk_id')} END",
        "hidden_by_edge_update": f"AFTER UPDATE OF chunk_id, source_id ON _edges_source BEGIN {judge('OLD.chunk_id, NEW.chunk_id')} END",
        "hidden_by_edge_delete": f"AFTER DELETE ON _edges_source WHEN {held('OLD')} BEGIN {judge('OLD.chunk_id')} END",
        # A row put in the place of another can come without a word that the old one went.
        "hidden_by_chunk_insert": f"AFTER INSERT ON _raw_chunks WHEN {_POLICY} AND EXISTS (SELECT 1 FROM _edges_source AS e "
                                  f"WHERE e.chunk_id = NEW.id AND NOT {_shown('e.source_id')}) BEGIN {judge('NEW.id')} END",
        "hidden_by_chunk_update": f"AFTER UPDATE OF id ON _raw_chunks BEGIN {judge('OLD.id, NEW.id')} END",
        "hidden_by_chunk_delete": f"AFTER DELETE ON _raw_chunks BEGIN DELETE FROM {HIDDEN_ROWS} WHERE id = OLD.id; END",
        "hidden_by_source_insert": f"AFTER INSERT ON {VISIBILITY_TABLE} BEGIN {judge(of('NEW.source_id'))} END",
        # One put in the place of the last hidden source.
        "hidden_by_last_insert": f"AFTER INSERT ON {VISIBILITY_TABLE} WHEN NOT {_POLICY} BEGIN DELETE FROM {HIDDEN_ROWS}; END",
        "hidden_by_source_update": f"AFTER UPDATE OF source_id, visible ON {VISIBILITY_TABLE} "
                                   "WHEN OLD.visible IS NOT NEW.visible OR OLD.source_id IS NOT NEW.source_id "
                                   f"BEGIN {judge(of('OLD.source_id'))} {judge(of('NEW.source_id'))} END",
        "hidden_by_source_delete": f"AFTER DELETE ON {VISIBILITY_TABLE} BEGIN {judge(of('OLD.source_id'))} END",
        "hidden_by_first_insert": f"AFTER INSERT ON {VISIBILITY_TABLE} WHEN {first} BEGIN {hide} END",
        "hidden_by_first_update": f"AFTER UPDATE OF source_id, visible ON {VISIBILITY_TABLE} WHEN {first} BEGIN {hide} END",
        "hidden_by_last_update": f"AFTER UPDATE OF source_id, visible ON {VISIBILITY_TABLE} WHEN {last} BEGIN DELETE FROM {HIDDEN_ROWS}; END",
        "hidden_by_last_delete": f"AFTER DELETE ON {VISIBILITY_TABLE} WHEN {last} BEGIN DELETE FROM {HIDDEN_ROWS}; END",
    }


def ensure_hidden_rows(conn: sqlite3.Connection) -> bool:
    """Keep the rows of hidden sources ready, so that a search need not find them first.

    The table, its triggers and its first content come in one transaction, so a
    reader that sees them all can rely on them. True when they were made now.
    """
    if not all(_has_table(conn, name) for name in (VISIBILITY_TABLE, "_edges_source", "_raw_chunks")):
        return False
    want = {name: f"CREATE TRIGGER {name} {body}" for name, body in _keepers().items()}

    def triggers():
        return dict(conn.execute("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name GLOB 'hidden_by_*'"))

    def right():
        # A database put back from a dump can number its rows anew.
        return _has_table(conn, HIDDEN_ROWS) and triggers() == want and conn.execute(
            f"SELECT 1 FROM {HIDDEN_ROWS} AS h WHERE h.rid IS NOT (SELECT c.rowid FROM _raw_chunks AS c WHERE c.id = h.id) LIMIT 1"
        ).fetchone() is None

    if right():
        return False
    owned = not conn.in_transaction
    conn.execute("BEGIN IMMEDIATE" if owned else "SAVEPOINT hidden_rows")
    try:
        if right():                     # another process made it while this one waited
            conn.execute("COMMIT" if owned else "RELEASE hidden_rows")
            return False
        for name in triggers():
            conn.execute(f"DROP TRIGGER {name}")
        conn.execute(f"DROP TABLE IF EXISTS {HIDDEN_ROWS}")
        conn.execute(f"CREATE TABLE {HIDDEN_ROWS} (rid INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE)")
        names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master")}
        conn.execute(f"INSERT INTO {HIDDEN_ROWS}(rid, id) SELECT c.rowid, c.id FROM _raw_chunks AS c "
                     f"WHERE c.id IN ({Store('', names, '_raw_chunks').hidden()})")
        for sql in want.values():
            conn.execute(sql)
        conn.execute("COMMIT" if owned else "RELEASE hidden_rows")
    except BaseException:
        conn.execute("ROLLBACK" if owned else "ROLLBACK TO hidden_rows")
        if not owned:
            conn.execute("RELEASE hidden_rows")
        raise
    return True


def _source_locators(
    conn: sqlite3.Connection, source_id: str | None = None
) -> dict[str, set[str]]:
    locators: dict[str, set[str]] = {}
    if not _has_table(conn, "_raw_sources"):
        return locators

    raw_cols = {row[1] for row in conn.execute("PRAGMA table_info(_raw_sources)")}
    select_cols = ["source_id"]
    for col in ("primary_cwd", "source", "source_path"):
        if col in raw_cols:
            select_cols.append(col)
    where = " WHERE source_id=?" if source_id is not None else ""
    params = (source_id,) if source_id is not None else ()
    for row in conn.execute(
        f"SELECT {', '.join(select_cols)} FROM _raw_sources{where}", params
    ).fetchall():
        sid = str(row[0])
        bucket = locators.setdefault(sid, set())
        for value in row[1:]:
            norm = normalize_session_root(value)
            if norm:
                bucket.add(norm)

    if _has_table(conn, "_types_codex_source"):
        cols = {
            row[1] for row in conn.execute("PRAGMA table_info(_types_codex_source)")
        }
        wanted = [c for c in ("rollout_path", "sessions_dir", "codex_home") if c in cols]
        if wanted and "session_id" in cols:
            sidecar_where = " WHERE session_id=?" if source_id is not None else ""
            for row in conn.execute(
                f"SELECT session_id, {', '.join(wanted)} FROM _types_codex_source"
                f"{sidecar_where}",
                params,
            ).fetchall():
                bucket = locators.setdefault(str(row[0]), set())
                for value in row[1:]:
                    norm = normalize_session_root(value)
                    if norm:
                        bucket.add(norm)

    if _has_table(conn, "_codex_source_state"):
        cols = {
            row[1] for row in conn.execute("PRAGMA table_info(_codex_source_state)")
        }
        if {"session_id", "source_path"} <= cols:
            state_where = " AND session_id=?" if source_id is not None else ""
            for sid, source_path in conn.execute(
                "SELECT session_id, source_path FROM _codex_source_state "
                f"WHERE session_id IS NOT NULL{state_where}",
                params,
            ).fetchall():
                norm = normalize_session_root(source_path)
                if norm:
                    locators.setdefault(str(sid), set()).add(norm)

    return locators


def _under_root(path: str, root: str) -> bool:
    return path == root or path.startswith(root.rstrip("/") + "/")


def refresh_source_visibility(conn: sqlite3.Connection) -> int:
    """Backfill/update visibility rows from the current config.

    Returns the number of source rows evaluated.
    """
    ensure_source_visibility_schema(conn)
    if not _has_table(conn, "_raw_sources"):
        return 0

    roots = excluded_session_roots(conn)
    generation = _generation(roots)
    now = int(time.time())
    locators = _source_locators(conn)
    source_ids = [str(row[0]) for row in conn.execute(
        "SELECT source_id FROM _raw_sources"
    ).fetchall()]

    rows = []
    for source_id in source_ids:
        matched_root = None
        for locator in sorted(locators.get(source_id, ())):
            matched_root = next((root for root in roots if _under_root(locator, root)), None)
            if matched_root:
                break
        if matched_root:
            rows.append((
                source_id,
                0,
                f"source path under excluded session root: {matched_root}",
                "config:excluded_session_roots",
                generation,
                now,
            ))
        else:
            rows.append((source_id, 1, None, "config:default_visible", generation, now))

    # Write only what changed, which is mostly nothing: this runs with every
    # install of the views, and new messages wait while every row is rewritten.
    held = {row[0]: tuple(row[1:]) for row in conn.execute(
        f"SELECT source_id, visible, reason, basis, generation FROM {VISIBILITY_TABLE}")}
    evaluated, rows = len(rows), [row for row in rows if held.get(row[0]) != row[1:5]]

    if rows:
        conn.executemany(
            f"""
            INSERT INTO {VISIBILITY_TABLE}
                (source_id, visible, reason, basis, generation, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_id) DO UPDATE SET
                visible=excluded.visible,
                reason=excluded.reason,
                basis=excluded.basis,
                generation=excluded.generation,
                updated_at=excluded.updated_at
            """,
            rows,
        )
    ensure_hidden_rows(conn)
    return evaluated


def refresh_source_visibility_for_source(
    conn: sqlite3.Connection, source_id: str
) -> bool:
    """Classify one newly inserted or updated source in the ingest transaction."""
    ensure_source_visibility_schema(conn)
    if not _has_table(conn, "_raw_sources"):
        return False
    if conn.execute(
        "SELECT 1 FROM _raw_sources WHERE source_id=?", (source_id,)
    ).fetchone() is None:
        conn.execute(
            f"DELETE FROM {VISIBILITY_TABLE} WHERE source_id=?", (source_id,)
        )
        return False

    roots = excluded_session_roots(conn)
    generation = _generation(roots)
    locators = _source_locators(conn, source_id).get(source_id, set())
    matched_root = next(
        (
            root
            for locator in sorted(locators)
            for root in roots
            if _under_root(locator, root)
        ),
        None,
    )
    visible = 0 if matched_root else 1
    reason = (
        f"source path under excluded session root: {matched_root}"
        if matched_root else None
    )
    basis = "config:excluded_session_roots" if matched_root else "config:default_visible"
    conn.execute(
        f"""
        INSERT INTO {VISIBILITY_TABLE}
            (source_id, visible, reason, basis, generation, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(source_id) DO UPDATE SET
            visible=excluded.visible,
            reason=excluded.reason,
            basis=excluded.basis,
            generation=excluded.generation,
            updated_at=excluded.updated_at
        """,
        (source_id, visible, reason, basis, generation, int(time.time())),
    )
    return True


def source_visibility_is_current(conn: sqlite3.Connection) -> bool:
    """Prove every current source has a row for the active root policy."""
    if not (_has_table(conn, VISIBILITY_TABLE) and _has_table(conn, "_raw_sources")):
        return False
    roots = excluded_session_roots(conn)
    generation = _generation(roots)
    missing_or_stale = conn.execute(
        f"""
        SELECT 1
        FROM _raw_sources src
        LEFT JOIN {VISIBILITY_TABLE} vis ON vis.source_id = src.source_id
        WHERE vis.source_id IS NULL OR vis.generation != ?
        LIMIT 1
        """,
        (generation,),
    ).fetchone()
    stale_extra = conn.execute(
        f"""
        SELECT 1
        FROM {VISIBILITY_TABLE} vis
        LEFT JOIN _raw_sources src ON src.source_id = vis.source_id
        WHERE src.source_id IS NULL
        LIMIT 1
        """
    ).fetchone()
    return missing_or_stale is None and stale_extra is None


def hidden_ids(conn: sqlite3.Connection, table: str = "_raw_chunks") -> set[str] | None:
    """Return the comparatively small hidden-id set, or None if policy is absent."""
    if not (_has_table(conn, VISIBILITY_TABLE) and _has_table(conn, table)):
        return None
    if not source_visibility_is_current(conn):
        try:
            refresh_source_visibility(conn)
        except sqlite3.Error:
            # An immutable/read-only reader may not repair stale policy. Do not
            # discard an already-populated mask merely because refresh is barred.
            if not _has_table(conn, VISIBILITY_TABLE):
                return None
    # Where nothing is hidden the table may not be kept, and a source without a row is not a hidden one.
    if conn.execute(f"SELECT 1 FROM {VISIBILITY_TABLE} WHERE visible = 0 LIMIT 1").fetchone() is None:
        return set()
    if table == "_raw_sources":
        return {
            str(row[0])
            for row in conn.execute(
                f"""
                SELECT src.source_id
                FROM _raw_sources src
                LEFT JOIN {VISIBILITY_TABLE} vis ON vis.source_id=src.source_id
                WHERE COALESCE(vis.visible, 0)=0
                """
            ).fetchall()
        }
    if not _has_table(conn, "_edges_source"):
        return None
    id_col = "id" if _has_column(conn, table, "id") else "chunk_id"
    return {
        str(row[0])
        for row in conn.execute(
            f"""
            SELECT DISTINCT t.[{id_col}]
            FROM [{table}] t
            LEFT JOIN _edges_source es ON es.chunk_id = t.[{id_col}]
            LEFT JOIN {VISIBILITY_TABLE} vis ON vis.source_id = es.source_id
            WHERE es.chunk_id IS NOT NULL AND COALESCE(vis.visible, 0) = 0
            """
        ).fetchall()
    }


def visible_chunk_ids(conn: sqlite3.Connection, table: str = "_raw_chunks") -> set[str] | None:
    """Compatibility helper for bounded callers; retrieval uses hidden_ids()."""
    hidden = hidden_ids(conn, table)
    if hidden is None:
        return None
    id_col = "source_id" if table == "_raw_sources" else (
        "id" if _has_column(conn, table, "id") else "chunk_id"
    )
    return {
        str(row[0]) for row in conn.execute(f"SELECT [{id_col}] FROM [{table}]").fetchall()
    } - hidden
