"""The serving store: one table of unit-length serving vectors per source.

The store (registered as `v256`) is what every similarity statement scores,
on the engine and in flexSQL alike. Per source table `t`:

    t(id, v)               unit-length vector at the source's vec:serve_dim
    t_ids(n, id, rid, ts)  a dense number per row, the source rowid and timestamp beside it
    t_i8(n, q)             int8 code of 2v, written in key order (fast exact search)
    t_win(id, w, v)        one unit vector per window, for chunks embedded in windows

`build` writes a table from scratch. `apply` brings it up to date from the
source's change log (`_vector_changes`, keyed by source rowid), which records
inserts, rewrites, renames and deletes; when the log cannot vouch for the span
since the table's generation, or the embedding contract changed, it builds.
Every write for one source commits in one transaction, so a reader never sees
vectors, codes and windows from different moments.
"""

from __future__ import annotations

import os
import re
import sqlite3
import time

from flex.retrieve import sqlvec
from flex.retrieve.vector_generation import change_log_relation

RELATION = "_raw_chunks"
_NAME = re.compile(r"^[a-z_][a-z0-9_]*$")


def table_name(name: str) -> str:
    table = name.replace("-", "_")
    if not _NAME.match(table):
        raise ValueError(f"serving table name must be lower-case letters, digits and underscores: {name}")
    return table


def _open(store_path: str, source_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(store_path, timeout=60, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=60000")
    sqlvec.load(conn)
    conn.execute("ATTACH DATABASE ? AS src", ("file:" + os.path.abspath(source_path) + "?mode=ro",))
    return conn


def _meta(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM main._meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else None


def _set(conn: sqlite3.Connection, key: str, value) -> None:
    conn.execute("INSERT OR REPLACE INTO main._meta VALUES(?, ?)", (key, str(value)))


def _contract(conn: sqlite3.Connection) -> tuple[str, int]:
    rows = dict(conn.execute("SELECT key, value FROM src._meta WHERE key IN ('vec:model','vec:serve_dim')"))
    width = str(rows.get("vec:serve_dim") or "")
    if not width.isdigit() or int(width) <= 0:
        raise RuntimeError(f"source declares no usable vec:serve_dim (got {width!r}); refusing to assume a width")
    return f"{rows.get('vec:model') or ''}/{width}", int(width)


def _source_generation(conn: sqlite3.Connection, relation: str) -> int | None:
    try:
        row = conn.execute("SELECT generation FROM src._vector_generations WHERE relation=?", (relation,)).fetchone()
    except sqlite3.DatabaseError:
        return None
    return int(row[0]) if row else None


def _schema(conn: sqlite3.Connection, t: str) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS main._meta(key TEXT PRIMARY KEY, value TEXT)")
    conn.execute(f"CREATE TABLE IF NOT EXISTS main.{t}(id TEXT PRIMARY KEY, v BLOB NOT NULL)")
    conn.execute(f"CREATE TABLE IF NOT EXISTS main.{t}_ids(n INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE)")
    conn.execute(f"CREATE TABLE IF NOT EXISTS main.{t}_i8(n INTEGER PRIMARY KEY, q BLOB NOT NULL)")
    conn.execute(f"CREATE TABLE IF NOT EXISTS main.{t}_win(id TEXT NOT NULL, w INTEGER NOT NULL, v BLOB NOT NULL, "
                 "PRIMARY KEY (id, w)) WITHOUT ROWID")
    columns = {row[1] for row in conn.execute(f"PRAGMA main.table_info({t}_ids)")}
    if "rid" not in columns:
        conn.execute(f"ALTER TABLE main.{t}_ids ADD COLUMN rid INTEGER")
    if "ts" not in columns:
        conn.execute(f"ALTER TABLE main.{t}_ids ADD COLUMN ts INTEGER")
    conn.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS main.{t}_ids_rid ON {t}_ids(rid)")


def _has_windows(conn: sqlite3.Connection) -> bool:
    return conn.execute("SELECT 1 FROM src.sqlite_schema WHERE name='_raw_chunk_windows'").fetchone() is not None


def _write_rows(conn: sqlite3.Connection, t: str, width: int, where: str) -> int:
    """Insert the current embedded rows of the source selected by where (on alias c)."""
    before = conn.execute(f"SELECT coalesce(max(n), 0) FROM main.{t}_ids").fetchone()[0]
    wide = f"c.embedding IS NOT NULL AND length(c.embedding) >= {4 * width}"
    conn.execute(f"INSERT INTO main.{t}(id, v) SELECT c.id, vec_normalize(vec_slice(c.embedding, 0, {width})) "
                 f"FROM src.{RELATION} AS c WHERE {wide} AND ({where}) ORDER BY c.rowid")
    conn.execute(f"INSERT INTO main.{t}_ids(id, rid, ts) SELECT c.id, c.rowid, c.timestamp FROM src.{RELATION} AS c "
                 f"WHERE {wide} AND ({where}) ORDER BY c.rowid")
    conn.execute(f"CREATE TEMP TABLE fresh AS SELECT m.n AS n, vec_quantize_int8(vec_add(x.v, x.v), 'unit') AS q "
                 f"FROM main.{t}_ids AS m JOIN main.{t} AS x ON x.id = m.id WHERE m.n > ?", (before,))
    clipped = conn.execute("SELECT count(*) FROM temp.fresh WHERE instr(q, x'7f') > 0 OR instr(q, x'80') > 0").fetchone()[0]
    if clipped:
        raise RuntimeError(f"{clipped} code(s) reached the clamp bytes; a component is at 0.5 or more")
    conn.execute(f"INSERT INTO main.{t}_i8(n, q) SELECT n, q FROM temp.fresh ORDER BY n")
    added = conn.execute("SELECT count(*) FROM temp.fresh").fetchone()[0]
    conn.execute("DROP TABLE temp.fresh")
    if _has_windows(conn):
        conn.execute(f"INSERT INTO main.{t}_win(id, w, v) SELECT w.chunk_id, w.window_index, "
                     f"vec_normalize(vec_slice(w.embedding, 0, {width})) FROM src._raw_chunk_windows AS w "
                     f"JOIN src.{RELATION} AS c ON c.id = w.chunk_id "
                     f"WHERE {wide} AND length(w.embedding) >= {4 * width} AND ({where})")
    return added


def build(store_path: str, source_path: str, name: str) -> dict:
    """Write one source's table from scratch."""
    t = table_name(name)
    conn = _open(store_path, source_path)
    try:
        started = time.monotonic()
        generation = _source_generation(conn, RELATION) or 0
        contract, width = _contract(conn)
        conn.execute("BEGIN IMMEDIATE")
        _schema(conn, t)
        for suffix in ("", "_ids", "_i8", "_win"):
            conn.execute(f"DELETE FROM main.{t}{suffix}")
        rows = _write_rows(conn, t, width, "1")
        _set(conn, f"{t}:contract", contract)
        _set(conn, f"{t}_i8:contract", contract + "/i8x2")
        _set(conn, f"{t}:source", os.path.abspath(source_path))
        _set(conn, f"{t}:generation", generation)
        _set(conn, f"{t}:refreshed_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()))
        _set(conn, f"{t}:excluded_width", conn.execute(
            f"SELECT count(*) FROM src.{RELATION} WHERE embedding IS NOT NULL AND length(embedding) < {4 * width}").fetchone()[0])
        conn.execute("COMMIT")
        return {"table": t, "mode": "build", "rows": rows, "generation": generation,
                "seconds": round(time.monotonic() - started, 2)}
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def apply(store_path: str, source_path: str, name: str) -> dict:
    """Bring one source's table up to date from the change log, or build it."""
    t = table_name(name)
    conn = _open(store_path, source_path)
    try:
        started = time.monotonic()
        has_table = conn.execute("SELECT 1 FROM main.sqlite_schema WHERE name=?", (f"{t}_ids",)).fetchone()
        seen = _meta(conn, f"{t}:generation") if has_table else None
        contract, width = _contract(conn)
        start = _source_generation(conn, change_log_relation(RELATION))
        id_columns = {r[1] for r in conn.execute(f"PRAGMA main.table_info({t}_ids)")} if has_table else set()
        rid_ready = bool(has_table) and {"rid", "ts"} <= id_columns and conn.execute(
            f"SELECT count(*) FROM main.{t}_ids WHERE rid IS NULL").fetchone()[0] == 0
        generation = _source_generation(conn, RELATION) or 0
        current = (seen is not None and _meta(conn, f"{t}:contract") == contract and rid_ready)
        if current and int(seen) == generation:
            # Nothing has been embedded, rewritten or deleted since the table was written.
            conn.execute("BEGIN IMMEDIATE")
            _set(conn, f"{t}:checked_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()))
            conn.execute("COMMIT")
            return {"table": t, "mode": "apply", "changed": 0, "generation": generation,
                    "seconds": round(time.monotonic() - started, 2)}
        if not current or start is None or int(seen) + 1 < start:
            conn.close()
            return build(store_path, source_path, name)
        seen = int(seen)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("CREATE TEMP TABLE changed(rid INTEGER PRIMARY KEY)")
        conn.execute("INSERT INTO temp.changed SELECT rid FROM src._vector_changes WHERE relation=? AND generation>?",
                     (RELATION, seen))
        count = conn.execute("SELECT count(*) FROM temp.changed").fetchone()[0]
        if count:
            # Out: every store row keyed to a changed rowid, and any row holding an id a
            # changed rowid now carries (an id moved between rows).
            conn.execute(f"CREATE TEMP TABLE gone AS SELECT n, id FROM main.{t}_ids WHERE rid IN (SELECT rid FROM temp.changed) "
                         f"UNION SELECT m.n, m.id FROM main.{t}_ids AS m JOIN src.{RELATION} AS c ON c.id = m.id "
                         f"WHERE c.rowid IN (SELECT rid FROM temp.changed)")
            for suffix, key in (("", "id"), ("_win", "id"), ("_i8", "n"), ("_ids", "n")):
                conn.execute(f"DELETE FROM main.{t}{suffix} WHERE {key} IN (SELECT {key} FROM temp.gone)")
            conn.execute("DROP TABLE temp.gone")
            # In: the current embedded state of each changed rowid.
            _write_rows(conn, t, width, "c.rowid IN (SELECT rid FROM temp.changed)")
        conn.execute("DROP TABLE temp.changed")
        _set(conn, f"{t}:generation", generation)
        _set(conn, f"{t}:checked_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()))
        if count:
            _set(conn, f"{t}:refreshed_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()))
        conn.execute("COMMIT")
        return {"table": t, "mode": "apply", "changed": count, "generation": generation,
                "seconds": round(time.monotonic() - started, 2)}
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        try:
            conn.close()
        except sqlite3.ProgrammingError:
            pass
