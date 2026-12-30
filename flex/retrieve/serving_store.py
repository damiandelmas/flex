"""The serving store: one table of unit-length serving vectors per source.

The store (registered as `v256`) is what every similarity statement scores,
on the engine and in flexSQL alike. Per source table `t`:

    t(id, v)               unit-length vector at the source's vec:serve_dim
    t_ids(n, id, rid, ts)  a dense number per row, the source rowid and timestamp beside it
    t_i8(n, q)             int8 code of 2v, written in key order (fast exact search)
    (_meta  t:max_e        the largest quantization error of any code in t, rounded up)
    t_win(id, w, v)        one unit vector per window, for chunks embedded in windows

`build` writes a table from scratch. `apply` brings it up to date from the
source's change log (`_vector_changes`, keyed by source rowid), which records
inserts, rewrites, renames and deletes; when the log cannot vouch for the span
since the table's generation, or the embedding contract changed, it builds.
Every write for one source commits in one transaction, so a reader never sees
vectors, codes and windows from different moments.

The same tables can live inside the source database itself (`inside=True`): table
`_srv` and its `_srv_ids`, `_srv_i8` and `_srv_win`, with their generation and
contract in `_srv_meta`. Nothing else changes: the same rows, written by the same
code from the same change log, in the database that holds the text.
"""

from __future__ import annotations

import math
import os
import re
import sqlite3
import time
from array import array

from flex.retrieve import sqlvec
from flex.retrieve.vector_generation import change_log_relation

RELATION = "_raw_chunks"
INSIDE_TABLE = "_srv"
INSIDE_META = "_srv_meta"
_NAME = re.compile(r"^[a-z_][a-z0-9_]*$")


def table_name(name: str) -> str:
    table = name.replace("-", "_")
    if not _NAME.match(table):
        raise ValueError(f"serving table name must be lower-case letters, digits and underscores: {name}")
    return table


def quantization_error(v: bytes, q: bytes) -> float:
    """The length of a stored row's quantization error, rounded up.

    The code q of the unit vector v stands for the vector (c + 0.5) / 255 per component c; this
    is the distance from v to it. For two rows x and y with code distance d8 = |cx - cy| / 255 and
    true distance d, the triangle inequality gives |d - d8| <= e_x + e_y, for whatever offset the
    codes are read with (it cancels in cx - cy), so a search may leave out a row whose
    d8 - e_x - e_q exceeds the k-th distance. Each component is off by under 1/255, so
    e <= 16/255 at 256 dimensions. The factor and the constant cover float32 arithmetic and the
    float32 scale step of vec_quantize_int8, so the stored value is never too small.
    """
    vec = array("f")
    vec.frombytes(v)
    codes = memoryview(q).cast("b")
    total = math.fsum((a - (c + 0.5) / 255.0) ** 2 for a, c in zip(vec, codes))
    return math.sqrt(total) * 1.00001 + 0.000002


def _where(inside: bool) -> tuple[str, str]:
    """(the schema holding the source tables, the table holding the store's meta keys)."""
    return ("main", f"main.{INSIDE_META}") if inside else ("src", "main._meta")


def _open(store_path: str, source_path: str, inside: bool = False) -> sqlite3.Connection:
    if inside and os.path.abspath(store_path) != os.path.abspath(source_path):
        raise ValueError("an in-database store is written into the source database itself")
    conn = sqlite3.connect(store_path, timeout=60, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=60000")
    sqlvec.load(conn)
    conn.create_function("qerr", 2, quantization_error, deterministic=True)
    if not inside:
        conn.execute("ATTACH DATABASE ? AS src", ("file:" + os.path.abspath(source_path) + "?mode=ro",))
    return conn


def _meta(conn: sqlite3.Connection, key: str, M: str = "main._meta") -> str | None:
    row = conn.execute(f"SELECT value FROM {M} WHERE key=?", (key,)).fetchone()
    return row[0] if row else None


def _set(conn: sqlite3.Connection, key: str, value, M: str = "main._meta") -> None:
    conn.execute(f"INSERT OR REPLACE INTO {M} VALUES(?, ?)", (key, str(value)))


def _contract(conn: sqlite3.Connection, S: str = "src") -> tuple[str, int]:
    rows = dict(conn.execute(f"SELECT key, value FROM {S}._meta WHERE key IN ('vec:model','vec:serve_dim')"))
    width = str(rows.get("vec:serve_dim") or "")
    if not width.isdigit() or int(width) <= 0:
        raise RuntimeError(f"source declares no usable vec:serve_dim (got {width!r}); refusing to assume a width")
    return f"{rows.get('vec:model') or ''}/{width}", int(width)


def _source_generation(conn: sqlite3.Connection, relation: str, S: str = "src") -> int | None:
    try:
        row = conn.execute(f"SELECT generation FROM {S}._vector_generations WHERE relation=?", (relation,)).fetchone()
    except sqlite3.DatabaseError:
        return None
    return int(row[0]) if row else None


def _schema(conn: sqlite3.Connection, t: str, M: str = "main._meta") -> None:
    conn.execute(f"CREATE TABLE IF NOT EXISTS {M}(key TEXT PRIMARY KEY, value TEXT)")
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


def _has_windows(conn: sqlite3.Connection, S: str = "src") -> bool:
    return conn.execute(f"SELECT 1 FROM {S}.sqlite_schema WHERE name='_raw_chunk_windows'").fetchone() is not None


def _write_rows(conn: sqlite3.Connection, t: str, width: int, where: str, S: str = "src") -> tuple[int, float]:
    """Insert the current embedded rows of the source selected by where (on alias c)."""
    before = conn.execute(f"SELECT coalesce(max(n), 0) FROM main.{t}_ids").fetchone()[0]
    wide = f"c.embedding IS NOT NULL AND length(c.embedding) >= {4 * width}"
    conn.execute(f"INSERT INTO main.{t}(id, v) SELECT c.id, vec_normalize(vec_slice(c.embedding, 0, {width})) "
                 f"FROM {S}.{RELATION} AS c WHERE {wide} AND ({where}) ORDER BY c.rowid")
    conn.execute(f"INSERT INTO main.{t}_ids(id, rid, ts) SELECT c.id, c.rowid, c.timestamp FROM {S}.{RELATION} AS c "
                 f"WHERE {wide} AND ({where}) ORDER BY c.rowid")
    conn.execute(f"CREATE TEMP TABLE fresh AS SELECT m.n AS n, vec_quantize_int8(vec_add(x.v, x.v), 'unit') AS q "
                 f"FROM main.{t}_ids AS m JOIN main.{t} AS x ON x.id = m.id WHERE m.n > ?", (before,))
    clipped = conn.execute("SELECT count(*) FROM temp.fresh WHERE instr(q, x'7f') > 0 OR instr(q, x'80') > 0").fetchone()[0]
    if clipped:
        raise RuntimeError(f"{clipped} code(s) reached the clamp bytes; a component is at 0.5 or more")
    conn.execute(f"INSERT INTO main.{t}_i8(n, q) SELECT n, q FROM temp.fresh ORDER BY n")
    worst = conn.execute(f"SELECT max(qerr(x.v, f.q)) FROM temp.fresh AS f "
                         f"JOIN main.{t}_ids AS m ON m.n = f.n JOIN main.{t} AS x ON x.id = m.id").fetchone()[0]
    added = conn.execute("SELECT count(*) FROM temp.fresh").fetchone()[0]
    conn.execute("DROP TABLE temp.fresh")
    if _has_windows(conn, S):
        conn.execute(f"INSERT INTO main.{t}_win(id, w, v) SELECT w.chunk_id, w.window_index, "
                     f"vec_normalize(vec_slice(w.embedding, 0, {width})) FROM {S}._raw_chunk_windows AS w "
                     f"JOIN {S}.{RELATION} AS c ON c.id = w.chunk_id "
                     f"WHERE {wide} AND length(w.embedding) >= {4 * width} AND ({where})")
    return added, float(worst or 0.0)


def fill_max_error(store_path: str, source_path: str, name: str, inside: bool = False) -> dict:
    """Recompute the table's largest quantization error from every stored code and write it (a table
    built before the value was kept has none, and searches then
    use the fixed worst-case band). One transaction; safe to repeat."""
    t = INSIDE_TABLE if inside else table_name(name)
    S, M = _where(inside)
    conn = _open(store_path, source_path, inside)
    try:
        started = time.monotonic()
        conn.execute("BEGIN IMMEDIATE")
        worst = conn.execute(f"SELECT max(qerr(x.v, k.q)) FROM main.{t}_i8 AS k "
                             f"JOIN main.{t}_ids AS m ON m.n = k.n JOIN main.{t} AS x ON x.id = m.id").fetchone()[0]
        _set(conn, f"{t}:max_e", repr(float(worst or 0.0)), M)
        conn.execute("COMMIT")
        return {"table": t, "mode": "max_e", "max_e": worst, "seconds": round(time.monotonic() - started, 2)}
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def build(store_path: str, source_path: str, name: str, inside: bool = False) -> dict:
    """Write one source's table from scratch (into the source database itself when inside)."""
    t = INSIDE_TABLE if inside else table_name(name)
    S, M = _where(inside)
    conn = _open(store_path, source_path, inside)
    try:
        started = time.monotonic()
        generation = _source_generation(conn, RELATION, S) or 0
        contract, width = _contract(conn, S)
        conn.execute("BEGIN IMMEDIATE")
        _schema(conn, t, M)
        for suffix in ("", "_ids", "_i8", "_win"):
            conn.execute(f"DELETE FROM main.{t}{suffix}")
        rows, worst = _write_rows(conn, t, width, "1", S)
        _set(conn, f"{t}:max_e", repr(worst), M)
        _set(conn, f"{t}:contract", contract, M)
        _set(conn, f"{t}_i8:contract", contract + "/i8x2", M)
        _set(conn, f"{t}:source", os.path.abspath(source_path), M)
        _set(conn, f"{t}:generation", generation, M)
        _set(conn, f"{t}:refreshed_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), M)
        _set(conn, f"{t}:excluded_width", conn.execute(
            f"SELECT count(*) FROM {S}.{RELATION} WHERE embedding IS NOT NULL AND length(embedding) < {4 * width}").fetchone()[0], M)
        conn.execute("COMMIT")
        return {"table": t, "mode": "build", "rows": rows, "generation": generation,
                "seconds": round(time.monotonic() - started, 2)}
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def apply(store_path: str, source_path: str, name: str, inside: bool = False) -> dict:
    """Bring one source's table up to date from the change log, or build it."""
    t = INSIDE_TABLE if inside else table_name(name)
    S, M = _where(inside)
    conn = _open(store_path, source_path, inside)
    try:
        started = time.monotonic()
        has_table = conn.execute("SELECT 1 FROM main.sqlite_schema WHERE name=?", (f"{t}_ids",)).fetchone()
        seen = _meta(conn, f"{t}:generation", M) if has_table else None
        contract, width = _contract(conn, S)
        start = _source_generation(conn, change_log_relation(RELATION), S)
        id_columns = {r[1] for r in conn.execute(f"PRAGMA main.table_info({t}_ids)")} if has_table else set()
        rid_ready = bool(has_table) and {"rid", "ts"} <= id_columns and conn.execute(
            f"SELECT count(*) FROM main.{t}_ids WHERE rid IS NULL").fetchone()[0] == 0
        generation = _source_generation(conn, RELATION, S) or 0
        current = (seen is not None and _meta(conn, f"{t}:contract", M) == contract and rid_ready)
        if current and int(seen) == generation:
            # Nothing has been embedded, rewritten or deleted since the table was written.
            conn.execute("BEGIN IMMEDIATE")
            _set(conn, f"{t}:checked_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), M)
            conn.execute("COMMIT")
            return {"table": t, "mode": "apply", "changed": 0, "generation": generation,
                    "seconds": round(time.monotonic() - started, 2)}
        if not current or start is None or int(seen) + 1 < start:
            conn.close()
            return build(store_path, source_path, name, inside)
        seen = int(seen)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("CREATE TEMP TABLE changed(rid INTEGER PRIMARY KEY)")
        conn.execute(f"INSERT INTO temp.changed SELECT rid FROM {S}._vector_changes WHERE relation=? AND generation>?",
                     (RELATION, seen))
        count = conn.execute("SELECT count(*) FROM temp.changed").fetchone()[0]
        if count:
            # Out: every store row keyed to a changed rowid, and any row holding an id a
            # changed rowid now carries (an id moved between rows).
            conn.execute(f"CREATE TEMP TABLE gone AS SELECT n, id FROM main.{t}_ids WHERE rid IN (SELECT rid FROM temp.changed) "
                         f"UNION SELECT m.n, m.id FROM main.{t}_ids AS m JOIN {S}.{RELATION} AS c ON c.id = m.id "
                         f"WHERE c.rowid IN (SELECT rid FROM temp.changed)")
            for suffix, key in (("", "id"), ("_win", "id"), ("_i8", "n"), ("_ids", "n")):
                conn.execute(f"DELETE FROM main.{t}{suffix} WHERE {key} IN (SELECT {key} FROM temp.gone)")
            conn.execute("DROP TABLE temp.gone")
            # In: the current embedded state of each changed rowid.
            _, worst = _write_rows(conn, t, width, "c.rowid IN (SELECT rid FROM temp.changed)", S)
            # The largest error only grows here (rows that left may have held it): a bound that is too
            # large is safe. A table with no value keeps none; fill_max_error writes it.
            old = _meta(conn, f"{t}:max_e", M)
            if old is not None:
                _set(conn, f"{t}:max_e", repr(max(float(old), worst)), M)
        conn.execute("DROP TABLE temp.changed")
        _set(conn, f"{t}:generation", generation, M)
        _set(conn, f"{t}:checked_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), M)
        if count:
            _set(conn, f"{t}:refreshed_at", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), M)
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
