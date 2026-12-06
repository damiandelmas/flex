"""Copy-safe MCP query execution helpers.

This module intentionally avoids Flex registry, cell, engine, and module
imports. Flex owns discovery/presets/materialization wiring in mcp_server.py;
FlexVec can reuse this file with its own adapter scaffolding.
"""

from __future__ import annotations

import base64
import json
import sqlite3
from collections.abc import Callable


def json_default(value):
    """JSON form of the values SQLite can hold that JSON cannot.

    A BLOB renders as a labelled object carrying its bytes in base64 and its
    length, so a reader can tell a blob from text and recover it exactly.  The
    form is part of the result contract (see the engine's query-result
    documentation).  Anything else falls back to ``str``.
    """
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return {
            "blob_base64": base64.b64encode(raw).decode("ascii"),
            "bytes": len(raw),
        }
    return str(value)


# SQLite authorizer action codes. Keep numeric constants here so the kernel can
# be copied without importing SQLite's private enum names from another package.
_SQLITE_OK, _SQLITE_DENY = 0, 1
_SQLITE_PRAGMA = 19
_SQLITE_DELETE = 9
_SQLITE_INSERT = 18
_SQLITE_UPDATE = 23
_SQLITE_ATTACH = 24
_SQLITE_DROP_INDEX = 27


_SEARCH_ALLOW = {
    20,  # SQLITE_READ
    21,  # SQLITE_SELECT
    29,  # SQLITE_CREATE_VTABLE - FTS5 vtable access
    31,  # SQLITE_FUNCTION
    33,  # SQLITE_RECURSIVE
}

_ALLOWED_PRAGMAS = frozenset(
    {
        "table_info",
        "table_xinfo",
        "index_list",
        "index_info",
        "index_xinfo",
        "foreign_key_list",
        "data_version",
        "page_count",
        "page_size",
        # Read-only introspection: @orient derives the retrieval operations it
        # advertises from what this connection actually registered.
        "function_list",
    }
)

_MATERIALIZE_PRAGMAS = frozenset(
    {
        "data_version",
        "database_list",
        # Read-only column introspection. VectorCache.load_from_db calls it when a
        # query materializer builds its matrix. Final queries already allow it.
        "table_info",
    }
)


def search_authorizer(action, arg1, arg2, db_name, trigger_name):
    """SQLite authorizer for final user queries."""
    if action == _SQLITE_PRAGMA:
        return _SQLITE_OK if (arg1 or "").lower() in _ALLOWED_PRAGMAS else _SQLITE_DENY
    return _SQLITE_OK if action in _SEARCH_ALLOW else _SQLITE_DENY


_MATERIALIZE_ALLOW = _SEARCH_ALLOW | {
    3,   # SQLITE_CREATE_TEMP_INDEX
    4,   # SQLITE_CREATE_TEMP_TABLE
    6,   # SQLITE_CREATE_TEMP_VIEW
    12,  # SQLITE_DROP_TEMP_INDEX
    13,  # SQLITE_DROP_TEMP_TABLE
    15,  # SQLITE_DROP_TEMP_VIEW
    22,  # SQLITE_TRANSACTION
    30,  # SQLITE_DROP_VTABLE
}


def materialize_authorizer(action, arg1, arg2, db_name, trigger_name):
    """SQLite authorizer for materializer staging.

    Temp table DDL/DML is allowed so materializers can stage table-valued
    function results. Writes to the main schema, ATTACH, and broad PRAGMA use
    remain blocked.
    """
    if action == _SQLITE_PRAGMA:
        return _SQLITE_OK if (arg1 or "").lower() in _MATERIALIZE_PRAGMAS else _SQLITE_DENY
    if action in {_SQLITE_INSERT, _SQLITE_UPDATE, _SQLITE_DELETE}:
        return _SQLITE_OK if db_name == "temp" else _SQLITE_DENY
    # SQLite reports cleanup of a temporary index as DROP_INDEX (27), not
    # DROP_TEMP_INDEX (12), on some supported runtimes. Keep that operation
    # confined to temp so result materializers can create and discard their
    # query-local indexes without opening a durable write path.
    if action == _SQLITE_DROP_INDEX:
        return _SQLITE_OK if db_name == "temp" else _SQLITE_DENY
    if action == _SQLITE_ATTACH:
        return _SQLITE_DENY
    return _SQLITE_OK if action in _MATERIALIZE_ALLOW else _SQLITE_DENY


# Query-prefix registry — optional materializers register the call-style
# prefixes they own (e.g. "somefn(") so is_bare_text() can recognize them
# as queries rather than bare text. Empty by default: a prefix is only
# recognized once its owning materializer registers it at load time. This
# stays a plain local set/function, with no outside imports added here, so
# the module keeps the copy-safe property described at the top of this file.
_QUERY_PREFIXES: set[str] = set()


def register_query_prefix(prefix: str) -> None:
    """Register a call-style query prefix owned by an optional materializer.

    An optional materializer that is not always installed calls this when
    it loads, to claim the prefix it handles. Builds that never load such a
    materializer leave the registry empty, so unrecognized prefixes fall
    through to bare-text handling.
    """
    _QUERY_PREFIXES.add(prefix.lower())


def is_bare_text(query: str) -> bool:
    """Return True when a query looks like prose rather than SQL.

    This never refuses a query on its own.  ``execute_query`` hands every
    statement to SQLite and consults this only to decorate a syntax error that
    SQLite itself has reported.
    """
    q = query.strip()
    if q.startswith("@"):
        return False
    ql = q.lower()
    if any(ql.startswith(prefix) for prefix in _QUERY_PREFIXES):
        # A registered materializer owns this call-style prefix — it IS a
        # query (the materializer synthesizes the host SELECT internally).
        # Not bare text.
        return False
    upper = q.upper().lstrip()
    sql_starts = (
        "SELECT",
        "WITH",
        "PRAGMA",
        "EXPLAIN",
        "INSERT",
        "DELETE",
        "UPDATE",
        "DROP",
        "CREATE",
        "ALTER",
        "ATTACH",
    )
    return not any(upper.startswith(kw) for kw in sql_starts)


def bare_text_error(sql: str) -> str:
    """Return the standard helpful error for non-SQL query text."""
    escaped = sql.replace("'", "''")
    return json.dumps(
        {
            "error": f'Not valid SQL: "{sql}"',
            "hint": "Use vec_ops() for semantic search, FTS for keyword match, or @preset syntax.",
            "semantic": (
                f"SELECT v.id, v.score, c.content "
                f"FROM vec_ops('similar:{escaped}') v "
                f"JOIN chunks c ON v.id = c.id "
                f"ORDER BY v.score DESC LIMIT 10"
            ),
            "keyword": (
                f"SELECT k.id, k.rank, k.snippet, c.content "
                f"FROM keyword('{escaped}') k "
                f"JOIN chunks c ON k.id = c.id "
                f"ORDER BY k.rank DESC LIMIT 10"
            ),
        }
    )


def execute_query(
    db: sqlite3.Connection,
    query: str,
    *,
    preset_executor: Callable[[sqlite3.Connection, str], str] | None = None,
    materializer: Callable[[sqlite3.Connection, str], str] | None = None,
    parameters: dict | None = None,
) -> str:
    """Execute a read-only SQL query and return JSON text.

    ``parameters`` is a dict of named values bound to ``:name`` placeholders,
    passed to SQLite with the types it was given.

    The optional callables are adapter hooks. Flex passes preset and
    materializer implementations; FlexVec can pass only the materializer it
    needs, or neither for plain read-only SQL.
    """
    sql = query.strip()

    if sql.startswith("@"):
        if preset_executor is None:
            return json.dumps({"error": "Presets unavailable."})
        return preset_executor(db, sql)

    if materializer is not None:
        try:
            db.set_authorizer(materialize_authorizer)
            sql = materializer(db, sql)
        except sqlite3.DatabaseError as e:
            err_str = str(e)
            if "not authorized" in err_str.lower():
                return json.dumps({"error": "Write operations not allowed"})
            return json.dumps({"error": err_str})
        finally:
            db.set_authorizer(None)
        if sql.startswith('{"error"'):
            return sql

    try:
        db.set_authorizer(search_authorizer)
        rows = db.execute(sql, parameters or {}).fetchall()
        results = [dict(r) for r in rows]
        return json.dumps(results, indent=2, default=json_default)
    except sqlite3.DatabaseError as e:
        err_str = str(e)
        if "not authorized" in err_str.lower():
            return json.dumps({"error": "Write operations not allowed"})
        if isinstance(e, sqlite3.OperationalError) and is_bare_text(sql):
            # SQLite could not read it either: add the usual pointers to
            # SQL, keyword() and vec_ops() to its own error.
            hint = json.loads(bare_text_error(sql))
            hint["error"] = f'Not valid SQL: "{sql}" (SQLite: {err_str})'
            return json.dumps(hint)
        return json.dumps({"error": err_str})
    finally:
        db.set_authorizer(None)
