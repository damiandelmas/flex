"""The guard for SQL that comes from a file or a cell and is run in this process while a cell is built:
it may read, and nothing else."""

from __future__ import annotations

# SQLite authorizer action codes.
_SQLITE_OK, _SQLITE_DENY = 0, 1
_SQLITE_PRAGMA = 19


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


def search_authorizer(action, arg1, arg2, db_name, trigger_name):
    """SQLite authorizer for final user queries."""
    if action == _SQLITE_PRAGMA:
        return _SQLITE_OK if (arg1 or "").lower() in _ALLOWED_PRAGMAS else _SQLITE_DENY
    return _SQLITE_OK if action in _SEARCH_ALLOW else _SQLITE_DENY
