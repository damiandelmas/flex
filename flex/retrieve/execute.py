"""Standalone query execution — vec_ops + keyword without MCP.

Chains both materializers, then executes. Works from any context:
CLI, worker scripts, tests, notebooks, or MCP.

Usage:
    from flex.retrieve.execute import open_cell_for_query, execute

    db = open_cell_for_query('my_cell')
    rows = execute(db, '''
        SELECT v.id, v.score, c.content
        FROM vec_ops('similar:ai coding tools diverse') v
        JOIN chunks c ON v.id = c.id
        ORDER BY v.score DESC LIMIT 10
    ''')
    db.close()
"""

import json
import sqlite3
import sys
from pathlib import Path

from flex.retrieve.vec_ops import materialize_vec_ops
from flex.retrieve.keyword import materialize_keyword

def open_cell_for_query(name: str, force_refresh: bool = False) -> sqlite3.Connection:
    """Open a cell connection with vec_ops registered and ready.

    vec_ops scores by SQL on sqlite-vec over the serving store, or over the
    cell's own embeddings when the store does not hold it, exactly as the MCP
    path does. Nothing is cached between calls; force_refresh is accepted for
    compatibility and has nothing to refresh.

    Returns:
        sqlite3.Connection with vec_ops and keyword ready to use via execute()
    """
    del force_refresh
    from flex.registry import resolve_cell
    from flex.core import open_cell
    from flex.retrieve import vec_sql

    p = resolve_cell(name)
    if p is None:
        raise FileNotFoundError(f"Cell '{name}' not found in registry")
    db_path = Path(p) if not isinstance(p, Path) else p
    if not db_path.exists():
        raise FileNotFoundError(f"Cell file not found: {db_path}")
    db = open_cell(str(db_path))
    try:
        vec_sql.register_for_cell(db)
    except Exception as exc:
        print(f"[flex] {name}: semantic scoring unavailable ({exc})", file=sys.stderr)
    return db


def execute(db: sqlite3.Connection, sql: str) -> list[dict] | dict:
    """Chain vec_ops and keyword materializers, then execute.

    Returns list of row dicts on success, or error dict on failure.

    Usage:
        rows = execute(db, "SELECT v.id, v.score FROM vec_ops('similar:auth') v LIMIT 10")
    """
    sql = sql.strip()

    # Preset dispatch
    if sql.startswith('@'):
        from flex.retrieve.presets import PresetLoader
        loader = PresetLoader()
        result = loader.execute(db, sql)
        if isinstance(result, str):
            return json.loads(result)
        return result

    # Materialize vec_ops → temp table
    sql = materialize_vec_ops(db, sql)
    if sql.startswith('{"error"'):
        return json.loads(sql)

    # Materialize keyword → temp table
    sql = materialize_keyword(db, sql)
    if sql.startswith('{"error"'):
        return json.loads(sql)

    try:
        from flex.modules.query import get_materializers
        for fn in get_materializers():
            sql = fn(db, sql)
            if sql.startswith('{"error"'):
                return json.loads(sql)
    except ImportError:
        pass

    # Execute
    try:
        rows = db.execute(sql).fetchall()
        return [dict(r) for r in rows]
    except sqlite3.DatabaseError as e:
        return {"error": str(e)}
