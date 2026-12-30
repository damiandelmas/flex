"""sqlite-vec on an engine connection, and the serving store attached beside it.

Similarity is scored by SQL on sqlite-vec over the serving store (`v256`), the
same statement flexSQL runs. The extension is the build named by
`FLEX_SQLITE_VEC` (a path without the suffix, as SQLite's load_extension takes
it), which wins when set so an operator can pin an AVX build; else the
`sqlite-vec` package; else the build flexSQL keeps in this checkout, so a
command run without the variable scores as the services do. Both steps run during trusted connection setup, before the query
authorizer is installed; the authorizer refuses ATTACH from query SQL.
"""

from __future__ import annotations

import os
import sqlite3
import sys
from pathlib import Path

SERVING_SCHEMA = "serving"
# flexSQL's own build, present in a checkout and absent from an installed package.
CHECKOUT_BUILD = (Path(__file__).resolve().parents[2] / "flexsql" / "extensions" / "vec0").with_suffix(
    {"darwin": ".dylib", "win32": ".dll"}.get(sys.platform, ".so"))


def load(conn: sqlite3.Connection) -> str:
    """Load sqlite-vec into conn and return its version; raise if it is absent."""
    path = os.environ.get("FLEX_SQLITE_VEC", "").strip()
    conn.enable_load_extension(True)
    try:
        if path:
            conn.load_extension(path)
        else:
            try:
                import sqlite_vec  # noqa: PLC0415
            except ImportError as error:
                if not CHECKOUT_BUILD.exists():
                    raise RuntimeError(
                        "sqlite-vec is not available: install the sqlite-vec package "
                        "or set FLEX_SQLITE_VEC to the extension's path"
                    ) from error
                conn.load_extension(str(CHECKOUT_BUILD.with_suffix("")))
            else:
                sqlite_vec.load(conn)
    finally:
        conn.enable_load_extension(False)
    return conn.execute("SELECT vec_version()").fetchone()[0]


def attach_serving(conn: sqlite3.Connection, path: str, schema: str = SERVING_SCHEMA) -> None:
    """Attach the serving store read-only under schema."""
    uri = "file:" + os.path.abspath(path) + "?mode=ro"
    conn.execute("ATTACH DATABASE ? AS " + schema, (uri,))
