"""Runs a test's database through flexSQL itself: a copy on disk, the launcher, its rows."""
import json
import shlex
import sqlite3
import subprocess
import tempfile
from pathlib import Path

import pytest

from flex.flexsql import LAUNCHER, command


def ask(conn: sqlite3.Connection, sql: str):
    """What flexSQL answers to a read: a list of rows, or one block for each query of a saved query."""
    if not (LAUNCHER.parent / "bin" / "sqlite3").exists():
        pytest.skip("the pinned SQLite is not here")
    conn.commit()  # a copy waits for an open transaction, and never ends inside its own
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "copy.db"
        with sqlite3.connect(path) as copy:
            conn.backup(copy)
            tables = {row[0] for row in copy.execute("SELECT name FROM sqlite_schema WHERE type = 'table'")}
            where = next((name for name in ("_metadata", "_meta") if name in tables), None)
            if where:
                copy.execute(f"INSERT OR IGNORE INTO {where}(key, value) VALUES ('vec:search', 'sqlite-vec')")
        copy.close()
        done = subprocess.run([*command(), "-request"], input=json.dumps({"database": str(path), "query": sql}), capture_output=True, text=True)
    answer = json.loads(done.stdout)
    if done.returncode:
        raise AssertionError(answer["error"])
    return answer


def run_preset(conn: sqlite3.Connection, name: str, params: dict | None = None):
    """A stored saved query, by name."""
    return ask(conn, f"@{name}" + "".join(" " + shlex.quote(f"{k}={v}") for k, v in (params or {}).items()))
