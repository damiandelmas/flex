"""A stray file in the working folder never hides a registered database of the same name."""
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

LAUNCHER = Path(__file__).resolve().parents[1] / "sqlite3"


def ask(tmp_path, target):
    env = {**os.environ, "FLEXSQL_REGISTRY": str(tmp_path / "registry.db"), "FLEX_HOME": str(tmp_path)}
    return subprocess.run([sys.executable, str(LAUNCHER), target, "SELECT v FROM t"],
                          capture_output=True, text=True, cwd=tmp_path, env=env, timeout=60)


def database(path, value):
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE t(v)")
    connection.execute("INSERT INTO t VALUES(?)", (value,))
    connection.commit()
    connection.close()


def test_a_bare_name_is_the_registered_database(tmp_path):
    database(tmp_path / "real.db", "registered")
    registry = sqlite3.connect(tmp_path / "registry.db")
    registry.execute("CREATE TABLE cells(id, name, path, active)")
    registry.execute("INSERT INTO cells VALUES('1', 'sessions', ?, 1)", (str(tmp_path / "real.db"),))
    registry.commit()
    registry.close()

    (tmp_path / "sessions").touch()
    bare = ask(tmp_path, "sessions")
    assert bare.stdout.strip() == "registered", bare.stderr
    assert "./sessions" in bare.stderr

    database(tmp_path / "other", "file")
    assert ask(tmp_path, "other").stdout.strip() == "file"
    (tmp_path / "sessions").unlink()
    database(tmp_path / "sessions", "stray")
    assert ask(tmp_path, "./sessions").stdout.strip() == "stray"
