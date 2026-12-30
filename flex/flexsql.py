"""Asks flexSQL from Python: the launcher beside this package, one statement, its rows."""

import json
import os
import subprocess
import sys
from pathlib import Path

from flex import portable

LAUNCHER = Path(
    os.environ.get("FLEX_FLEXSQL_LAUNCHER", "")
    or Path(__file__).resolve().parents[1] / "flexsql" / "sqlite3")


def command(launcher: Path | None = None) -> list[str]:
    """How the launcher is started. It is a script, run by the Python flex is installed in: a computer may have no other."""
    launcher = launcher or LAUNCHER
    script = launcher.suffix.lower() not in (".exe", ".cmd")
    if script and sys.platform != "win32":
        try:        # a launcher someone wrote in another language starts itself
            with open(launcher, "rb") as file:
                script = b"python" in file.readline(200)
        except OSError:
            pass
    return [*([sys.executable] if script else []), str(launcher)]


def rows(database: str | Path, sql: str, timeout: float | None = None) -> list[dict]:
    """The rows of a read on a database, by its registered name or its path. A failure raises with what flexSQL said."""
    if not LAUNCHER.is_file():
        raise RuntimeError(f"flexSQL is not installed at {LAUNCHER}")
    done = portable.run([*command(), "-readonly", "-json", str(database)], input=sql, timeout=timeout)
    if done.returncode:
        raise RuntimeError((done.stderr or done.stdout).strip() or f"flexsql exited with {done.returncode}")
    return json.loads(done.stdout or "[]")


def main() -> int:
    """The ``flexsql`` command."""
    line = [*command(), *sys.argv[1:]]
    if sys.platform == "win32":         # exec there returns to the prompt before the answer is written
        return subprocess.call(line)
    os.execv(line[0], line)
