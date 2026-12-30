"""A declared per-call read deadline: unset changes nothing; set, a long read stops."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
LAUNCHER = ROOT / "sqlite3"
LONG = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<1000000000) SELECT count(*) FROM c;"
SHORT = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<1000) SELECT count(*) AS n FROM c;"


def run(*args: str, env: dict | None = None):
    full = {k: v for k, v in os.environ.items() if k != "FLEXSQL_READ_TIMEOUT_SECONDS"}
    full.update(env or {})
    started = time.monotonic()
    done = subprocess.run([sys.executable, str(LAUNCHER), *args], capture_output=True, text=True,
                          env=full, timeout=60)
    return done, time.monotonic() - started


class ReadDeadlineTests(unittest.TestCase):
    def test_unset_deadline_changes_nothing(self) -> None:
        done, _ = run(":memory:", SHORT)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("1000", done.stdout)
        self.assertEqual(done.stderr, "")

    def test_set_deadline_stops_a_long_read_near_the_deadline(self) -> None:
        done, took = run("-timeout", "2", ":memory:", LONG)
        self.assertEqual(done.returncode, 1)
        self.assertIn("read stopped at the declared deadline of 2 s", done.stderr)
        self.assertIn("FLEXSQL_READ_TIMEOUT_SECONDS", done.stderr)
        self.assertEqual(len(done.stderr.strip().splitlines()), 1)
        self.assertGreaterEqual(took, 1.8)
        self.assertLess(took, 8)

    def test_environment_sets_the_deadline_and_a_short_read_still_answers(self) -> None:
        env = {"FLEXSQL_READ_TIMEOUT_SECONDS": "2"}
        done, took = run(":memory:", LONG, env=env)
        self.assertEqual(done.returncode, 1)
        self.assertLess(took, 8)
        done, _ = run(":memory:", SHORT, env=env)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_json_output_stays_valid_json(self) -> None:
        done, _ = run("-json", "-timeout", "5", ":memory:", SHORT)
        self.assertEqual(json.loads(done.stdout), [{"n": 1000}])
        done, _ = run("-json", "-timeout", "1", ":memory:", "SELECT 1 AS a; " + LONG)
        self.assertEqual(done.returncode, 1)
        self.assertNotIn("Progress timeout", done.stdout)
        self.assertNotIn("interrupted", done.stdout)
        self.assertIn("declared deadline", done.stderr)

    def test_bypass_lines_are_refused_when_a_deadline_is_set(self) -> None:
        for line in (".progress 0", "  .limit length 1", ".read /dev/null"):
            done, took = run("-timeout", "3", ":memory:", line + "\n" + LONG)
            self.assertEqual(done.returncode, 1, line)
            self.assertIn("refused while a read deadline is set", done.stderr)
            self.assertLess(took, 3)
        done, _ = run("-timeout", "3", ":memory:", "SELECT 1;", "-cmd", ".progress 0")
        self.assertEqual(done.returncode, 1)

    def test_bypass_lines_still_work_without_a_deadline(self) -> None:
        done, _ = run(":memory:", ".progress 0\n" + SHORT)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_deadline_is_not_given_to_writes(self) -> None:
        text = LAUNCHER.read_text()
        self.assertIn("deadline: list[str] = []", text)
        self.assertIn('(readonly or "-readonly" in (options or [])', text)


if __name__ == "__main__":
    unittest.main()
