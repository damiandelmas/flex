"""A search by an example that has no vector says so, and an ordinary error does not."""
from __future__ import annotations

from pathlib import Path
import subprocess
import tempfile
import unittest

FLEXSQL = Path(__file__).resolve().parents[1] / "sqlite3"


class NoVectorHint(unittest.TestCase):
    def ask(self, sql: str) -> subprocess.CompletedProcess:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "empty.db"
            path.touch()
            return subprocess.run([str(FLEXSQL), "-readonly", str(path), sql], capture_output=True, text=True)

    def test_a_distance_to_nothing_is_explained(self) -> None:
        got = self.ask("SELECT vec_distance_l2(vec_f32('[1,2]'), NULL);")
        self.assertNotEqual(got.returncode, 0)
        self.assertIn("not embedded yet", got.stderr)

    def test_another_error_is_left_alone(self) -> None:
        self.assertNotIn("not embedded yet", self.ask("SELECT nothing_here;").stderr)


if __name__ == "__main__":
    unittest.main()
