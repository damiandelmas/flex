from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import struct
import subprocess
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
FLEXSQL = ROOT / "sqlite3"
PINNED_SQLITE = str(Path(__file__).resolve().parents[1] / "bin" / "sqlite3")

# a and b are near-duplicates; c and d are orthogonal to a and to each other.
ROWS = [
    ("a", 0.90, (1.0, 0.0, 0.0)),
    ("b", 0.89, (0.99, 0.14, 0.0)),
    ("c", 0.50, (0.0, 1.0, 0.0)),
    ("d", 0.40, (0.0, 0.0, 1.0)),
    ("a-copy", 0.30, (1.0, 0.0, 0.0)),
]
SELECT = "SELECT id, score, v AS embedding FROM docs ORDER BY score DESC;"


def blob(vector: tuple[float, ...]) -> bytes:
    return struct.pack(f"<{len(vector)}f", *vector)


class PostSelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.database = Path(self.tmp.name) / "docs.db"
        with sqlite3.connect(self.database) as connection:
            connection.execute("CREATE TABLE docs(id TEXT PRIMARY KEY, score REAL, v BLOB)")
            connection.executemany(
                "INSERT INTO docs VALUES(?,?,?)", [(i, s, blob(v)) for i, s, v in ROWS]
            )
        self.env = {
            **os.environ,
            "FLEXSQLITE_BIN": PINNED_SQLITE,
            "FLEXSQLITE_EXTENSIONS": str(Path(self.tmp.name) / "no-extensions"),
            "FLEXSQL_REGISTRY": str(Path(self.tmp.name) / "registry.db"),
            "FLEXSQL_HISTORY_DB": str(Path(self.tmp.name) / "history.db"),
        }
        self.env.pop("FLEXSQL_DATABASES", None)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def post(self, spec: str, sql: str = SELECT) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(FLEXSQL), str(self.database), "-post", spec, sql],
            text=True, capture_output=True, env=self.env,
        )

    def test_the_declared_row_limit_is_100000_and_refuses_above_an_override(self) -> None:
        with sqlite3.connect(self.database) as connection:
            connection.executemany(
                "INSERT INTO docs VALUES(?,?,?)",
                [(f"r{i}", 1.0 / (i + 2), blob((1.0, i / 3000.0, 0.0))) for i in range(2500)],
            )
        result = self.post("mmr lambda=0.7 k=5")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads(result.stdout)), 5)
        self.env["FLEXSQL_MMR_MAX_ROWS"] = "100"
        refused = self.post("mmr lambda=0.7 k=5")
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("declared limit", refused.stderr + refused.stdout)

    def test_default_row_limit_is_pinned(self) -> None:
        import importlib.util
        spec = importlib.util.spec_from_file_location("mmr_under_test", Path(__file__).resolve().parents[1] / "compute" / "mmr.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with mock.patch.dict(os.environ, {"FLEXSQL_MMR_MAX_ROWS": ""}):
            self.assertEqual(module.declared_max_rows(), 100_000)
        with mock.patch.dict(os.environ, {"FLEXSQL_MMR_MAX_ROWS": "0"}):
            self.assertIsNone(module.declared_max_rows())
        rows = [{"id": str(i), "score": 1.0, "embedding": [1.0, 0.0]} for i in range(5)]
        with self.assertRaisesRegex(ValueError, "declared limit"):
            module.select(rows, 2, 0.7, max_rows=3)

    def selected(self, spec: str) -> list[dict]:
        result = self.post(spec)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_score_is_the_input_relevance_not_the_objective(self) -> None:
        for row in self.selected("mmr lambda=0.3 k=3"):
            self.assertAlmostEqual(row["score"], dict((i, s) for i, s, _ in ROWS)[row["id"]])

    def test_score_does_not_depend_on_lambda(self) -> None:
        low = {r["id"]: r["score"] for r in self.selected("mmr lambda=0.1 k=4")}
        high = {r["id"]: r["score"] for r in self.selected("mmr lambda=0.9 k=4")}
        for key in low.keys() & high.keys():
            self.assertEqual(low[key], high[key])

    def test_redundancy_heavy_lambda_drops_the_near_duplicate(self) -> None:
        self.assertEqual([r["id"] for r in self.selected("mmr lambda=0.3 k=2")], ["a", "c"])
        self.assertEqual([r["id"] for r in self.selected("mmr lambda=1.0 k=2")], ["a", "b"])

    def test_first_row_is_the_most_relevant_and_exact_duplicates_collapse(self) -> None:
        ids = [r["id"] for r in self.selected("mmr lambda=0.7 k=5")]
        self.assertEqual(ids[0], "a")
        self.assertNotIn("a-copy", ids)

    def test_embedding_is_dropped_unless_kept(self) -> None:
        self.assertNotIn("embedding", self.selected("mmr k=1")[0])
        self.assertIn("embedding", self.selected("mmr k=1 keep_embedding=1")[0])

    def test_refusals(self) -> None:
        missing = self.post("mmr k=2", "SELECT id, score FROM docs;")
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("'embedding'", missing.stderr)
        mixed = self.post("mmr k=2", "SELECT 'x' AS id, 1.0 AS score, x'0000803f' AS embedding "
                                     "UNION ALL SELECT 'y', 0.5, x'0000803f0000803f';")
        self.assertIn("mixed widths", mixed.stderr)
        unknown = self.post("rerank k=2")
        self.assertIn("one operation", unknown.stderr)

    def test_post_never_writes(self) -> None:
        result = self.post("mmr k=1", "INSERT INTO docs VALUES('z', 1.0, x'00'); " + SELECT)
        self.assertNotEqual(result.returncode, 0)
        with sqlite3.connect(self.database) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM docs").fetchone()[0], len(ROWS))


if __name__ == "__main__":
    unittest.main()
