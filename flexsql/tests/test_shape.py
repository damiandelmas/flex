"""The shell computes the structural tokens of a vec_ops() call, as the engine does."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
FLEXSQL = ROOT / "sqlite3"


EXTENSIONS = Path(os.environ.get("FLEXSQLITE_EXTENSIONS") or ROOT / "extensions")


@unittest.skipUnless(list(EXTENSIONS.glob("vec0*")), "needs the sqlite-vec extension (FLEXSQLITE_EXTENSIONS)")
class ShapeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.database = Path(self.tmp.name) / "cell.db"
        rng = np.random.default_rng(0)
        with sqlite3.connect(self.database) as db:
            db.execute("CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp)")
            db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
            db.execute("INSERT INTO _meta VALUES ('vec:serve_dim', '8'), ('vec:search', 'sqlite-vec')")
            for group, centre in (("a", [1, 1, 0]), ("b", [1, 0, 1])):
                for i in range(15):
                    v = np.array(centre + [0] * 5, dtype=float) + 0.08 * rng.standard_normal(8)
                    v = (v / np.linalg.norm(v)).astype(np.float32)
                    db.execute("INSERT INTO _raw_chunks VALUES (?, ?, ?, 1)", (f"{group}{i}", group, v.tobytes()))
        registry = Path(self.tmp.name) / "registry.db"
        with sqlite3.connect(registry) as db:
            db.execute("CREATE TABLE cells (id TEXT, name TEXT, path TEXT, active INTEGER)")
        self.env = {**os.environ, "FLEXSQL_REGISTRY": str(registry),
                    "FLEXSQL_HISTORY_DB": str(Path(self.tmp.name) / "history.db")}
        self.env.pop("FLEXSQL_DATABASES", None)
        self.env.pop("FLEXSQL_RESERVED_TOKENS", None)

    def tearDown(self):
        self.tmp.cleanup()

    def run_sql(self, sql):
        return subprocess.run([str(FLEXSQL), "-readonly", "-json", str(self.database)], input=sql,
                              capture_output=True, text=True, env=self.env)

    def test_the_outer_sql_groups_by_a_tokens_column(self):
        result = self.run_sql("SELECT v._community AS c, count(*) AS n, count(DISTINCT substr(v.id, 1, 1)) AS groups "
                              "FROM vec_ops('centroid:a0,b0 communities pagerank pool:30') v GROUP BY 1;")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([(r["n"], r["groups"]) for r in json.loads(result.stdout)], [(15, 1), (15, 1)])

    def test_a_service_path_without_uv_still_runs_the_step(self):
        self.env["PATH"] = "/usr/bin:/bin"  # what the MCP services have
        self.env.pop("UV", None)
        result = self.run_sql("SELECT count(v._community) AS n FROM vec_ops('centroid:a0 communities pool:30') v;")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [{"n": 30}])

    def test_a_token_over_an_unbounded_set_is_refused_before_anything_runs(self):
        result = self.run_sql("SELECT * FROM vec_ops('centroid:a0 mst') v;")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("FLEX_STRUCTURE_MAX_CANDIDATES", result.stderr)


if __name__ == "__main__":
    unittest.main()
