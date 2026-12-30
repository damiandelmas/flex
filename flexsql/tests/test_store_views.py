"""The launcher creates flex's store views on reads that name them."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import struct
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
FLEXSQL = ROOT / "sqlite3"
PINNED_SQLITE = str(Path(__file__).resolve().parents[1] / "bin" / "sqlite3")
REGISTRY_SCHEMA = (
    "CREATE TABLE cells (name TEXT PRIMARY KEY, path TEXT NOT NULL, cell_type TEXT, description TEXT, "
    "created_at TEXT NOT NULL, updated_at TEXT NOT NULL, id TEXT, lifecycle TEXT DEFAULT 'static', "
    "active INTEGER DEFAULT 1, origin TEXT);"
)


def blob(*values: float) -> bytes:
    return struct.pack(f"{len(values)}f", *values)


class StoreViewTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.registry = root / "registry.db"
        self.cell = root / "cell.db"
        self.other = root / "other.db"
        with sqlite3.connect(self.registry) as c:
            c.executescript(REGISTRY_SCHEMA)
            for name, path in (("cell", self.cell), ("other", self.other)):
                c.execute("INSERT INTO cells(name,path,created_at,updated_at,id,active) VALUES (?,?,?,?,?,1)",
                          (name, str(path), "2026-01-01", "2026-01-01", f"{name}-id"))
        with sqlite3.connect(self.cell) as c:
            c.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
            c.execute("INSERT INTO _meta VALUES ('vec:serve_dim', '2'), ('vec:search', 'sqlite-vec')")
            c.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER)")
            c.execute("CREATE TABLE _raw_chunk_windows(chunk_id TEXT, window_index INTEGER, embedding BLOB, "
                      "PRIMARY KEY (chunk_id, window_index)) WITHOUT ROWID")
            c.execute("CREATE TABLE _edges_source(chunk_id TEXT, source_id TEXT)")
            c.execute("CREATE TABLE _coding_agent_source_visibility(source_id TEXT PRIMARY KEY, visible INTEGER)")
            c.executemany("INSERT INTO _coding_agent_source_visibility VALUES (?, ?)", [("seen", 1), ("unseen", 0)])
            rows = [("a", (1.0, 0.0), "seen"), ("b", (0.6, 0.8), "seen"), ("h", (1.0, 0.01), "unseen"), ("w", (0.0, 1.0), "seen")]
            for cid, v, src in rows:
                c.execute("INSERT INTO _raw_chunks VALUES (?, 'x', ?, 1)", (cid, blob(*v)))
                c.execute("INSERT INTO _edges_source VALUES (?, ?)", (cid, src))
            c.executemany("INSERT INTO _raw_chunk_windows VALUES ('w', ?, ?)", [(0, blob(0.99, 0.14)), (1, blob(0.0, 1.0))])
        with sqlite3.connect(self.other) as c:
            c.execute("CREATE TABLE items(id TEXT)")
        self.env = {**os.environ, "FLEXSQLITE_BIN": PINNED_SQLITE, "FLEXSQLITE_EXTENSIONS": str(ROOT / "extensions"),
                    "FLEXSQL_REGISTRY": str(self.registry), "FLEXSQL_HISTORY_DB": str(root / "history.db")}

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_sql(self, sql: str, scope: str | None = None) -> subprocess.CompletedProcess[str]:
        env = dict(self.env)
        if scope is not None:
            env["FLEXSQL_DATABASES"] = scope
        return subprocess.run([str(FLEXSQL), "-json", "cell", sql], text=True, capture_output=True, env=env)

    NEAREST = (
        "WITH q AS MATERIALIZED (SELECT vec_normalize(vec_f32('[1.0, 0.0]')) AS v), "
        "wb AS MATERIALIZED (SELECT w.id, max(1 - vec_distance_l2(w.v, q.v) * vec_distance_l2(w.v, q.v) / 2) AS s "
        "FROM serving_windows AS w CROSS JOIN q GROUP BY w.id) "
        "SELECT r.id, coalesce(wb.s, 1 - vec_distance_l2(r.v, q.v) * vec_distance_l2(r.v, q.v) / 2) AS score "
        "FROM serving_rows AS r CROSS JOIN q LEFT JOIN wb ON wb.id = r.id ORDER BY score DESC, r.id;"
    )

    def test_unscoped_and_scoped_reads_get_the_same_views(self) -> None:
        answers = []
        for scope in (None, "cell"):
            result = self.run_sql(self.NEAREST, scope)
            self.assertEqual(result.returncode, 0, result.stderr)
            answers.append([row["id"] for row in json.loads(result.stdout)])
        self.assertEqual(answers[0], answers[1])
        # The hidden chunk is never returned; the windowed chunk appears once, at its best window.
        self.assertEqual(answers[0], ["a", "w", "b"])

    def test_hidden_chunks_are_listed_and_left_out(self) -> None:
        result = self.run_sql("SELECT (SELECT group_concat(id) FROM serving_hidden) AS hidden, "
                              "(SELECT count(*) FROM serving_rows WHERE id = 'h') AS in_rows, "
                              "(SELECT count(*) FROM serving_codes WHERE id = 'h' AND live) AS live;", "cell")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [{"hidden": "h", "in_rows": 0, "live": 0}])

    def test_a_read_that_names_only_the_untested_views_gets_them(self) -> None:
        # They test nothing: the hidden chunk is in serving_ids, and serving_codes.live leaves it out.
        for sql, n in (("SELECT count(*) AS n FROM serving_ids;", 4), ("SELECT count(*) AS n FROM serving_window_vectors;", 2)):
            result = self.run_sql(sql, "cell")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), [{"n": n}])

    def test_a_scoped_call_reaches_nothing_outside_its_scope(self) -> None:
        result = self.run_sql("SELECT count(*) FROM serving_rows; SELECT * FROM other.items;", "cell")
        self.assertNotEqual(result.returncode, 0)
        views = self.run_sql("SELECT (SELECT count(*) FROM serving_rows) AS n, "
                             "(SELECT group_concat(sql, ' ') FROM temp.sqlite_schema WHERE type = 'view') AS sql;", "cell")
        self.assertEqual(views.returncode, 0, views.stderr)
        text = json.loads(views.stdout)[0]["sql"]
        self.assertNotIn("other", text)

    def test_vec_ops_and_keyword_are_compiled_by_the_launcher(self) -> None:
        # centroid: needs no embedding model; the compiler turns it into SQL over the views.
        result = self.run_sql("SELECT v.id FROM vec_ops('centroid:a pool:3') v;", "cell")
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [row["id"] for row in json.loads(result.stdout)]
        self.assertEqual(rows[0], "a")
        self.assertNotIn("h", rows)  # the hidden chunk
        refused = self.run_sql("SELECT v.id FROM vec_ops('similar:x diverse') v;", "cell")
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("add pool:10", refused.stderr)

    def test_sql_that_does_not_name_the_views_gets_none(self) -> None:
        result = self.run_sql("SELECT count(*) AS n FROM temp.sqlite_schema WHERE type = 'view';", "cell")
        self.assertEqual(json.loads(result.stdout), [{"n": 0}])


if __name__ == "__main__":
    unittest.main()
