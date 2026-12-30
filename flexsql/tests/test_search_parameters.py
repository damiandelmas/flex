"""A saved query's key=value reaches keyword() and vec_ops() as words, never as tokens or SQL."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
FLEXSQL = ROOT / "sqlite3"
PINNED_SQLITE = str(Path(__file__).resolve().parents[1] / "bin" / "sqlite3")
spec = importlib.util.spec_from_file_location("vec_compile", ROOT.parent / "flex" / "retrieve" / "vec_compile.py")
vc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vc)

HOSTILE = [
    "it's \"odd\"", "'); DROP TABLE _raw_chunks; --", "a: b :query c", "pool:500",
    "x suppress:y decay:1 diverse", "from:a to:b centroid:id1", "one || 'two'", "line\nSELECT 999;",
]


class CompileTests(unittest.TestCase):
    def test_a_value_is_the_text_and_never_a_token(self) -> None:
        for value in HOSTILE:
            sql = vc.expand("SELECT * FROM vec_ops('similar:' || :q || ' pool:10') v", params={"q": value})
            self.assertEqual(sql, "SELECT * FROM (" + vc._compile_coded(
                vc._embed(value.strip(), vc.DIMENSIONS, "search_query: "), 10) + ") v")

    def test_every_text_token_takes_a_value(self) -> None:
        template = "similar:a suppress:b from:c to:d pool:3"
        given = vc.expand("SELECT * FROM vec_ops('similar:' || :a || ' suppress:' || :b || ' from:' || :c "
                          "|| ' to:' || :d || ' pool:3', 'SELECT id FROM t') v",
                          params=dict(a="a", b="b", c="c", d="d"))
        self.assertEqual(given, vc.expand(f"SELECT * FROM vec_ops('{template}', 'SELECT id FROM t') v"))

    def test_keyword_answers_as_the_literal_form(self) -> None:
        for value in HOSTILE:
            quoted = value.replace("'", "''")
            self.assertEqual(vc.expand("SELECT * FROM keyword(:q) k", params={"q": value}),
                             vc.expand(f"SELECT * FROM keyword('{quoted}') k"))

    def test_a_parameter_outside_a_text_is_refused(self) -> None:
        for call in ("vec_ops('similar:a pool:' || :n)", "vec_ops('similar:a pool:10' || ' ' || :n)",
                     "vec_ops('similar:a decay:7' || :n)", "vec_ops(:n)", "vec_ops('centroid:' || :n)"):
            with self.assertRaises(vc.Unsupported, msg=call):
                vc.expand(f"SELECT * FROM {call} v", params={"n": "5"})

    def test_an_unset_parameter_is_refused_by_name(self) -> None:
        for params in (None, {"q": "NULL"}, {"q": "  "}):
            for call in ("keyword(:q)", "vec_ops('similar:' || :q)"):
                with self.assertRaises(vc.Unsupported) as error:
                    vc.expand(f"SELECT * FROM {call} v", params=params)
                self.assertIn(":q is not set", str(error.exception))


class SavedQueryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        registry, cell = self.root / "registry.db", self.root / "cell.db"
        with sqlite3.connect(registry) as c:
            c.execute("CREATE TABLE cells(name TEXT PRIMARY KEY, path TEXT NOT NULL, cell_type TEXT, description TEXT, "
                      "created_at TEXT, updated_at TEXT, id TEXT, lifecycle TEXT, active INTEGER DEFAULT 1, origin TEXT)")
            c.execute("INSERT INTO cells(name,path,id) VALUES('cell',?,'cell-id')", (str(cell),))
        with sqlite3.connect(cell) as c:
            c.execute("CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER)")
            c.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid')")
            for i, text in enumerate(["the pool of 500 workers", "it's an odd release", "nothing here"]):
                c.execute("INSERT INTO _raw_chunks VALUES(?,?,NULL,1)", (str(i), text))
            c.execute("INSERT INTO chunks_fts(chunks_fts) VALUES('rebuild')")
        self.env = {**os.environ, "FLEXSQLITE_BIN": PINNED_SQLITE, "FLEXSQLITE_EXTENSIONS": str(ROOT / "extensions"),
                    "FLEXSQL_REGISTRY": str(registry), "FLEXSQL_HISTORY_DB": str(self.root / "history.db")}
        self.env.pop("FLEXSQL_DATABASES", None)
        self.file = self.root / "find.sql"
        self.file.write_text("-- @cell: cell\n-- @params: query (default: release)\n"
                             "SELECT k.id, :query AS asked FROM keyword(:query, 'SELECT id FROM _raw_chunks') k ORDER BY k.id;\n")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def rows(self, *args: str) -> list[dict]:
        result = subprocess.run([str(FLEXSQL), "-json", str(self.file), *args], text=True, capture_output=True, env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout or "[]")

    def test_header_default_and_argument(self) -> None:
        self.assertEqual(self.rows(), [{"id": "1", "asked": "release"}])
        self.assertEqual(self.rows("query=pool:500"), [{"id": "0", "asked": "pool:500"}])
        self.assertEqual(self.rows("query=odd: \"release\""), [{"id": "1", "asked": "odd: \"release\""}])

    def test_unset_is_refused(self) -> None:
        result = subprocess.run([str(FLEXSQL), str(self.file), "query=NULL"], text=True, capture_output=True, env=self.env)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(":query is not set", result.stderr)

    def test_a_newline_in_a_value_is_not_sql(self) -> None:
        value = "release\nSELECT 999 AS injected;\r\n\\n"
        self.file.write_text("-- @cell: cell\n-- @params: v (required)\nSELECT :v AS v;\n")
        self.assertEqual(self.rows(f"v={value}"), [{"v": value}])


if __name__ == "__main__":
    unittest.main()
