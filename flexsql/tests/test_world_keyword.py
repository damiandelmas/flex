"""keyword() over databases read as one: each ranks its own matches, joined by reciprocal rank."""
from __future__ import annotations

import importlib.util
from pathlib import Path
import sqlite3
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("world_vec_compile", ROOT / "flex" / "retrieve" / "vec_compile.py")
vc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vc)
MEMBERS = (("a", "a-docs"), ("b", "b-docs"))
ROWS = {"a": [("a1", "red fox"), ("a2", "red red red"), ("a3", "old red fox")], "b": [("b1", "red hen"), ("b2", "blue hen")]}


def world() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE chunks(id, cell_id, cell_name, native_chunk_id, archived)")
    for schema, name in MEMBERS:
        db.execute(f"ATTACH ':memory:' AS {schema}")
        db.execute(f"CREATE TABLE {schema}._raw_chunks(id TEXT PRIMARY KEY, content TEXT)")
        db.execute(f"CREATE VIRTUAL TABLE {schema}.chunks_fts USING fts5(content)")
        for n, (native, text) in enumerate(ROWS[schema], 1):
            db.execute(f"INSERT INTO {schema}._raw_chunks(rowid, id, content) VALUES (?,?,?)", (n, native, text))
            db.execute(f"INSERT INTO {schema}.chunks_fts(rowid, content) VALUES (?,?)", (n, text))
            db.execute("INSERT INTO chunks VALUES (?,?,?,?,?)", ("w-" + native, schema, name, native, native == "a3"))
    db.execute("CREATE TEMP VIEW all_document_chunks AS SELECT * FROM chunks")
    db.execute("CREATE TEMP VIEW document_chunks AS SELECT * FROM chunks WHERE NOT archived")
    return db


def ask(*args):
    return world().execute("SELECT id, score, snippet FROM (" + vc.compile_world_keyword(*args, members=MEMBERS) + ")").fetchall()


class WorldKeyword(unittest.TestCase):
    def test_each_database_ranks_its_own_and_archived_rows_take_no_place(self):
        rows = {r[0]: r[1] for r in ask("red")}
        self.assertEqual(set(rows), {"w-a1", "w-a2", "w-b1"})
        self.assertEqual(sorted(rows.values()), [1 / 62, 1 / 61, 1 / 61])

    def test_no_bm25_is_given_or_said_to_be(self):
        found = world().execute("SELECT * FROM (" + vc.compile_world_keyword("red", members=MEMBERS) + ")")
        self.assertEqual([c[0] for c in found.description], ["id", "score", "snippet", "cell_id", "native_id"])
        self.assertEqual(world().execute(vc.searches({"words"}, several=True)).fetchone()[1], "id, score (best highest), snippet")

    def test_a_scope_may_name_an_archived_row(self):
        self.assertEqual([r[0] for r in ask("red", "SELECT id FROM all_document_chunks WHERE archived")], ["w-a3"])

    def test_a_scope_read_whole_and_one_asked_by_row_agree(self):
        by_row = "SELECT id FROM all_document_chunks WHERE cell_name = 'a-docs'"
        self.assertNotIn("kw_scope", vc.compile_world_keyword("red", by_row, members=MEMBERS))
        self.assertIn("kw_scope", vc.compile_world_keyword("red", by_row + " LIMIT 9", members=MEMBERS))
        self.assertEqual(ask("red", by_row), ask("red", by_row + " LIMIT 9"))
        self.assertEqual(len(ask("red", by_row)), 3)

    def test_any_word_will_do_only_when_no_row_holds_them_all(self):
        self.assertEqual([r[0] for r in ask("blue hen")], ["w-b2"])
        self.assertEqual({r[0] for r in ask("fox blue")}, {"w-a1", "w-b2"})

    def test_limit_bounds_the_whole_answer_and_the_snippet_marks_the_word(self):
        rows = ask("red", None, 1)
        self.assertEqual(len(rows), 1)
        self.assertIn(">>>red<<<", rows[0][2])


if __name__ == "__main__":
    unittest.main()
