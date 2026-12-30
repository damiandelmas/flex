from __future__ import annotations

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

PRESETS = {
    "echo": ("", "-- @name: echo\n-- @params: v (required)\nSELECT :v AS v, typeof(:v) AS t;"),
    "pair": ("", "-- @params: a (required), n (default: 3)\nSELECT :a AS a, :n AS n;"),
    "column-params": ("x (default: 7)", "SELECT :x AS x;"),
    "both": ("", "-- @multi: true\n-- @query: first\nSELECT 1 AS one;\n-- @query: second\nSELECT 2 AS two;"),
    "escape": ("", "ATTACH 'other.db' AS other;\nSELECT 1;"),
}


class PresetCallTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.registry = self.root / "registry.db"
        self.target = self.root / "target.db"
        with sqlite3.connect(self.registry) as connection:
            connection.execute(
                "CREATE TABLE cells(name TEXT PRIMARY KEY, path TEXT NOT NULL, cell_type TEXT, "
                "description TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, id TEXT, "
                "lifecycle TEXT DEFAULT 'static', active INTEGER DEFAULT 1, origin TEXT)"
            )
            connection.execute(
                "INSERT INTO cells VALUES('test',?,'test','test target','x','x','test-id','static',1,'test')",
                (str(self.target),),
            )
        with sqlite3.connect(self.target) as connection:
            connection.execute("CREATE TABLE items(id TEXT PRIMARY KEY)")
            connection.execute("INSERT INTO items VALUES('kept')")
            connection.execute(
                "CREATE TABLE _presets(name TEXT PRIMARY KEY, description TEXT, params TEXT, sql TEXT)"
            )
            for name, (params, sql) in PRESETS.items():
                connection.execute(
                    "INSERT INTO _presets VALUES(?,?,?,?)", (name, f"{name} preset", params, sql)
                )
        self.env = {
            **os.environ,
            "FLEX_HOME": str(self.root),
            "FLEXSQLITE_BIN": PINNED_SQLITE,
            "FLEXSQLITE_EXTENSIONS": str(self.root / "no-extensions"),
            "FLEXSQL_REGISTRY": str(self.registry),
            "FLEXSQL_HISTORY_DB": str(self.root / "history.db"),
        }
        self.env.pop("FLEXSQL_DATABASES", None)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def call(self, *argv: str, env: dict | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(FLEXSQL), *argv], text=True, capture_output=True, env=env or self.env
        )

    def rows(self, *argv: str) -> list[dict]:
        result = self.call(*argv, "-json")
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_preset_file_runs_on_its_header_cell_and_binds_params(self) -> None:
        f = self.root / "count.sql"
        f.write_text("-- @cell: test\n-- @params: n (default: 2), label (required)\n"
                     "SELECT :label AS label, :n AS n, (SELECT count(*) FROM items) AS items;\n")
        self.assertEqual(self.rows(str(f), "label=x"), [{"label": "x", "n": 2, "items": 1}])
        self.assertEqual(self.rows(str(f), "label=y", "n=NULL"), [{"label": "y", "n": None, "items": 1}])
        missing = self.call(str(f))
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("needs label", missing.stderr)

    def test_database_argument_overrides_the_file_header(self) -> None:
        f = self.root / "plain.sql"
        f.write_text("SELECT count(*) AS items FROM items;\n")
        self.assertEqual(self.rows("test", str(f)), [{"items": 1}])
        nocell = self.call(str(f))
        self.assertNotEqual(nocell.returncode, 0)
        self.assertIn("names no database", nocell.stderr)

    def test_preset_file_multi_queries_and_stored_presets_still_work(self) -> None:
        f = self.root / "multi.sql"
        f.write_text("-- @cell: test\n-- @multi: true\n-- @query: a\nSELECT 1 AS one;\n-- @query: b\nSELECT 2 AS two;\n")
        out = self.call(str(f))
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("-- a", out.stdout)
        self.assertIn("-- b", out.stdout)
        self.assertEqual(self.rows("test", "@echo", "v=z"), [{"v": "z", "t": "text"}])

    def test_values_bind_as_literals_never_as_sql(self) -> None:
        for value in ["plain", "it's \"odd\" \\ x", "x'); DROP TABLE items; --", "a b  c"]:
            self.assertEqual(self.rows("test", "@echo", f"v={value}"), [{"v": value, "t": "text"}])
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute("SELECT id FROM items").fetchall(), [("kept",)])

    def test_a_newline_in_a_value_starts_no_statement_and_no_command(self) -> None:
        for value in ("a\nSELECT 999 AS injected;\n", "a\r\n.print injected\n", 'q"u\\o\'te\n'):
            result = subprocess.run([str(FLEXSQL), "-readonly", "-json", "test", "@echo", f"v={value}"],
                                    capture_output=True, text=True, env=self.env)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), [{"v": value, "t": "text"}])

    def test_integers_bind_as_numbers_and_leading_zeros_stay_text(self) -> None:
        self.assertEqual(self.rows("test", "@echo", "v=42"), [{"v": 42, "t": "integer"}])
        self.assertEqual(self.rows("test", "@echo", "v=-5"), [{"v": -5, "t": "integer"}])
        self.assertEqual(self.rows("test", "@echo", "v=007"), [{"v": "007", "t": "text"}])

    def test_defaults_fill_and_arguments_override(self) -> None:
        self.assertEqual(self.rows("test", "@pair", "a=x"), [{"a": "x", "n": 3}])
        self.assertEqual(self.rows("test", "@pair", "a=x", "n=9"), [{"a": "x", "n": 9}])
        self.assertEqual(self.rows("test", "@column-params"), [{"x": 7}])

    def test_one_argument_string_works_as_the_connector_sends_it(self) -> None:
        self.assertEqual(self.rows("test", "@pair a='two words' n=1"), [{"a": "two words", "n": 1}])

    def test_missing_parameter_is_refused_with_the_parameter_list(self) -> None:
        result = self.call("test", "@pair")
        self.assertEqual(result.returncode, 1)
        self.assertIn("@pair needs a; parameters: a (required), n (default: 3)", result.stderr)

    def test_unknown_preset_suggests_close_names(self) -> None:
        result = self.call("test", "@ecko")
        self.assertEqual(result.returncode, 1)
        self.assertIn("unknown preset @ecko; did you mean: echo", result.stderr)

    def test_a_database_without_a_saved_orient_describes_itself(self) -> None:
        for drop in (False, True):       # with saved queries but no orient, and with none kept at all
            with sqlite3.connect(self.target) as connection:
                if drop:
                    connection.execute("DROP TABLE _presets")
            result = subprocess.run([str(FLEXSQL), "test", "@orient"], capture_output=True, text=True, env=self.env)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("relation|items(id)", result.stdout)
            self.assertNotIn("keyword(", result.stdout)      # it has no word index, so none is offered

    def test_it_describes_itself_in_the_words_of_its_schema(self) -> None:
        with sqlite3.connect(self.target) as connection:
            connection.executescript(
                "DELETE FROM _presets;"
                "CREATE VIEW said AS SELECT id AS code, -- what it is called\n 1 AS n FROM items;"
                "CREATE TABLE _views(name TEXT, description TEXT);"
                "INSERT INTO _views VALUES ('said', 'Every item. And more.'), ('items', 'Deprecated: use said'), ('gone', 'not here');")
        rows = [(r["part"], r["written"], r["gives"]) for r in self.rows("test", "@orient")]
        self.assertEqual(rows, [("relation", "said", "Every item"), ("said", "code", "what it is called"), ("said", "n", "")])
        with sqlite3.connect(self.target) as connection:
            connection.executescript("DROP TABLE _views; CREATE TABLE _views(name TEXT);")
        self.assertEqual({r["written"] for r in self.rows("test", "@orient")}, {"said", "code", "n", "items(id)"})

    def test_an_alias_is_searched_as_one_where_its_setup_says_so(self) -> None:
        setup = f"ATTACH 'file:{self.target}?mode=ro' AS one;\nCREATE TEMP VIEW v AS SELECT id FROM one.items;"
        env = {**self.env, "FLEXSQLITE_EXTENSIONS": str(FLEXSQL.parent / "extensions")}      # an alias's setup needs eval()
        for says, offered in (("", ""), ("-- searched as one: one = test, two = other\n", "keyword")):
            with sqlite3.connect(self.registry) as connection:
                connection.execute("CREATE TABLE IF NOT EXISTS _presets(name TEXT PRIMARY KEY, sql TEXT)")
                connection.execute("INSERT OR REPLACE INTO _presets VALUES('both', ?)", (says + setup,))
            result = self.call("both", "SELECT substr(name, 1, 7) FROM searches()", env=env)
            self.assertEqual((result.returncode, result.stdout.strip()), (0, offered), result.stderr)
        with sqlite3.connect(self.registry) as connection:
            connection.execute("UPDATE _presets SET sql = replace(sql, 'one = test', 'one')")
        self.assertIn("is not SCHEMA = NAME", self.call("both", "SELECT 1 FROM keyword('red')", env=env).stderr)

    def words(self) -> None:
        with sqlite3.connect(self.target) as connection:
            connection.executescript(
                "CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);"
                "CREATE VIRTUAL TABLE chunks_fts USING fts5(content);"
                "INSERT INTO _raw_chunks(rowid, id, content) VALUES (1, 'a', 'red fox'), (2, 'b', 'red red hen');"
                "INSERT INTO chunks_fts(rowid, content) SELECT rowid, content FROM _raw_chunks;")

    def test_a_saved_orient_is_given_the_searches_the_database_can_run(self) -> None:
        self.words()
        with sqlite3.connect(self.target) as connection:
            connection.execute("INSERT INTO _presets VALUES('orient', '', '', ?)", ("SELECT 'keyword' AS f, 'id, rank, snippet' AS gives;",))
        result = self.call("test", "@orient")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("keyword|id, score, bm25, snippet", result.stdout)
        self.assertIn("-- searches\nkeyword(words, scope)|id, score (best highest), bm25 (SQLite's own, best lowest), snippet|", result.stdout)
        self.assertNotIn("vec_ops", result.stdout)       # the column is there, and nothing has a vector
        self.assertNotIn("rank", result.stdout)

    def test_a_saved_orient_that_reads_the_searches_is_left_as_it_is(self) -> None:
        self.words()
        with sqlite3.connect(self.target) as connection:
            connection.execute("INSERT INTO _presets VALUES('orient', '', '', ?)", ("SELECT name FROM searches();",))
        self.assertEqual(self.call("test", "@orient").stdout, "keyword(words, scope)\n")

    def test_sorting_a_word_search_by_rank_is_refused_with_the_names_that_are_there(self) -> None:
        self.words()
        for sql in ("SELECT id FROM keyword('red') ORDER BY rank", "SELECT k.id FROM keyword('red') k ORDER BY k.rank DESC"):
            result = self.call("test", sql)
            self.assertEqual((result.returncode, result.stdout), (1, ""))
            self.assertIn("Write ORDER BY score DESC", result.stderr)
        self.assertNotIn("keyword()", self.call("test", "SELECT rank FROM items").stderr)

    def test_a_name_for_several_databases_answers_orient(self) -> None:
        with sqlite3.connect(self.registry) as connection:
            connection.execute("CREATE TABLE _presets(name TEXT PRIMARY KEY, description TEXT, params TEXT, sql TEXT)")
            connection.execute("INSERT INTO _presets VALUES('several', '', '', ?)",
                               ("CREATE TEMP VIEW _own AS SELECT 1 AS x; CREATE TEMP VIEW things AS -- one row a thing\nSELECT 1 AS id, 2 AS size;",))
        del self.env["FLEXSQLITE_EXTENSIONS"]        # its setup runs through one
        result = self.call("several", "@orient")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("things(id, size)|one row a thing", result.stdout)
        self.assertNotIn("_own", result.stdout)
        self.assertIn("@orient lists what it holds", self.call("several", "@story").stderr)

    def test_bare_at_lists_presets(self) -> None:
        names = [row["name"] for row in self.rows("test", "@")]
        self.assertEqual(names, sorted(PRESETS))

    def test_multi_preset_runs_each_section_with_its_label(self) -> None:
        result = self.call("test", "@both")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.split(), ["--", "first", "1", "--", "second", "2"])

    def test_scoped_call_applies_scope_rules_to_the_stored_sql(self) -> None:
        env = {**self.env, "FLEXSQL_DATABASES": "test"}
        self.assertEqual(json.loads(self.call("test", "@echo", "v=ok", "-json", env=env).stdout),
                         [{"v": "ok", "t": "text"}])
        result = self.call("test", "@escape", env=env)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ATTACH", result.stderr)


if __name__ == "__main__":
    unittest.main()
