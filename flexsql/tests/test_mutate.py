from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[1]
ADDON = {"darwin": ".dylib", "win32": ".dll"}.get(sys.platform, ".so")
FLEXSQL = ROOT / "sqlite3"
PINNED_SQLITE = str(Path(__file__).resolve().parents[1] / "bin" / "sqlite3")

REGISTRY_SCHEMA = """
CREATE TABLE settings (database TEXT NOT NULL DEFAULT '*', name TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (database, name));
INSERT INTO settings(name, value) VALUES ('writable', '["*"]');
CREATE TABLE cells (
  name TEXT PRIMARY KEY,
  path TEXT NOT NULL,
  cell_type TEXT,
  description TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  id TEXT,
  lifecycle TEXT DEFAULT 'static',
  active INTEGER DEFAULT 1,
  origin TEXT
);
"""


class FlexSQLTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.registry = self.root / "registry.db"
        self.history = self.root / "history.db"
        self.target = self.root / "target.db"
        self.unregistered = self.root / "unregistered.db"
        self.extensions = self.root / "extensions"
        self.extensions.mkdir()
        with sqlite3.connect(self.registry) as connection:
            connection.executescript(REGISTRY_SCHEMA)
            connection.execute(
                "INSERT INTO cells(name,path,cell_type,description,created_at,updated_at,id,lifecycle,active,origin) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    "test",
                    str(self.target),
                    "test",
                    "test target",
                    "2026-01-01T00:00:00Z",
                    "2026-01-01T00:00:00Z",
                    "test-cell-id",
                    "mutable",
                    1,
                    "test",
                ),
            )
        for database in (self.target, self.unregistered):
            with sqlite3.connect(database) as connection:
                connection.execute("CREATE TABLE items(id TEXT PRIMARY KEY,value TEXT)")
        self.env = {
            **os.environ,
            "FLEXSQLITE_BIN": PINNED_SQLITE,
            "FLEXSQLITE_EXTENSIONS": str(self.extensions),
            "FLEXSQL_REGISTRY": str(self.registry),
            "FLEXSQL_HISTORY_DB": str(self.history),
            "FLEXSQL_ACTOR_SESSION": "test-session",
        }

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def sql(self, database: Path | str, statement: str, *options: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(FLEXSQL), *options, str(database), statement],
            text=True,
            capture_output=True,
            env=self.env,
        )

    def history_rows(self) -> list[tuple]:
        with sqlite3.connect(self.history) as connection:
            return connection.execute(
                "SELECT changeset_id,parent_id,cell_id,actor_session,sql_text,length(changeset_blob),"
                "schema_before,schema_after FROM changesets ORDER BY committed_at,rowid"
            ).fetchall()

    def test_vector_and_session_features_are_available_through_one_wrapper(self) -> None:
        vector = ROOT / "extensions" / "vector.so"
        if not vector.exists():
            self.skipTest("the retired add-on is not here")
        subprocess.run(
            [PINNED_SQLITE, "-cmd", f".load {vector}", str(self.target), "SELECT 1;"],
            text=True,
            capture_output=True,
            check=True,
        )
        env = {**self.env, "FLEXSQLITE_EXTENSIONS": str(ROOT / "extensions")}
        result = subprocess.run(
            [
                str(FLEXSQL),
                "-readonly",
                str(self.target),
                "SELECT (SELECT count(*) FROM pragma_module_list WHERE name='vector_full_scan') AS vector,"
                "(SELECT count(*) FROM pragma_compile_options WHERE compile_options IN ('ENABLE_SESSION','ENABLE_PREUPDATE_HOOK')) AS session_options;",
            ],
            text=True,
            capture_output=True,
            env=env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "1|2")

    def test_a_file_is_written_where_there_is_no_flex(self) -> None:
        env = {**self.env, "FLEXSQL_REGISTRY": str(self.root / "none" / "registry.db"), "FLEXSQL_HISTORY_DB": str(self.root / "none" / "history.db")}
        for n in (1, 2):
            done = subprocess.run([str(FLEXSQL), str(self.unregistered), f"INSERT INTO items VALUES('{n}','x')"], text=True, capture_output=True, env=env)
            self.assertEqual(done.returncode, 0, done.stderr)
        self.assertFalse((self.root / "none" / "registry.db").exists())
        with sqlite3.connect(self.unregistered) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM items").fetchone()[0], 2)

    def test_eval_extension_executes_sql_stored_in_presets(self) -> None:
        (self.extensions / f"eval{ADDON}").symlink_to(ROOT / "extensions" / f"eval{ADDON}")
        with sqlite3.connect(self.target) as connection:
            connection.executescript(
                """
                CREATE TABLE source(id INTEGER PRIMARY KEY, kind TEXT, value TEXT);
                INSERT INTO source VALUES
                  (1,'keep','alpha'),(2,'drop','beta'),(3,'keep','gamma');
                CREATE TABLE _presets(name TEXT PRIMARY KEY, sql TEXT NOT NULL);
                INSERT INTO _presets VALUES(
                  'keep_upper',
                  'SELECT id, upper(value) FROM source WHERE kind=''keep'' ORDER BY id'
                );
                """
            )
        result = self.sql(
            self.target,
            "SELECT eval(sql,'|') AS result FROM _presets WHERE name='keep_upper';",
            "-readonly",
            "-json",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [{"result": "1|ALPHA|3|GAMMA"}])

    def test_registered_read_leaves_registry_and_history_untouched(self) -> None:
        result = self.sql(self.target, "SELECT count(*) AS count FROM items;", "-json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [{"count": 0}])
        with sqlite3.connect(self.registry) as connection:
            row = connection.execute("SELECT 1 FROM cells WHERE name='history'").fetchone()
        self.assertIsNone(row)
        self.assertFalse(self.history.exists())

    def test_reads_are_a_full_shell_with_parameters(self) -> None:
        with sqlite3.connect(self.target) as connection:
            connection.execute("INSERT INTO items VALUES('a','one')")
        result = subprocess.run(
            [str(FLEXSQL), str(self.target)],
            input=".parameter set :id 'a'\nSELECT value FROM items WHERE id=:id;\n",
            text=True,
            capture_output=True,
            env=self.env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "one")
        self.assertFalse(self.history.exists())

    def test_explicit_readonly_binds_parameters_from_stdin(self) -> None:
        with sqlite3.connect(self.target) as connection:
            connection.execute("INSERT INTO items VALUES('a','one')")
        result = subprocess.run(
            [str(FLEXSQL), "-readonly", str(self.target)],
            input=".parameter set :id 'a'\nSELECT value FROM items WHERE id=:id;\n",
            text=True,
            capture_output=True,
            env=self.env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "one")

    def test_failed_read_reports_its_own_error(self) -> None:
        result = subprocess.run(
            [str(FLEXSQL), str(self.target)],
            input=".parameter set :x 1\nCREATE TEMP VIEW v AS SELECT id FROM items;\nSELECT nope FROM v;\n",
            text=True,
            capture_output=True,
            env=self.env,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("no such column: nope", result.stderr)
        self.assertIn("pragma_table_xinfo", result.stderr)
        self.assertNotIn("dot-commands", result.stderr)
        self.assertFalse(self.history.exists())

    def test_unknown_alias_suggests_close_names(self) -> None:
        result = self.sql("tset", "SELECT 1;")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unknown database alias: tset", result.stderr)
        self.assertIn("did you mean: test", result.stderr)

    def register(self, name: str, path: Path) -> None:
        with sqlite3.connect(path) as connection:
            connection.execute("CREATE TABLE IF NOT EXISTS notes(id TEXT PRIMARY KEY,body TEXT)")
            connection.execute("INSERT OR REPLACE INTO notes VALUES('n1','second database')")
        with sqlite3.connect(self.registry) as connection:
            connection.execute(
                "INSERT INTO cells(name,path,created_at,updated_at,id,active) VALUES(?,?,?,?,?,1)",
                (name, str(path), "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z", f"{name}-id"),
            )

    def scoped(self, scope: str, database: Path | str, statement: str, *options: str) -> subprocess.CompletedProcess[str]:
        with sqlite3.connect(self.target) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
        connection.close()
        return subprocess.run(
            [str(FLEXSQL), *options, str(database)],
            input=statement,
            text=True,
            capture_output=True,
            env={**self.env, "FLEXSQL_DATABASES": scope},
        )

    def test_scope_allows_in_scope_databases_and_attaches_the_others(self) -> None:
        self.register("second", self.root / "second.db")
        with sqlite3.connect(self.target) as connection:
            connection.execute("INSERT INTO items VALUES('a','one')")
        result = self.scoped("test,second", "test", "SELECT value FROM items; SELECT body FROM second.notes;")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.split(), ["one", "second", "database"])
        by_path = self.scoped("test", self.target, "SELECT count(*) FROM items;")
        self.assertEqual(by_path.returncode, 0, by_path.stderr)

    def test_scope_refuses_targets_outside_it(self) -> None:
        self.register("second", self.root / "second.db")
        for target in ("second", self.root / "second.db", self.unregistered):
            result = self.scoped("test", target, "SELECT 1;")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("outside this call's scope; allowed: test", result.stderr)

    def test_scope_blocks_every_route_to_another_file(self) -> None:
        secret = self.root / "secret.txt"
        secret.write_text("secret")
        attempts = {
            f"ATTACH '{self.unregistered}' AS u; SELECT * FROM u.items;": "safe mode",
            f"SELECT readfile('{secret}');": "safe mode",
            f"SELECT data FROM fsdir('{secret}');": "unavailable in a scoped call",
            f"SELECT eval('SELECT 1');": "unavailable in a scoped call",
            f"VACUUM INTO '{self.root / 'copy.db'}';": "unavailable in a scoped call",
            f".read {secret}": "safe mode",
        }
        for statement, expected in attempts.items():
            result = self.scoped("test", "test", statement)
            self.assertNotEqual(result.returncode, 0, statement)
            self.assertIn(expected, result.stderr, statement)
            self.assertNotIn("secret\n", result.stdout, statement)
        self.assertFalse((self.root / "copy.db").exists())
        refused = self.scoped("test", "test", "SELECT 1;", "-cmd", f"ATTACH '{self.unregistered}' AS u")
        self.assertIn("unsafe SQLite shell options", refused.stderr)

    def test_scoped_write_is_tracked_and_cannot_attach(self) -> None:
        ok = self.scoped("test", "test", "INSERT INTO items VALUES('w','written');")
        self.assertEqual(ok.returncode, 0, ok.stderr)
        self.assertEqual(len(self.history_rows()), 1)
        refused = self.scoped(
            "test", "test",
            f"INSERT INTO items VALUES('x','y'); ATTACH '{self.unregistered}' AS u;",
        )
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("unavailable in a scoped call", refused.stderr)
        with sqlite3.connect(self.target) as connection:
            self.assertIsNone(connection.execute("SELECT 1 FROM items WHERE id='x'").fetchone())
        self.assertEqual(len(self.history_rows()), 1)

    def test_a_scoped_write_hides_no_file_read_from_the_check(self) -> None:
        secret = self.root / "secret.txt"
        secret.write_text("outside")
        read = f"INSERT INTO items VALUES('w', CAST(readfile('{secret}') AS TEXT));"
        for before in ("-- it's\n", "/* it's */ ", '.print "\n', ".print /*\n", ".print '\n"):
            with self.subTest(before):
                self.assertNotEqual(self.scoped("test", "test", before + read).returncode, 0)
        for call in ('"readfile"', "[readfile]", "`readfile`", "readfile/**/"):
            with self.subTest(call):
                self.assertIn("unavailable in a scoped call", self.scoped("test", "test", read.replace("readfile", call)).stderr)
        self.assertNotIn("outside", self.scoped("test", "test", "SELECT value FROM items;").stdout)
        words = self.scoped("test", "test", "INSERT INTO items VALUES('said', 'readfile(x) -- it''s only words');")
        self.assertEqual(words.returncode, 0, words.stderr)

    def test_scope_option_only_narrows_the_environment(self) -> None:
        self.register("second", self.root / "second.db")
        narrowed = self.scoped("test", "second", "SELECT 1;", "-databases", "test,second")
        self.assertIn("outside this call's scope; allowed: test", narrowed.stderr)
        option_only = subprocess.run(
            [str(FLEXSQL), "-databases", "second", str(self.target), "SELECT 1;"],
            text=True, capture_output=True, env=self.env,
        )
        self.assertIn("outside this call's scope; allowed: second", option_only.stderr)

    def test_scoped_setup_alias_attaches_its_own_sources_without_collision(self) -> None:
        self.register("second", self.root / "second.db")
        (self.extensions / f"eval{ADDON}").symlink_to(ROOT / "extensions" / f"eval{ADDON}")
        with sqlite3.connect(self.registry) as connection:
            connection.execute("CREATE TABLE _presets(name TEXT PRIMARY KEY,sql TEXT NOT NULL)")
            connection.execute(
                "INSERT INTO _presets VALUES('world', ?)",
                (f"ATTACH 'file:{self.root / 'second.db'}?mode=ro' AS second;",),
            )
        result = self.scoped("world,second,test", "world", "SELECT body FROM second.notes;")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "second database")

    def test_empty_active_counts_as_active(self) -> None:
        self.register("second", self.root / "second.db")
        with sqlite3.connect(self.registry) as connection:
            connection.execute("UPDATE cells SET active = NULL WHERE name = 'second'")
        direct = self.sql("second", "SELECT body FROM notes;")
        self.assertEqual(direct.returncode, 0, direct.stderr)
        self.assertIn("second database", direct.stdout)
        scoped = self.scoped("test,second", "test", "SELECT body FROM second.notes;")
        self.assertEqual(scoped.returncode, 0, scoped.stderr)
        self.assertEqual(scoped.stdout.strip(), "second database")

    def test_string_literals_do_not_trip_the_scope_scan(self) -> None:
        result = self.scoped("test", "test", "INSERT INTO items VALUES('n','ATTACH fsdir eval( readfile');")
        self.assertEqual(result.returncode, 0, result.stderr)

    def embedding_env(self) -> dict[str, str]:
        model = ROOT / "models" / "nomic-embed-text-v1.5.f32.gguf"
        if not model.is_file() or not (ROOT / "extensions" / f"ai{ADDON}").is_file():
            self.skipTest("pinned embedding model or ai.so not installed")
        (self.extensions / f"ai{ADDON}").symlink_to(ROOT / "extensions" / f"ai{ADDON}")
        (self.extensions / f"vec0{ADDON}").symlink_to(ROOT / "extensions" / f"vec0{ADDON}")
        return {**self.env, "FLEXSQL_EMBED_MODEL": str(model)}

    def test_embedding_runs_in_sql_and_loads_the_model_only_when_asked(self) -> None:
        env = self.embedding_env()
        embedded = subprocess.run(
            [str(FLEXSQL), str(self.target)],
            input=".parameter set :q 'flexsql'\n"
            "SELECT vec_length(llm_embed_generate('search_query: ' || :q));\n",
            text=True, capture_output=True, env=env,
        )
        self.assertEqual(embedded.returncode, 0, embedded.stderr)
        self.assertEqual(embedded.stdout.strip(), "768")
        lazy = subprocess.run(
            [str(FLEXSQL), str(self.target), "SELECT llm_model_n_embd();"],
            text=True, capture_output=True, env=env,
        )
        self.assertNotEqual(lazy.returncode, 0, "the model must not load without llm_embed_generate")
        scoped = subprocess.run(
            [str(FLEXSQL), str(self.target), "SELECT vec_length(llm_embed_generate('search_query: x'));"],
            text=True, capture_output=True, env={**env, "FLEXSQL_DATABASES": "test"},
        )
        self.assertEqual(scoped.returncode, 0, scoped.stderr)
        self.assertEqual(scoped.stdout.strip(), "768")
        self.assertFalse(self.history.exists())

    def test_scoped_call_refuses_ai_functions_that_load_files(self) -> None:
        env = {**self.embedding_env(), "FLEXSQL_DATABASES": "test"}
        for statement in (
            "SELECT llm_model_load('/etc/passwd','');",
            "SELECT llm_lora_load('/etc/passwd', 1.0);",
            "SELECT audio_model_load('/etc/passwd','');",
            "SELECT llm_text_generate('x', '/etc/passwd');",
        ):
            result = subprocess.run(
                [str(FLEXSQL), str(self.target), statement], text=True, capture_output=True, env=env
            )
            self.assertNotEqual(result.returncode, 0, statement)
            self.assertIn("unavailable in a scoped call", result.stderr, statement)

    def test_physical_alias_resolves_active_cell(self) -> None:
        result = self.sql("test", "INSERT INTO items VALUES('alias','resolved');")
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout.strip())[0]
        self.assertEqual(payload["tracked"], 1)
        self.assertEqual(payload["cell_id"], "test-cell-id")
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(
                connection.execute("SELECT value FROM items WHERE id='alias'").fetchone()[0],
                "resolved",
            )

    def test_insert_update_delete_form_parent_chain(self) -> None:
        for statement in (
            "INSERT INTO items VALUES('a','one');",
            "UPDATE items SET value='two' WHERE id='a';",
            "DELETE FROM items WHERE id='a';",
        ):
            result = self.sql(self.target, statement)
            self.assertEqual(result.returncode, 0, result.stderr)
            payload = json.loads(result.stdout.strip().splitlines()[-1])[0]
            self.assertEqual(payload["tracked"], 1)
            self.assertEqual(payload["cell_id"], "test-cell-id")
            self.assertGreater(payload["changeset_bytes"], 0)
        rows = self.history_rows()
        self.assertEqual(len(rows), 3)
        self.assertIsNone(rows[0][1])
        self.assertEqual(rows[1][1], rows[0][0])
        self.assertEqual(rows[2][1], rows[1][0])
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM items").fetchone()[0], 0)
        with sqlite3.connect(self.history) as connection:
            self.assertEqual(
                connection.execute("SELECT changeset_id FROM heads WHERE cell_id='test-cell-id'").fetchone()[0],
                rows[-1][0],
            )

    def test_failed_mutation_rolls_back_target_and_history(self) -> None:
        with sqlite3.connect(self.target) as connection:
            connection.execute("INSERT INTO items VALUES('a','one')")
        result = self.sql(
            self.target,
            "UPDATE items SET value='changed' WHERE id='a'; INSERT INTO missing VALUES(1);",
        )
        self.assertNotEqual(result.returncode, 0)
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute("SELECT value FROM items WHERE id='a'").fetchone()[0], "one")
        with sqlite3.connect(self.history) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM changesets").fetchone()[0], 0)

    def test_ddl_and_fts_are_recorded_by_sql_and_schema_hash(self) -> None:
        statement = (
            "CREATE VIRTUAL TABLE product_search USING fts5(body); "
            "INSERT INTO product_search(body) VALUES('hello world');"
        )
        result = self.sql(self.target, statement)
        self.assertEqual(result.returncode, 0, result.stderr)
        row = self.history_rows()[0]
        self.assertIn("CREATE VIRTUAL TABLE", row[4])
        self.assertNotEqual(row[6], row[7])
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute("SELECT body FROM product_search").fetchone()[0], "hello world")

    def test_registered_wal_write_is_checkpointed_for_immutable_readers(self) -> None:
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
        result = self.sql(self.target, "INSERT INTO items VALUES('a','one');")
        self.assertEqual(result.returncode, 0, result.stderr)
        wal = Path(str(self.target) + "-wal")
        self.assertTrue(not wal.exists() or wal.stat().st_size == 0)
        immutable = subprocess.run(
            [
                PINNED_SQLITE,
                "-readonly",
                f"file:{self.target}?immutable=1",
                "SELECT count(*) FROM items WHERE id='a' AND value='one';",
            ],
            text=True,
            capture_output=True,
            check=True,
        )
        self.assertEqual(immutable.stdout.strip(), "1")

    def test_unregistered_database_is_tracked_with_path_identity(self) -> None:
        write = self.sql(self.unregistered, "INSERT INTO items VALUES('a','one');")
        self.assertEqual(write.returncode, 0, write.stderr)
        payload = json.loads(write.stdout.strip())[0]
        expected_id = str(
            uuid.uuid5(uuid.NAMESPACE_URL, f"flex:database:{self.unregistered.resolve()}")
        )
        self.assertEqual(payload["tracked"], 1)
        self.assertEqual(payload["cell_id"], expected_id)
        self.assertGreater(payload["changeset_bytes"], 0)
        with sqlite3.connect(self.unregistered) as connection:
            self.assertEqual(
                connection.execute("SELECT value FROM items WHERE id='a'").fetchone()[0],
                "one",
            )
        rows = self.history_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][2], expected_id)

    def test_registry_preset_setup_runs_once_then_caller_sql_directly(self) -> None:
        (self.extensions / f"eval{ADDON}").symlink_to(ROOT / "extensions" / f"eval{ADDON}")
        with sqlite3.connect(self.registry) as connection:
            connection.execute("CREATE TABLE _presets(name TEXT PRIMARY KEY,sql TEXT NOT NULL)")
            connection.execute(
                "INSERT INTO _presets(name,sql) VALUES(?,?)",
                (
                    "fixture",
                    "CREATE TEMP TABLE source(id INTEGER PRIMARY KEY,value TEXT); "
                    "INSERT INTO source VALUES(1,'alpha'),(2,'beta'); "
                    "CREATE TEMP VIEW selected AS "
                    "SELECT id,upper(value) AS value FROM source WHERE id=1;",
                ),
            )
        result = self.sql("fixture", "SELECT id,value FROM selected;", "-json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [{"id": 1, "value": "ALPHA"}])

    def test_unknown_alias_fails_without_creating_file(self) -> None:
        result = self.sql("missing_alias", "SELECT 1;")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unknown database alias", result.stderr)
        self.assertFalse((self.root / "missing_alias").exists())

    def test_no_primary_key_dml_gets_receipt_without_changeset(self) -> None:
        with sqlite3.connect(self.target) as connection:
            connection.execute("CREATE TABLE no_pk(value TEXT)")
        result = self.sql(self.target, "INSERT INTO no_pk VALUES('unkeyed');")
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout.strip())[0]
        self.assertEqual(payload["tracked"], 1)
        self.assertGreater(payload["changes_delta"], 0)
        self.assertEqual(payload["changeset_bytes"], 0)
        row = self.history_rows()[0]
        self.assertEqual(row[2], "test-cell-id")
        self.assertEqual(row[5], 0)

    def test_history_reads_are_allowed_but_writes_are_rejected(self) -> None:
        mutation = self.sql(self.target, "INSERT INTO items VALUES('history','seed');")
        self.assertEqual(mutation.returncode, 0, mutation.stderr)

        read = self.sql(self.history, "SELECT count(*) AS count FROM changesets;", "-json")
        self.assertEqual(read.returncode, 0, read.stderr)
        self.assertEqual(json.loads(read.stdout), [{"count": 1}])

        write = self.sql(self.history, "CREATE TABLE should_fail(value TEXT);")
        self.assertNotEqual(write.returncode, 0)
        with sqlite3.connect(self.history) as connection:
            self.assertIsNone(
                connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='should_fail'"
                ).fetchone()
            )

    def test_fresh_physical_select_does_not_initialize_vector_metadata(self) -> None:
        fresh = self.root / "fresh.db"
        sqlite3.connect(fresh).close()
        env = {**self.env, "FLEXSQLITE_EXTENSIONS": str(ROOT / "extensions")}
        result = subprocess.run(
            [str(FLEXSQL), "-json", str(fresh), "SELECT 1 AS value;"],
            text=True,
            capture_output=True,
            env=env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [{"value": 1}])
        with sqlite3.connect(fresh) as connection:
            self.assertIsNone(
                connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_sqliteai_vector'"
                ).fetchone()
            )

    def test_concurrent_writes_share_wal_history_without_snapshot_conflicts(self) -> None:
        ready = self.sql(self.target, "INSERT INTO items VALUES('ready','history');")
        self.assertEqual(ready.returncode, 0, ready.stderr)
        with sqlite3.connect(self.history) as connection:
            self.assertEqual(connection.execute('PRAGMA journal_mode=WAL').fetchone()[0], 'wal')
        self.env['FLEXSQL_TRANSACTION_MODE'] = 'immediate'
        databases = [self.root / f'concurrent-{i}.db' for i in range(8)]
        for database in databases:
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE items(id TEXT PRIMARY KEY,value TEXT)')
        def write(item):
            i, database = item
            return self.sql(database,
                f"INSERT INTO items VALUES('id-{i}','value-{i}'); "
                'WITH RECURSIVE work(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM work WHERE x<250000) SELECT sum(x) FROM work;')
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(write, enumerate(databases)))
        self.assertEqual([r.returncode for r in results], [0] * 8, '\n'.join(r.stderr for r in results if r.returncode))
        self.assertEqual(len(self.history_rows()), 9)
        for i, database in enumerate(databases):
            with sqlite3.connect(database) as connection:
                self.assertEqual(connection.execute('SELECT value FROM items').fetchone()[0], f'value-{i}')

    def test_a_write_is_not_refused_while_another_program_keeps_writing(self) -> None:
        with sqlite3.connect(self.target) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("CREATE TABLE other(n INTEGER)")
        stop = threading.Event()

        def keep_writing():
            busy = sqlite3.connect(self.target, timeout=30, isolation_level=None)
            while not stop.is_set():
                busy.execute("BEGIN IMMEDIATE")
                busy.executemany("INSERT INTO other VALUES(?)", [(i,) for i in range(500)])
                busy.execute("COMMIT")
                stop.wait(0.005)
            busy.close()

        thread = threading.Thread(target=keep_writing)
        thread.start()
        try:
            results = [self.sql(self.target, f"INSERT INTO items VALUES('n{i}','note');") for i in range(25)]
        finally:
            stop.set()
            thread.join()
        self.assertEqual([r.returncode for r in results], [0] * 25, "\n".join(r.stderr for r in results))
        self.assertTrue(all('"tracked":1' in r.stdout for r in results))
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM items").fetchone()[0], 25)
        self.assertEqual(len(self.history_rows()), 25)

    def test_a_write_that_was_kept_is_never_done_again(self) -> None:
        # An error that says "locked" after the commit: the receipt shows it is written.
        source = FLEXSQL.read_text().replace("                done = receipt_path.is_file()",
            "                result = subprocess.CompletedProcess(result.args, 1, result.stdout, 'database is locked')\n"
            "                done = receipt_path.is_file()", 1)
        self.assertIn("CompletedProcess(result.args, 1, result.stdout, 'database is locked')", source)
        probe = self.root / "flexsql-probe"
        probe.write_text(source.replace("__file__", repr(str(FLEXSQL))))
        subprocess.run([sys.executable, str(probe), str(self.target), "INSERT INTO items VALUES(hex(randomblob(4)),'once');"],
                       env=self.env, capture_output=True, text=True)
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM items").fetchone()[0], 1)

    def test_invalid_transaction_mode_fails_without_mutation(self) -> None:
        self.env['FLEXSQL_TRANSACTION_MODE'] = 'invalid'
        result = self.sql(self.target, "INSERT INTO items VALUES('a','one');")
        self.assertNotEqual(result.returncode, 0)
        with sqlite3.connect(self.target) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM items').fetchone()[0], 0)

    def test_rejects_explicit_transaction_control(self) -> None:
        result = self.sql(self.target, "BEGIN; INSERT INTO items VALUES('a','one'); COMMIT;")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("flexSQL owns transaction control", result.stderr)

    def test_actor_session_reads_claude_code_variable(self) -> None:
        import importlib.machinery, importlib.util
        loader = importlib.machinery.SourceFileLoader("flexsql_actor_probe", str(FLEXSQL))
        spec = importlib.util.spec_from_loader(loader.name, loader)
        module = importlib.util.module_from_spec(spec)
        loader.exec_module(module)
        names = ("FLEXSQL_ACTOR_SESSION", "PI_SESSION_ID", "CODEX_THREAD_ID",
                 "CLAUDE_CODE_SESSION_ID", "CLAUDE_SESSION_ID")
        saved = {n: os.environ.pop(n, None) for n in names}
        try:
            self.assertEqual(module.actor_session(), "unknown")
            os.environ["CLAUDE_SESSION_ID"] = "old"
            self.assertEqual(module.actor_session(), "old")
            os.environ["CLAUDE_CODE_SESSION_ID"] = "new"
            self.assertEqual(module.actor_session(), "new")
            os.environ.pop("CLAUDE_SESSION_ID")
            self.assertEqual(module.actor_session(), "new")
        finally:
            for n in names:
                os.environ.pop(n, None)
                if saved[n] is not None:
                    os.environ[n] = saved[n]


if __name__ == "__main__":
    unittest.main()
