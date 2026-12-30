"""Does flexSQL write and search on this computer? Run it on each kind of computer after its parts are in place.

    python3 flexsql/tests/platform_smoke.py

It uses a throwaway FLEX_HOME and database, and the launcher exactly as a caller would."""

import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

LAUNCHER = Path(__file__).resolve().parents[1] / "sqlite3"

ROWS = (("backup", "the nightly backup did not run because the cron line pointed at an old folder"),
        ("cafe", "the caf\u00e9 menu shows \u2713 beside \u65e5\u672c\u8a9e dishes"),
        ("cart", "the gift card total was rounded twice at checkout"),
        ("footer", "the newsletter signup form now sits in the page footer"))


def main() -> int:
    failed = 0
    with tempfile.TemporaryDirectory() as folder:
        home = Path(folder)
        db = home / "smoke.db"
        sqlite3.connect(db).execute("PRAGMA user_version=1").connection.close()
        root = str(LAUNCHER.parent.parent)
        made = subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); from flex import registry, settings; "
                               "registry.register_cell('smoke', sys.argv[2], allow_external=True); settings.put('writable', ['smoke'])", root, str(db)],
                              env={**os.environ, "FLEX_HOME": str(home)}, capture_output=True, text=True)
        if made.returncode:
            print("FAIL  making a registry: " + made.stderr.strip()[-600:])
            return 1
        env = {**os.environ, "FLEX_HOME": str(home), "FLEXSQL_ACTOR_SESSION": "platform-smoke"}
        env.pop("FLEXSQL_TOOL", None)

        def ask(sql: str, *options: str) -> str:
            done = subprocess.run([sys.executable, str(LAUNCHER), *options, str(db)], input=sql,
                                  capture_output=True, text=True, encoding="utf-8", env=env, timeout=600)
            if done.returncode:
                raise RuntimeError((done.stderr or done.stdout).strip()[-600:])
            return done.stdout.strip()

        def check(name: str, sql: str, want: str, *options: str) -> None:
            nonlocal failed
            try:
                got = ask(sql, *options)
                ok = want in got
            except Exception as error:  # noqa: BLE001
                got, ok = str(error), False
            failed += not ok
            print(("ok    " if ok else "FAIL  ") + name + ("" if ok else f": wanted {want!r}, got {got[-600:]!r}"))

        rows = ",".join(f"('{i}','{text}')" for i, text in ROWS)
        check("a tracked write", "CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);"
              "CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT);"
              "INSERT INTO _meta VALUES('vec:search','sqlite-vec'),('vec:model','nomic-v1.5-fp32');"
              f"INSERT INTO _raw_chunks(id, content) VALUES {rows};"
              "CREATE VIRTUAL TABLE chunks_fts USING fts5(content, content='_raw_chunks', content_rowid='rowid');"
              "INSERT INTO chunks_fts(chunks_fts) VALUES('rebuild');", "")
        check("words", "SELECT id FROM keyword('gift card');", "cart", "-readonly")
        check("any language", "SELECT content FROM _raw_chunks WHERE id = 'cafe';", "\u65e5\u672c\u8a9e", "-readonly")
        check("files add-on", "SELECT count(*) > 0 FROM fsdir('.');", "1", "-readonly")
        check("eval add-on", "SELECT eval('SELECT 41+1');", "42", "-readonly")
        check("vector add-on", "SELECT vec_version();", "v0.1", "-readonly")
        check("the model embeds", "UPDATE _raw_chunks SET embedding = llm_embed_generate('search_document: ' || content);", "")
        check("every row has a vector", "SELECT count(*) FROM _raw_chunks WHERE length(embedding) = 3072;", "4", "-readonly")
        check("meaning", "SELECT v.id FROM vec_ops('similar:the backup job was broken pool:1') AS v;", "backup", "-readonly")
    print("passed" if not failed else f"{failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
