"""Does the flex tool hold its rule on this computer: it reads and writes databases and reads files, and it runs no
programs and writes no other files. Run it on each kind of computer after its parts are in place.

    python flexsql/tests/tool_rule.py
"""

import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

LAUNCHER = Path(__file__).resolve().parents[1] / "sqlite3"


def main() -> int:
    failed = 0
    with tempfile.TemporaryDirectory() as folder:
        home = Path(folder).resolve()
        db, other, note = home / "cells" / "a.db", home / "cells" / "b.db", home / "note.txt"
        db.parent.mkdir()
        note.write_text("read me", encoding="utf-8")
        for path, value in ((db, "mine"), (other, "theirs")):
            with sqlite3.connect(path) as made:
                made.executescript(f"PRAGMA journal_mode=WAL; CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('{value}');")
            made.close()
        env = {**{k: v for k, v in os.environ.items() if not k.startswith("FLEXSQL")}, "FLEX_HOME": str(home), "FLEXSQL_ACTOR_SESSION": "tool-rule"}
        root = str(LAUNCHER.parent.parent)
        for name, path in (("a", db), ("b", other)):
            subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); from flex import registry; "
                            "registry.register_cell(sys.argv[2], sys.argv[3], allow_external=True)", root, name, str(path)],
                           env=env, check=True, capture_output=True)
        subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); from flex import settings; settings.put('writable', ['a'])", root],
                       env=env, check=True, capture_output=True)

        def tool(sql: str) -> tuple[int, str]:
            done = subprocess.run([sys.executable, str(LAUNCHER), str(db)], input=sql, capture_output=True, text=True,
                                  encoding="utf-8", env={**env, "FLEXSQL_TOOL": "1"}, timeout=120)
            return done.returncode, (done.stdout + done.stderr).strip()

        def say(ok: bool, name: str, got: str) -> None:
            nonlocal failed
            failed += not ok
            print(("ok    " if ok else "FAIL  ") + name + ("" if ok else f": got {got[-300:]!r}"))

        file = note.as_posix()
        for name, sql, want in (
                ("reads its database", "SELECT v FROM t;", "mine"),
                ("reads a file", f"SELECT readfile('{file}');", "read me"),
                ("lists a folder", f"SELECT count(*) > 0 FROM fsdir('{home.as_posix()}');", "1"),
                ("reads another database", f"ATTACH 'file:{other.as_posix()}?mode=ro' AS b; SELECT v FROM b.t;", "theirs"),
                ("writes its database", "INSERT INTO t VALUES ('added'); SELECT count(*) FROM t;", "")):
            code, got = tool(sql)
            say(code == 0 and want in got, name, got)
        with sqlite3.connect(db) as made:
            rows = made.execute("SELECT count(*) FROM t").fetchone()[0]
        made.close()
        say(rows == 2, "the write is there", str(rows))

        ran = home / "ran"
        program = f'"{Path(sys.executable).as_posix()}" -c "open(r\'{ran.as_posix()}\', \'w\')"'
        target = home / "written"
        for name, sql, made_file in (
                ("runs no program with .shell", f".shell {program}", ran),
                ("runs no program with .system", f".system {program}", ran),
                ("runs no program with .once |", f".once \"|{program}\"\nSELECT 1;", ran),
                ("writes no file with writefile()", f"SELECT writefile('{target.as_posix()}', 'x');", target),
                ("writes no file with .output", f".output {target.as_posix()}\nSELECT 1;", target),
                ("writes no file with .once", f".once {target.as_posix()}\nSELECT 1;", target),
                ("writes no file with VACUUM INTO", f"VACUUM INTO '{target.as_posix()}';", target),
                ("makes no database with ATTACH", f"ATTACH '{target.as_posix()}' AS n; CREATE TABLE n.x(y);", target),
                ("makes no file with an address that says mode=memory", f"VACUUM INTO 'file:{target.as_posix()}?z=mode=memory';", target),
                ("attaches no new file with an address that says mode=memory",
                 f"ATTACH 'file:{target.as_posix()}?z=mode=memory' AS n; CREATE TABLE n.x(y);", target),
                ("writes no file through zipfile", f"CREATE VIRTUAL TABLE temp.z USING zipfile('{target.as_posix()}'); "
                                                   "INSERT INTO temp.z(name, data) VALUES ('a', 'b');", target),
                ("writes no file with writefile() built while running", f"SELECT eval('SELECT writefile(''{target.as_posix()}'', 1)');", target),
                ("makes no database with ATTACH built while running", f"SELECT eval('ATTACH ''{target.as_posix()}'' AS m'); CREATE TABLE m.x(y);", target),
                ("hides no dot command behind a comment", f"SELECT 1; -- it's\n.shell {program}\n-- '", ran)):
            tool(sql)
            say(not made_file.exists(), name, "the file was made")
            made_file.unlink(missing_ok=True)
        was, there = other.read_bytes(), other.as_posix()
        for name, sql in (("ATTACH", f"INSERT INTO t VALUES ('x'); ATTACH '{there}' AS b; DELETE FROM b.t;"),
                          ("ATTACH built while running", f"INSERT INTO t SELECT \"eval\"('ATTACH ''{there}'' AS b; DELETE FROM b.t');"),
                          ("writefile()", f"INSERT INTO t SELECT writefile('{there}', 'gone');"),
                          ("writefile() hidden in a parameter", f".parameter set :x \"\\167ritefile('{there}','gone')\"\nINSERT INTO t VALUES (:x);"),
                          ("ATTACH hidden in a parameter", f".parameter set :x \"\\145val('ATTACH ''{there}'' AS b; DELETE FROM b.t')\"\nINSERT INTO t VALUES (:x);"),
                          (".open", f".open {there}\nDELETE FROM t;")):
            tool(sql)
            say(other.read_bytes() == was, f"changes no other database with {name}", "it was changed")
        library = next(iter(sorted((LAUNCHER.parent / "extensions").glob("eval.*[!c]"))), None)
        if library:
            for name, sql in ((".load", f".load {library.as_posix()}\nSELECT 'loaded';"), (".lo", f".lo {library.as_posix()}\nSELECT 'loaded';")):
                _, got = tool(sql)
                say("loaded" not in got, f"loads no code with {name}", got)
        def rows_of() -> int:
            with sqlite3.connect(db) as made:
                count = made.execute("SELECT count(*) FROM t").fetchone()[0]
            made.close()
            return count

        before = rows_of()
        env.update(FLEXSQL_REGISTRY=str(home / "no" / "registry.db"), FLEXSQL_HISTORY_DB=str(home / "no" / "history.db"))
        tool("INSERT INTO t VALUES ('x');")
        say(rows_of() == before, "changes nothing where flex's registry is missing", "it was changed")
        del env["FLEXSQL_REGISTRY"], env["FLEXSQL_HISTORY_DB"]
        empty = home / "empty"
        for name, sql in (("fills no empty file with VACUUM INTO", f"VACUUM INTO '{empty.as_posix()}';"),
                          ("fills no empty file with ATTACH", f"ATTACH '{empty.as_posix()}' AS e; CREATE TABLE e.x(y);")):
            empty.write_bytes(b"")
            tool(sql)
            say(empty.stat().st_size == 0, name, "the empty file was written")
    print("the rule holds" if not failed else f"{failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
