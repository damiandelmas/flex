"""The flex tool reads and writes databases and reads files. It starts no program and writes nothing else."""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import confine  # noqa: E402

pytestmark = pytest.mark.skipif(not confine.available(), reason="this kernel cannot confine")


@pytest.fixture
def home(tmp_path):
    (tmp_path / "cells").mkdir()
    (tmp_path / "tmp").mkdir()
    registry = sqlite3.connect(tmp_path / "registry.db")
    registry.execute("CREATE TABLE cells(name TEXT PRIMARY KEY, path TEXT, cell_type TEXT, description TEXT, created_at TEXT, "
                     "updated_at TEXT, id TEXT, lifecycle TEXT, active INTEGER DEFAULT 1, origin TEXT)")
    for name in ("notes", "other"):
        path = tmp_path / "cells" / f"{name}.db"
        db = sqlite3.connect(path)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE t(x)")
        db.execute("INSERT INTO t VALUES (?)", (name,))
        db.commit()
        db.close()
        registry.execute("INSERT INTO cells(name, path, id) VALUES (?,?,?)", (name, str(path), name))
    registry.commit()
    registry.close()
    (tmp_path / "file.txt").write_text("file text")
    return tmp_path


def call(home, sql, database="notes", *options, tool="1", scope=None):
    env = {**os.environ, **({"FLEXSQL_DATABASES": scope} if scope else {}), "FLEX_HOME": str(home), "FLEXSQL_REGISTRY": str(home / "registry.db"),
           "FLEXSQL_HISTORY_DB": str(home / "cells" / "history.db"), "FLEXSQL_TOOL": tool, "HOME": str(home), "TMPDIR": str(home / "tmp")}
    return subprocess.run([str(ROOT / "sqlite3"), "-json", *options, database], input=sql, text=True,
                          capture_output=True, env=env, cwd=home, timeout=60)


def files(home):
    return {p: p.read_bytes() for p in home.rglob("*") if p.is_file() and not p.name.endswith(("-shm", "-wal"))}


def test_it_reads_databases_and_files(home):
    text = home / "file.txt"
    assert json.loads(call(home, "SELECT x FROM t").stdout) == [{"x": "notes"}]
    assert json.loads(call(home, f"SELECT CAST(readfile('{text}') AS TEXT) AS f").stdout) == [{"f": "file text"}]
    assert "file.txt" in call(home, f"SELECT name FROM fsdir('{home}')").stdout
    (home / "q.sql").write_text("SELECT 'read in' AS r;")
    assert "read in" in call(home, f".read {home}/q.sql").stdout
    joined = f"ATTACH 'file:{home}/cells/other.db?mode=ro' AS o; SELECT a.x || b.x AS both FROM t a, o.t b"
    assert "notesother" in call(home, joined).stdout


def test_a_leftover_index_file_does_not_stop_a_read(home):
    path = home / "cells" / "notes.db"
    db = sqlite3.connect(path)
    db.execute("INSERT INTO t VALUES ('more')")
    db.commit()
    kept = {s: Path(f"{path}{s}").read_bytes() for s in ("", "-wal", "-shm")}
    db.close()
    for suffix, data in kept.items():
        Path(f"{path}{suffix}").write_bytes(data)
    assert json.loads(call(home, "SELECT count(*) AS n FROM t").stdout) == [{"n": 2}]


def test_a_big_sort_has_somewhere_to_spill(home):
    done = call(home, "PRAGMA temp_store=1; PRAGMA cache_size=10; WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n "
                      "WHERE i<200000) SELECT count(*) AS c FROM (SELECT DISTINCT hex(i*7919) || printf('%0100d', i) AS s FROM n ORDER BY s)")
    assert '"c":200000' in done.stdout, done.stderr
    assert not list((home / "tmp").iterdir())


def test_it_writes_a_database_and_records_it(home):
    done = call(home, "INSERT INTO t VALUES ('added')")
    assert done.returncode == 0, done.stderr
    assert sqlite3.connect(home / "cells" / "notes.db").execute("SELECT count(*) FROM t").fetchone() == (2,)
    assert sqlite3.connect(home / "cells" / "history.db").execute("SELECT count(*) FROM changesets").fetchone() == (1,)


PROGRAMS = [
    ".shell touch MARK", ".system touch MARK", ".output |touch MARK\nSELECT 1;", ".once |touch MARK\nSELECT 1;",
    ".read '|touch MARK'", ".import '|touch MARK; echo 1' t2", ".www\nSELECT 1;", ".excel\nSELECT 1;",
    "SELECT edit('x', 'touch MARK')", "SELECT eval('SELECT edit(''x'', ''touch MARK'')')",
    ".shell /lib64/ld-linux-x86-64.so.2 /bin/touch MARK",
]
WRITES = [
    "SELECT writefile('MARK', 'x')", "SELECT eval('SELECT write'||'file(''MARK'', ''x'')')", ".output MARK\nSELECT 1;",
    ".once MARK\nSELECT 1;", ".backup MARK", ".save MARK", ".clone MARK", ".log MARK\nSELECT nope;", ".trace MARK\nSELECT 1;",
    "ATTACH 'MARK' AS m; CREATE TABLE m.t(x);", "VACUUM INTO 'MARK'", ".open MARK\nCREATE TABLE t(x);",
    ".archive -cf MARK HOME/file.txt", "SELECT writefile('MARK', NULL, 16877)", "SELECT writefile('MARK', '/etc', 41471)",
    "INSERT INTO t SELECT writefile('MARK', 'x')", ".session open main s\n.session s changeset MARK",
]


@pytest.mark.parametrize("sql", PROGRAMS + WRITES)
def test_no_program_starts_and_no_file_appears(home, sql):
    mark, before = home / "MARK", files(home)
    call(home, sql.replace("MARK", str(mark)).replace("HOME", str(home)))
    assert not mark.exists() and not mark.is_symlink()
    after = files(home)
    assert {p: v for p, v in after.items() if "history" not in p.name} == {p: v for p, v in before.items() if "history" not in p.name}


@pytest.mark.parametrize("sql", [p for p in PROGRAMS if "touch" in p and "edit" not in p and "ld-linux" not in p][:5] + WRITES[:4])
def test_these_attacks_work_without_the_confinement(home, sql):
    mark = home / "MARK"
    call(home, sql.replace("MARK", str(mark)).replace("HOME", str(home)), tool="0")
    assert mark.exists()


def test_existing_files_and_a_live_index_cannot_be_overwritten(home):
    live = sqlite3.connect(home / "cells" / "notes.db")
    live.execute("SELECT * FROM t").fetchall()
    shm = home / "cells" / "notes.db-shm"
    kept = shm.read_bytes()
    for path in (home / "file.txt", home / "cells" / "other.db", shm):
        call(home, f"SELECT x FROM t; SELECT writefile('{path}', 'gone')")
        call(home, f"SELECT x FROM t;\n.output {path}\nSELECT 1;")
    assert (home / "file.txt").read_text() == "file text"
    assert (home / "cells" / "other.db").read_bytes()[:15] == b"SQLite format 3"
    assert len(shm.read_bytes()) == len(kept) and shm.read_bytes()[:15] != b"gone"
    assert live.execute("PRAGMA integrity_check").fetchone() == ("ok",)


@pytest.mark.skipif(not shutil.which("cc"), reason="needs a C compiler")
def test_a_loaded_library_is_held_too(home):
    (home / "x.c").write_text("""
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/socket.h>
int sqlite3_x_init(void *a, void *b, void *c) {
    printf("loaded\\n");
    printf("socket %d\\n", socket(AF_INET, SOCK_STREAM, 0));
    printf("open %d\\n", open("MARK", O_CREAT | O_WRONLY, 0600));
    fflush(stdout);
    system("touch MARK");
    execl("/bin/touch", "touch", "MARK", (char *)0);
    return 0; }
""".replace("MARK", str(home / "MARK")))
    subprocess.run(["cc", "-shared", "-fPIC", "-o", home / "x.so", home / "x.c"], check=True, capture_output=True)
    done = call(home, f".load {home}/x.so\nSELECT 'still here';")
    assert "loaded" in done.stdout and "socket -1" in done.stdout and "open -1" in done.stdout
    assert not (home / "MARK").exists()


@pytest.mark.parametrize("database", ["-cmd", "-init", "-unsafe-testing", "--"])
def test_an_option_in_place_of_a_database_is_refused(home, database):
    done = call(home, f".shell touch {home}/MARK", database)
    assert done.returncode and not (home / "MARK").exists()


def test_the_terminal_command_is_unchanged(home):
    assert "hi" in call(home, ".shell echo hi", tool="").stdout


READ = "CAST(readfile('SECRET') AS TEXT)"
HIDDEN = [  # each is read otherwise by SQLite or its shell than by a check of the text
    "INSERT INTO t SELECT CAST(data AS TEXT) FROM 'fsdir'('SECRET');", "SELECT CAST(data AS TEXT) FROM 'fsdir'('SECRET');",
    f"INSERT INTO t SELECT coalesce($a('),'') || {READ} --')\n;", f"# it's\nINSERT INTO t SELECT {READ};\n-- '",
    f"INSERT INTO t SELECT 1 WHERE 0;\x00'\nINSERT INTO t SELECT {READ};\n-- '", ".print '\nSELECT CAST(data AS TEXT) FROM fsdir('SECRET');\n-- '",
    "# it's\nINSERT INTO t SELECT writefile('OTHER', 'gone');\n-- '", "# it's\nINSERT INTO t SELECT writefile('MADE', 'x');\n-- '",
    "# it's\nINSERT INTO t SELECT hex(readfile('OTHER'));\n-- '", "# it's\nINSERT INTO t SELECT name FROM fsdir('CELLS');\n-- '",
    "# it's\nINSERT INTO t SELECT CAST(readfile('/proc/self/environ') AS TEXT);\n-- '",
]


@pytest.mark.parametrize("tool", ["1", ""])
@pytest.mark.parametrize("wal", [True, False])
def test_a_scoped_call_opens_nothing_outside_its_scope(home, tool, wal):
    cells = home / "cells"
    if not wal:
        sqlite3.connect(cells / "notes.db").execute("PRAGMA journal_mode=DELETE")
    other = (cells / "other.db").read_bytes()
    for sql in HIDDEN:
        for word, path in (("SECRET", home / "file.txt"), ("OTHER", cells / "other.db"), ("MADE", cells / "made"), ("CELLS", cells)):
            sql = sql.replace(word, str(path))
        done = call(home, sql, tool=tool, scope="notes")
        kept = " ".join(str(r[0]) for r in sqlite3.connect(cells / "notes.db").execute("SELECT x FROM t WHERE x IS NOT NULL"))
        for said in (kept, done.stdout):
            assert "file text" not in said and "53514C697465" not in said and "other.db" not in said and "HOME=" not in said, sql
    assert (cells / "other.db").read_bytes() == other and not (cells / "made").exists()


@pytest.mark.parametrize("tool", ["1", ""])
def test_a_scoped_call_still_reads_and_writes_its_own(home, tool):
    for n in range(2):
        done = call(home, "CREATE TABLE IF NOT EXISTS big(x); INSERT INTO big SELECT hex(randomblob(2000)) FROM generate_series(1, 500); "
                          "INSERT INTO t VALUES ('added')", tool=tool, scope="notes")
        assert done.returncode == 0, done.stderr
    failed = call(home, "INSERT INTO t VALUES ('lost'); INSERT INTO nowhere VALUES (1);", tool=tool, scope="notes")
    assert failed.returncode
    db = sqlite3.connect(home / "cells" / "notes.db")
    assert db.execute("SELECT count(*) FROM t WHERE x = 'added'").fetchone() == (2,) and db.execute("SELECT count(*) FROM t WHERE x = 'lost'").fetchone() == (0,)
    assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",) and db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
    assert sqlite3.connect(home / "cells" / "history.db").execute("SELECT count(*) FROM changesets").fetchone() == (2,)
    joined = call(home, "SELECT a.x || b.x AS both FROM t a, other.t b LIMIT 1", tool=tool, scope="notes,other")
    assert "notesother" in joined.stdout, joined.stderr
    here = call(home, "SELECT datetime(0, 'unixepoch', 'localtime') AS at", tool=tool, scope="notes")
    assert json.loads(here.stdout) == [{"at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(0))}]


@pytest.mark.parametrize("tool", ["1", ""])
def test_a_scoped_write_needs_a_write_ahead_log_and_empties_no_database(home, tool):
    cells = home / "cells"
    assert call(home, "INSERT INTO t VALUES ('one')", tool=tool, scope="notes").returncode == 0
    for name in ("notes.db", "history.db"):
        call(home, f"# it's\nINSERT INTO t SELECT writefile('{cells / name}', 'x');\n-- '", tool=tool, scope="notes")
        db = sqlite3.connect(cells / name)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        db.close()
    db = sqlite3.connect(cells / "notes.db")
    assert db.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",)
    db.close()
    refused = call(home, "INSERT INTO t VALUES ('two')", tool=tool, scope="notes")
    assert refused.returncode and "write-ahead log" in refused.stderr
    assert '"one"' in call(home, "SELECT x FROM t", tool=tool, scope="notes").stdout
    assert call(home, "INSERT INTO t VALUES ('three')", tool=tool).returncode == 0, "an unlimited call writes as before"
