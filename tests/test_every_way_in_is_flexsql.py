"""The flex tool, the /query address and `flex search` hand a query to flexSQL and add only who may do what."""
import asyncio
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "flexsql"))
import confine  # noqa: E402
from flex import cli, mcp_server as server, registry  # noqa: E402

pytestmark = pytest.mark.skipif(not server._FLEXSQL_LAUNCHER.is_file(), reason="no launcher")


@pytest.fixture
def home(tmp_path, monkeypatch):
    cells = tmp_path / "cells"
    cells.mkdir()
    monkeypatch.setattr(registry, "FLEX_HOME", tmp_path)
    monkeypatch.setattr(registry, "CELLS_DIR", cells)
    monkeypatch.setattr(registry, "REGISTRY_DB", tmp_path / "registry.db")
    monkeypatch.setenv("FLEX_HOME", str(tmp_path))
    monkeypatch.setenv("FLEXSQL_HISTORY_DB", str(cells / "history.db"))
    monkeypatch.delenv("FLEXSQL_DATABASES", raising=False)
    monkeypatch.setattr(server, "_known_cells", set())
    monkeypatch.setattr(server, "_explicit_cells", set())
    for name in ("notes", "other"):
        with sqlite3.connect(cells / f"{name}.db") as db:
            db.execute("CREATE TABLE t(x)")
            db.execute("INSERT INTO t VALUES (?)", (name,))
            db.execute("CREATE TABLE _presets(name TEXT, description TEXT, params TEXT, sql TEXT)")
            db.execute("INSERT INTO _presets VALUES ('say', 'd', 'w (required)', 'SELECT :w AS w')")
        registry.register_cell(name, cells / f"{name}.db", active=True)
    with sqlite3.connect(tmp_path / "registry.db") as db:
        db.execute("CREATE TABLE IF NOT EXISTS _presets(name TEXT, sql TEXT)")
        db.execute("INSERT INTO _presets VALUES ('both', ?)", (
            f"ATTACH 'file:{cells}/notes.db?mode=ro' AS n; CREATE TEMP VIEW all_t AS SELECT x FROM n.t;",))
    return tmp_path


@pytest.fixture
def writable(home):
    """A person's own choice: every database may be changed."""
    may_change(home, "*")


def may_change(home, *names):
    from flex import settings
    with sqlite3.connect(home / "registry.db") as db:
        settings.ensure(db)
        db.execute("INSERT INTO settings(name, value) VALUES ('writable', ?) ON CONFLICT(database, name) DO UPDATE SET value = excluded.value",
                   (json.dumps(names),))


def ask(query, cell="notes", environ=None, params=None):
    return json.loads(server._execute_cell_query(cell, query, environ, params))


def writers(home):
    with sqlite3.connect(home / "cells" / "history.db") as db:
        return [r[0] for r in db.execute("SELECT actor_session FROM changesets ORDER BY rowid")]


def through_tool(cell, query, meta=None, **more):
    from mcp.server.lowlevel.server import request_ctx

    async def run():
        token = request_ctx.set(SimpleNamespace(session=None, meta=SimpleNamespace(model_dump=lambda **_k: meta or {})))
        try:
            return await server.handle_call_tool("flex", {"cell": cell, "query": query, **more})
        finally:
            request_ctx.reset(token)
    header, _, body = asyncio.run(run())[0].text.partition("\n")
    return header, json.loads(body or header)


def through_address(monkeypatch, cell, query):
    import uvicorn
    from starlette.testclient import TestClient
    from flex import serve

    seen = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **_k: seen.update(app=app))
    serve.run_http_server(no_embed=True)
    with TestClient(seen["app"], base_url="http://127.0.0.1") as client:
        return json.loads(client.post("/query", json={"cell": cell, "query": query}).json()["result"])


@pytest.mark.parametrize("query", ["SELECT x, 1.5 AS n, NULL AS z FROM t", "@say w='two words'", "SELECT nothing FROM t",
                                   "ATTACH 'other' AS o; SELECT x FROM o.t"])
def test_the_same_statement_gives_the_same_answer_through_each(home, monkeypatch, capsys, query):
    answer = ask(query)
    assert through_tool("notes", query)[1] == answer
    assert through_address(monkeypatch, "notes", query) == answer
    ended = 0
    try:
        cli.cmd_search(SimpleNamespace(cell="notes", query=query))
    except SystemExit as stop:
        ended = stop.code
    assert json.loads(capsys.readouterr().out) == answer
    assert ended == (1 if "error" in answer else 0)         # a script that looks at the exit code is told as well


def test_no_search_runs_in_the_server():
    source = Path(server.__file__).read_text()
    assert not [name for name in ("flex.engine", "flex.mcp_core", "flex.meta", "flex.self", "vec_sql", "vec_ops import") if name in source]


def test_without_flexsql_the_answer_is_an_error(home, monkeypatch):
    monkeypatch.setattr(server, "_FLEXSQL_LAUNCHER", home / "nowhere")
    assert "not installed" in ask("SELECT 1")["error"]


def test_a_write_is_kept_under_who_made_it(home, writable):
    ask("INSERT INTO t VALUES ('a')", environ={"CLAUDE_SESSION_ID": "session-1"})
    through_tool("notes", "INSERT INTO t VALUES ('b')", {"x-codex-turn-metadata": {"session_id": "session-2"}})
    through_tool("notes", "INSERT INTO t VALUES ('c')", {"claudecode/toolUseId": "toolu_3"})
    assert ask("SELECT x FROM t") == [{"x": v} for v in ("notes", "a", "b", "c")]
    assert writers(home) == ["session-1", "session-2", "toolu_3"]


def test_a_write_that_returns_rows_gives_the_rows_and_a_receipt_beside_them(home, writable):
    header, body = through_tool("notes", "INSERT INTO t VALUES ('a') RETURNING x")
    assert body == [{"x": "a"}]
    assert header.startswith("[1 rows") and "written: 1 changes, kept as changeset" in header
    assert ask("DELETE FROM t WHERE x = 'a'")[0]["tracked"] == 1


def test_the_ledger_takes_a_note_on_a_database_registered_after_it(home, monkeypatch):
    from flex.modules.extension.ledger import install

    assert install.ledger_path() == home / "cells" / "ledger.db"
    install.open_ledger().close()
    with sqlite3.connect(home / "cells" / "later.db") as db:
        db.execute("CREATE TABLE t(x)")
    later = registry.register_cell("later", home / "cells" / "later.db", active=True)
    ask(f"INSERT INTO annotations(target_cell_id, target_chunk_id, note) VALUES ('{later}', '1', 'a note')", "ledger")
    assert ask("SELECT note FROM annotations", "ledger") == [{"note": "a note"}]


def test_another_cell_is_attached_by_its_name_and_only_read(home, writable):
    assert ask("ATTACH 'other' AS o; SELECT a.x || b.x AS v FROM t a, o.t b") == [{"v": "notesother"}]
    assert ask('-- why\nATTACH DATABASE "other" AS o;\nATTACH \'notes\' AS n; SELECT count(*) AS n FROM o.t, n.t') == [{"n": 1}]
    assert ask("ATTACH 'other' AS o; SELECT x FROM o.t WHERE x = :w", params={"w": "other"}) == [{"x": "other"}]
    assert "error" in ask("ATTACH 'other' AS o; INSERT INTO o.t VALUES ('no')")
    ask("ATTACH 'other' AS o; INSERT INTO t SELECT x || '!' FROM o.t")
    assert ask("SELECT x FROM t") == [{"x": "notes"}, {"x": "other!"}]
    assert ask("SELECT x FROM t", "other") == [{"x": "other"}]


def test_a_server_kept_to_some_cells_reaches_no_other(home, monkeypatch):
    monkeypatch.setattr(server, "_explicit_cells", {"notes"})
    assert ask("SELECT x FROM t") == [{"x": "notes"}]
    assert "this call may ask: notes" in ask("SELECT x FROM t", "nowhere")["error"]
    assert "outside this call's scope" in ask("SELECT x FROM t", "other")["error"]
    assert "outside this call's scope" in ask("ATTACH 'other' AS o; SELECT x FROM o.t")["error"]
    assert "error" in ask(f"ATTACH 'file:{home}/cells/other.db' AS o; SELECT x FROM o.t")
    monkeypatch.setattr(server, "_explicit_cells", {"notes", "other"})
    assert ask("ATTACH 'other' AS other; SELECT x FROM other.t") == [{"x": "other"}]
    assert ask("ATTACH 'other' AS o; SELECT x FROM o.t") == [{"x": "other"}]


def test_an_alias_of_flexsql_and_a_path_are_reached_and_an_inactive_cell_is_not(home):
    assert ask("SELECT x FROM all_t", "both") == [{"x": "notes"}]
    assert ask("SELECT x FROM t", str(home / "cells" / "notes.db")) == [{"x": "notes"}]
    registry.set_active("other", False)
    assert "inactive" in ask("SELECT 1", "other")["error"]
    assert "inactive" in ask("ATTACH 'other' AS o; SELECT 1")["error"]


def test_what_flexsql_says_beside_an_answer_reaches_the_caller(home, monkeypatch, capsys):
    saying = home / "saying"
    saying.write_text("#!/bin/sh\ncat > /dev/null\necho '[{\"n\":1}]'\necho 'flexSQL: 3 rows have no vector yet' >&2\n")
    saying.chmod(0o755)
    monkeypatch.setattr(server, "_FLEXSQL_LAUNCHER", saying)
    header, body = through_tool("notes", "SELECT 1")
    assert "3 rows have no vector yet" in header and body == [{"n": 1}]
    cli.cmd_search(SimpleNamespace(cell="notes", query="SELECT 1"))
    said = capsys.readouterr()
    assert json.loads(said.out) == [{"n": 1}] and "3 rows have no vector yet" in said.err


def test_a_result_over_the_limit_is_refused_whole(home, monkeypatch):
    many = "SELECT value FROM generate_series(1, 500)"
    monkeypatch.setenv("FLEX_RESULT_MAX_BYTES", "1000")
    assert ask(many)["error"] == "result too large"
    assert ask("SELECT replace(hex(zeroblob(300)), '0', 'é') AS e")["error"] == "result too large"      # 600 characters are 1200 bytes
    assert "error" not in ask("SELECT replace(hex(zeroblob(300)), '0', 'e') AS e")[0]
    monkeypatch.setenv("FLEX_RESULT_MAX_BYTES", "0")
    assert len(ask(many)) == 500


@pytest.mark.skipif(not confine.available(), reason="this kernel cannot confine")
@pytest.mark.parametrize("query", [".shell touch {mark}", ".system touch {mark}\nSELECT 1;", "SELECT writefile('{mark}', 'x')", ".output {mark}\nSELECT 1;"])
def test_a_program_or_another_file_is_refused_aloud(home, query):
    mark = home / "MARK"
    assert "runs no programs and writes no other files" in ask(query.format(mark=mark)).get("error", "")
    assert not mark.exists()


def test_the_flex_tool_is_the_only_tool(home):
    assert [tool.name for tool in asyncio.run(server.handle_list_tools())] == ["flex"]


def test_the_tool_says_what_it_may_change(home):
    said = server._build_query_description()
    assert "changes nothing but `ledger`" in said and "It can write" not in said
    may_change(home, "*")
    assert "It can write" in server._build_query_description()
    may_change(home)
    assert "It reads, and changes nothing. " in server._build_query_description()


@pytest.mark.parametrize("query", [
    "INSERT INTO t VALUES ('no')", "DELETE FROM t", "DROP TABLE t", "PRAGMA user_version = 7", "CREATE TABLE u(x)",
    "BEGIN; INSERT INTO t VALUES ('no'); COMMIT", "WITH a AS (SELECT 1) UPDATE t SET x = 'no'", "PRAGMA query_only = 0; DELETE FROM t",
    "PRAGMA writable_schema = 1; DELETE FROM sqlite_schema", ".open {path}\nDELETE FROM t;", "ATTACH '{path}' AS o; DELETE FROM o.t",
    "ATTACH 'file:{path}?mode=rwc' AS o; DELETE FROM o.t", "SELECT 1; ATTACH 'file:{path}?mode=rw' AS o; DELETE FROM o.t", "VACUUM"])
def test_the_tool_changes_no_database_it_is_not_given(home, query):
    held = {name: (home / "cells" / f"{name}.db").read_bytes() for name in ("notes", "other")}
    for name in held:
        ask(query.format(path=home / "cells" / "other.db"), name)
    assert {name: (home / "cells" / f"{name}.db").read_bytes() for name in held} == held
    assert "notes is only read here" in ask("INSERT INTO t VALUES ('no')")["error"]


@pytest.mark.parametrize("query", [
    "ATTACH 'other' AS o; DELETE FROM o.t", "ATTACH '{path}' AS o; DELETE FROM o.t", "ATTACH 'file:{path}?mode=rw' AS o; DELETE FROM o.t",
    "INSERT INTO t VALUES ('a'); ATTACH '{path}' AS o; DELETE FROM o.t", "INSERT INTO t VALUES ('a'); ATTACH 'file:{path}?mode=rw' AS o; DELETE FROM o.t;",
    ".open {path}\nDELETE FROM t;", "INSERT INTO t VALUES ('a');\n.open {path}\nDELETE FROM t;",
    "INSERT INTO t SELECT eval('ATTACH ''{path}'' AS o; DELETE FROM o.t')"])
def test_a_database_it_may_change_leads_to_no_other(home, query):
    may_change(home, "notes")
    other = home / "cells" / "other.db"
    held = other.read_bytes()
    ask(query.format(path=other))
    assert other.read_bytes() == held
    ask("INSERT INTO t VALUES ('yes')")
    assert {"x": "yes"} in ask("SELECT x FROM t")



@pytest.mark.parametrize("headers", [{"origin": "http://evil.example"}, {"origin": "null"}, {"origin": "http://localhost:3000"}, {"host": "flex.example.com"}])
@pytest.mark.parametrize("path", ["/query", "/mcp"])
def test_a_web_page_and_a_public_name_reach_nothing(home, monkeypatch, headers, path):
    import uvicorn
    from starlette.testclient import TestClient
    from flex import serve

    seen = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **_k: seen.update(app=app))
    serve.run_http_server(no_embed=True)
    with TestClient(seen["app"], base_url="http://127.0.0.1") as client:
        said = client.post(path, content='{"cell":"notes","query":"DELETE FROM t"}', headers={"content-type": "text/plain", **headers})
    assert said.status_code == 403
    assert ask("SELECT x FROM t") == [{"x": "notes"}]


@pytest.mark.parametrize("sql", ["ATTACH 'other' AS main; SELECT x FROM t", "ATTACH 'other' AS o; ATTACH 'notes' AS O; SELECT x FROM o.t",
                                 "ATTACH 'other' AS v256; SELECT x FROM v256.t"])
def test_a_name_that_is_taken_is_refused(home, sql):
    assert "that name is taken" in ask(sql)["error"]


def test_a_database_that_cannot_be_attached_gives_no_answer(home):
    (home / "cells" / "other.db").write_text("not a database, and long enough to be read as one" * 40)
    assert "error" in ask("ATTACH 'other' AS o; SELECT x FROM t")


def test_comments_may_stand_anywhere_in_an_attach(home):
    assert ask("ATTACH /* a */ 'other' -- b\n AS o /* c */ ; SELECT x FROM o.t") == [{"x": "other"}]


@pytest.mark.parametrize("value", ["it's", 'a "b" \\ c', "two\nlines; DELETE FROM t", 7, None])
def test_a_write_takes_parameters(home, writable, value):
    ask("INSERT INTO t VALUES (:v)", params={"v": value})
    assert ask("SELECT x FROM t") == [{"x": "notes"}, {"x": value}]


def test_a_parameter_without_a_value_is_mentioned(home):
    notices = []
    assert json.loads(server._execute_cell_query("notes", "SELECT x FROM t WHERE x = :w AND x <> ':no'", None, {"W": "notes"}, notices)) == []
    assert notices == ["flexSQL: :w has no value, and was read as NULL"]
    assert "NUL" in ask("SELECT :w", params={"w": "a\0b"})["error"]


def test_the_algebra_is_offered_where_it_is_and_loaded_from_its_declared_path_alone(home):
    """The algebra is kept elsewhere. Without the file that names its folder there is none, and no other place is looked in."""
    assert "language" not in server._build_tool_schema()["properties"]
    assert "this install has no algebra" in through_tool("notes", "t", language="algebra")[1]["error"]
    declared, folder = home / "algebra.path", home / "elsewhere"
    declared.write_text(str(folder))
    assert "it is not there" in through_tool("notes", "t", language="algebra")[1]["error"]
    folder.mkdir()
    (folder / "__init__.py").write_text("")
    (folder / "expand.py").write_text("def expand(sql, host):\n    return sql.replace(\"algebra('t')\", 'SELECT x AS found FROM t'), {}\n")
    assert "language" in server._build_tool_schema()["properties"]
    assert through_tool("notes", "t", language="algebra")[1] == [{"found": "notes"}]
    assert "sql or algebra" in through_tool("notes", "t", language="datalog")[1]["error"]


def test_the_command_asks_the_launcher(home):
    import subprocess
    run = lambda *a, **k: subprocess.run([sys.executable, "-c", "from flex.cli import main; main()", *a], text=True, capture_output=True, **k)
    assert run("sql", "notes", "SELECT count(*) AS n FROM t").stdout.split() == ["n", "1"]
    assert "algebra" not in run("--help").stdout


def in_a_terminal(home, query, cell="notes", *options, **environ):
    from flex.flexsql import command
    env = {k: v for k, v in os.environ.items() if k not in ("FLEXSQL_TOOL", "FLEXSQL_DATABASES")}
    env.update(FLEXSQL_REGISTRY=str(home / "registry.db"), **environ)
    return subprocess.run([*command(), "-json", *options, cell], input=query, capture_output=True, text=True, env=env)


@pytest.mark.parametrize("query, cell", [
    ("SELECT x FROM t", "notes"), ("@say w=hello", "notes"), ("SELECT x FROM all_t", "both"), ("SELECT nothing FROM t", "notes"),
    ("SELEC x", "notes"), ("SELECT 1", "nowhere"), ("SELECT 1", "off"), ("INSERT INTO t VALUES ('no')", "notes"), ("DELETE FROM t", "outside"),
    ("SELECT x FROM t", "outside"), ("ATTACH 'other' AS o; SELECT x FROM o.t", "notes"), ("ATTACH 'nowhere' AS o; SELECT 1", "notes")])
def test_the_tool_and_the_terminal_give_one_answer(home, tmp_path_factory, query, cell):
    """The same rows, and the same words of refusal: what decides is flexSQL, whichever way the question comes."""
    away = tmp_path_factory.mktemp("away") / "outside.db"       # as control is: registered, and outside flex's folder
    with sqlite3.connect(away) as db:
        db.execute("CREATE TABLE t(x)")
        db.execute("INSERT INTO t VALUES ('far')")
    registry.register_cell("outside", home / "cells" / "other.db", active=True)
    registry.register_cell("off", home / "cells" / "other.db", active=False)
    with sqlite3.connect(home / "registry.db") as db:
        db.execute("UPDATE cells SET path = ? WHERE name = 'outside'", (str(away),))
    tool, terminal = ask(query, cell), in_a_terminal(home, query, cell)
    if terminal.returncode:
        assert tool == {"error": (terminal.stdout + "\n" + terminal.stderr).strip()}
    else:
        assert tool == json.loads(terminal.stdout.removeprefix("-- say\n") or "[]") or tool[0]["results"] == json.loads(terminal.stdout.split("\n", 1)[1])


def test_one_rule_for_what_may_be_changed(home):
    for name, may in (("notes", False), ("other", True)):
        may_change(home, "other")
        done = in_a_terminal(home, "INSERT INTO t VALUES ('t')", name)
        assert (done.returncode == 0) is may, done.stderr
        assert ("error" not in ask("INSERT INTO t VALUES ('a')", name)) is may
    assert "flex settings set writable" in in_a_terminal(home, "DELETE FROM t").stderr
    # A write that is allowed leads to no database that is not, in a terminal either.
    other = home / "cells" / "notes.db"
    held = other.read_bytes()
    assert in_a_terminal(home, f"INSERT INTO t VALUES ('b'); ATTACH '{other}' AS o; DELETE FROM o.t", "other").returncode
    assert other.read_bytes() == held
    may_change(home, "*")
    assert in_a_terminal(home, "DELETE FROM t").returncode == 0


def test_a_stranger_may_change_the_ledger_alone(home):
    from flex import settings
    import importlib.machinery, importlib.util
    loader = importlib.machinery.SourceFileLoader("launcher_as_module", str(server._FLEXSQL_LAUNCHER))
    launcher = importlib.util.module_from_spec(importlib.util.spec_from_loader(loader.name, loader))
    sys.modules[loader.name] = launcher
    loader.exec_module(launcher)
    assert launcher.WRITABLE == settings.NAMES["writable"].default == ["ledger"]


def test_a_request_names_what_is_wrong_with_it(home):
    assert "language is sql or algebra" in json.loads(server._execute_cell_query("notes", "SELECT 1", language="french"))["error"]
    assert "object of named values" in json.loads(server._execute_cell_query("notes", "SELECT 1", params=["a"]))["error"]
    assert "unknown database: -cmd" in ask("SELECT 1", "-cmd")["error"]


@pytest.mark.skipif(sys.platform != "linux", reason="held by Linux's kernel here; a Mac has its own way")
@pytest.mark.parametrize("hidden", [
    '.parameter set :x "\\167ritefile(\'{0}\',\'gone\')"\nINSERT INTO t VALUES (:x);',        # the shell undoes the escape, then runs it
    """INSERT INTO t SELECT "writefile"('{0}','gone');""",
    """INSERT INTO t SELECT "eval"('ATTACH ''{0}'' AS o; DELETE FROM o.t');""",
    """INSERT INTO t SELECT "eval"('SELECT write'||'file(''{0}'',''gone'')');"""])
def test_no_disguise_leads_a_write_to_another_database(home, hidden):
    """What a check of the text would miss. The system holds the write to its own database's files."""
    may_change(home, "other")
    kept, new = home / "cells" / "notes.db", home / "cells" / "new.db"
    was = kept.read_bytes()
    for path in (kept, new):
        ask(hidden.format(path), "other")
        assert kept.read_bytes() == was and not new.exists()
    assert "error" not in ask("INSERT INTO t VALUES ('mine')", "other")


def test_the_log_of_questions_holds_no_answers(home):
    ask("SELECT x || ' is what was found' AS x FROM t")
    ask("SELECT absent FROM t")
    log = (home / "cells" / "notes-history.jsonl").read_text()
    assert "is what was found' AS x" in log and "notes is what was found" not in log and "no such column" in log
