from contextlib import contextmanager
import asyncio
import json
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace


def test_token_header_counts_mutation_results():
    from flex.mcp_server import _token_header

    rows, _tokens, header = _token_header(json.dumps({
        "status": "ok",
        "operation": "insert",
        "results": [{"annotation_id": "a1"}],
    }))

    assert rows == 1
    assert header.startswith("[1 rows,")


def test_init_reports_nothing_to_warm(monkeypatch):
    from flex import mcp_server

    monkeypatch.setattr(mcp_server, "_known_cells", set())
    monkeypatch.setattr(mcp_server, "_explicit_cells", set())

    mcp_server.init(["claude_code"], active_names=["claude_code"], warm=False)

    assert mcp_server._known_cells == {"claude_code"}
    assert mcp_server._explicit_cells == set()
    # Similarity is scored by SQL: there is nothing to warm, deferred or not.
    warmup = mcp_server.get_warmup_state()
    assert warmup["status"] == "not-needed"
    assert warmup["total"] == 0
    assert warmup["completed"] == 0
    assert warmup["vec_cached_cells"] == []


def test_init_explicit_cells_enable_cell_restriction(monkeypatch):
    from flex import mcp_server

    monkeypatch.setattr(mcp_server, "_known_cells", set())
    monkeypatch.setattr(mcp_server, "_explicit_cells", set())

    mcp_server.init(
        ["claude_code"],
        active_names=["claude_code"],
        warm=False,
        restrict_to_cells=True,
    )

    assert mcp_server._known_cells == {"claude_code"}
    assert mcp_server._explicit_cells == {"claude_code"}


def test_tool_schema_reads_each_cell_once(monkeypatch):
    from flex import mcp_server

    opened = []

    class FakeRows:
        def fetchall(self):
            return []

    class FakeDB:
        def execute(self, _sql):
            return FakeRows()

    @contextmanager
    def fake_get_cell(_name):
        opened.append(_name)
        yield FakeDB()

    monkeypatch.setattr(mcp_server, "_known_cells", {"claude_code"})
    monkeypatch.setattr(mcp_server, "get_cell", fake_get_cell)
    monkeypatch.setattr(mcp_server, "get_meta", lambda _db, _key: "Claude Code cell")

    schema = mcp_server._build_tool_schema()

    assert schema["properties"]["database"]["examples"] == ["claude_code"]
    assert "enum" not in schema["properties"]["database"]
    assert opened == ["claude_code"]


def test_lists_canonical_flex_tool_without_legacy_alias():
    from flex import mcp_server

    tools = asyncio.run(mcp_server.handle_list_tools())
    names = {tool.name for tool in tools}

    assert "flex" in names
    assert "flex_search" not in names


def test_tool_schema_points_to_skill_instead_of_duplicating_retrieval_manual(monkeypatch):
    from flex import mcp_server

    monkeypatch.setattr(mcp_server, "_known_cells", set())

    description = mcp_server._build_tool_schema()["properties"]["query"]["description"]

    assert "Flex skills" in description
    assert "flex:sessions:claudecode" in description
    assert "flex:sessions:codex" in description
    assert "choose the database that matches the user's task" in description
    assert "the saved queries" in description and "CELLS" not in description
    assert "Always pass both database and query" in description
    assert "flex-cli" not in description
    assert "@orient" in description
    assert "keyword(" in description
    assert "vec_ops(" in description
    assert "@full id=" in description
    assert "@observed-file path=" in description
    assert "chunks.content" in description
    assert "messages.file_body" in description
    assert len(description) < 2500
    assert "# RECIPES" not in description
    assert "## PHASE 1" not in description
    assert "### Modulation Tokens" not in description


def test_tool_schema_uses_direct_cell_orient_guidance(monkeypatch):
    from flex import mcp_server

    monkeypatch.setattr(mcp_server, "_known_cells", {"claude_code"})

    @contextmanager
    def fake_get_cell(_name):
        yield None

    monkeypatch.setattr(mcp_server, "get_cell", fake_get_cell)

    schema = mcp_server._build_tool_schema()

    assert schema["properties"]["database"]["examples"] == ["claude_code"]
    assert "exact name" in schema["properties"]["database"]["description"]
    assert "unlisted" in schema["properties"]["database"]["description"]
    tool_description = mcp_server._build_tool_description()
    assert "Flex indexes the user's conversations and knowledge bases" in tool_description
    assert "Choose the database that matches the task" in tool_description
    assert "call @orient in that database first" in tool_description
    assert '{"cell":"instructions","query":"@orient"}' not in tool_description


def test_serve_main_discovers_cells_without_a_static_instructions_cell(monkeypatch):
    from flex import serve

    events = []

    def fake_discover_cells():
        events.append("discover")
        return ["claude_code"]

    monkeypatch.setattr("flex.mcp_server.discover_cells", fake_discover_cells)
    monkeypatch.setattr("flex.mcp_server.init", lambda *_args, **_kwargs: events.append("init"))
    monkeypatch.setattr(serve, "_run_stdio", lambda **_kwargs: events.append("stdio"))
    monkeypatch.setattr(serve.asyncio, "run", lambda _coro: events.append("run"))
    monkeypatch.setattr(sys, "argv", ["flex.serve", "--no-embed"])

    serve.main()

    assert events[:2] == ["discover", "init"]


def test_an_unrestricted_server_loads_no_cell_ahead(monkeypatch):
    from flex import serve

    captured = {}
    monkeypatch.setattr("flex.mcp_server.discover_cells", lambda: ["a", "b"])
    monkeypatch.setattr(
        "flex.mcp_server.init",
        lambda *args, **kwargs: captured.update(init_args=args, init_kwargs=kwargs),
    )
    monkeypatch.setattr(
        serve,
        "_run_stdio",
        lambda **kwargs: captured.update(run_kwargs=kwargs),
    )
    monkeypatch.setattr(serve.asyncio, "run", lambda _coro: None)
    monkeypatch.setattr(sys, "argv", ["flex.serve"])

    serve.main()

    assert captured["init_kwargs"]["active_names"] == []
    assert captured["run_kwargs"]["active_names"] == []


def test_explicit_cell_server_prewarms_selected_cell(monkeypatch):
    from flex import serve

    captured = {}
    monkeypatch.setattr(
        "flex.mcp_server.init",
        lambda *args, **kwargs: captured.update(init_args=args, init_kwargs=kwargs),
    )
    monkeypatch.setattr(
        serve,
        "_run_stdio",
        lambda **kwargs: captured.update(run_kwargs=kwargs),
    )
    monkeypatch.setattr(serve.asyncio, "run", lambda _coro: None)
    monkeypatch.setattr(sys, "argv", ["flex.serve", "--cell", "codex"])

    serve.main()

    assert captured["init_kwargs"]["active_names"] == ["codex"]
    assert captured["run_kwargs"]["active_names"] == ["codex"]


def test_http_server_connection_limit_is_declared(monkeypatch):
    from flex import serve
    import uvicorn

    captured = {}

    monkeypatch.delenv("FLEX_HTTP_CONCURRENCY", raising=False)
    monkeypatch.setattr(uvicorn, "run", lambda app, **kwargs: captured.update(kwargs))

    serve.run_http_server(no_embed=True)

    assert captured["limit_concurrency"] == 200  # the declared default

    monkeypatch.setenv("FLEX_HTTP_CONCURRENCY", "50")
    serve.run_http_server(no_embed=True)

    assert captured["limit_concurrency"] == 50


def test_http_server_can_disable_uvicorn_connection_limit(monkeypatch):
    from flex import serve
    import uvicorn

    captured = {}

    monkeypatch.setenv("FLEX_HTTP_CONCURRENCY", "0")
    monkeypatch.setattr(uvicorn, "run", lambda app, **kwargs: captured.update(kwargs))

    serve.run_http_server(no_embed=True)

    assert "limit_concurrency" not in captured


def test_local_query_route_uses_the_shared_kernel(monkeypatch):
    from starlette.testclient import TestClient
    import uvicorn
    from flex import mcp_server, serve

    captured = {}
    seen = {}

    def execute(cell, query, runtime_environ, params, notices, language="sql"):
        notices.append("said beside it")
        seen.update(cell=cell, query=query, runtime_environ=runtime_environ)
        return '[{"ok":true}]'

    monkeypatch.setattr(mcp_server, "_execute_cell_query", execute)
    monkeypatch.setattr(
        uvicorn, "run", lambda app, **kwargs: captured.update(app=app),
    )
    serve.run_http_server(no_embed=True)

    with TestClient(captured["app"], base_url="http://127.0.0.1") as client:
        response = client.post("/query", json={
            "cell": "demo",
            "query": "SELECT 1",
            "runtime_environ": {"CODEX_THREAD_ID": "thread-1"},
        })

    assert response.status_code == 200
    assert response.json() == {"result": '[{"ok":true}]', "notices": ["said beside it"]}
    assert seen == {
        "cell": "demo",
        "query": "SELECT 1",
        "runtime_environ": {"CODEX_THREAD_ID": "thread-1"},
    }


def test_internal_embed_route_returns_float32_bytes(monkeypatch):
    import base64
    import numpy as np
    from starlette.testclient import TestClient
    import uvicorn
    from flex import embedder as engine, serve

    captured = {}

    def resolver(model, dim):
        assert (model, dim) == ("nomic-v1.5-fp32", 64)

        def encode(texts, **_kwargs):
            assert len(texts[1]) == 120000
            return np.arange(len(texts) * dim, dtype=np.float32).reshape(len(texts), dim)

        return encode, encode

    monkeypatch.setattr(engine, "_query_embedder_for", resolver)
    monkeypatch.setattr(
        uvicorn, "run", lambda app, **kwargs: captured.update(app=app),
    )
    serve.run_http_server(no_embed=True)

    with TestClient(captured["app"], base_url="http://127.0.0.1") as client:
        response = client.post("/internal/embed", json={
            "model": "nomic-v1.5-fp32",
            "mode": "document",
            "dim": 64,
            "texts": ["one", "two" * 40000],
        })

    payload = response.json()
    vectors = np.frombuffer(base64.b64decode(payload["data"]), dtype=np.float32)
    assert response.status_code == 200
    assert payload["shape"] == [2, 64]
    np.testing.assert_array_equal(vectors, np.arange(128, dtype=np.float32))


def test_internal_embed_route_slices_documents_and_keeps_request_order(monkeypatch):
    import base64
    import numpy as np
    from starlette.testclient import TestClient
    import uvicorn
    from flex import embedder as engine, serve

    captured = {}
    calls = []
    texts = ["t" * ((i * 7) % 23 + 1) + str(i) for i in range(40)]

    def resolver(model, dim):
        def encode(batch, **_kwargs):
            calls.append(len(batch))
            # One distinguishing value per text: its length and trailing index.
            return np.array(
                [[len(t), int(t.lstrip("t"))] for t in batch], dtype=np.float32,
            )

        return encode, encode

    monkeypatch.setattr(engine, "_query_embedder_for", resolver)
    monkeypatch.setattr(
        uvicorn, "run", lambda app, **kwargs: captured.update(app=app),
    )
    serve.run_http_server(no_embed=True)

    with TestClient(captured["app"], base_url="http://127.0.0.1") as client:
        response = client.post("/internal/embed", json={
            "model": "nomic-v1.5-fp32", "mode": "document", "dim": 64,
            "texts": texts[:40],
        })

    payload = response.json()
    vectors = np.frombuffer(base64.b64decode(payload["data"]), dtype=np.float32)
    assert response.status_code == 200
    assert payload["shape"] == [40, 2]
    assert sum(calls) == 40 and max(calls) <= 8 and len(calls) == 5
    np.testing.assert_array_equal(
        vectors.reshape(40, 2)[:, 1], np.arange(40, dtype=np.float32),
    )


def test_query_encode_takes_the_lock_before_the_next_document_slice():
    import threading
    import time
    from flex import embedder as engine

    events = []

    class Fake:
        def encode(self, text, prefix=None, **_kw):
            events.append(prefix)
            time.sleep(0.1)
            return text

    def doc():
        for _ in range(4):
            engine._encode_with_owner("t", Fake(), ["x"], prefix="search_document: ")

    drain = threading.Thread(target=doc)
    drain.start()
    time.sleep(0.15)  # mid second slice
    engine._encode_with_owner("t", Fake(), ["q"], prefix="search_query: ")
    drain.join()

    assert events.index("search_query: ") == 2, events  # right after the running slice
    assert events.count("search_document: ") == 4


def test_flex_search_returns_tool_error_when_query_limit_is_saturated(monkeypatch):
    from flex import mcp_server

    async def run():
        semaphore = asyncio.Semaphore(1)
        await semaphore.acquire()
        monkeypatch.setattr(mcp_server, "_QUERY_CONCURRENCY", 1)
        monkeypatch.setattr(mcp_server, "_QUERY_SEMAPHORE", semaphore)
        monkeypatch.setattr(
            mcp_server,
            "_execute_cell_query",
            lambda *_args: "should not execute",
        )

        result = await mcp_server.handle_call_tool(
            "flex_search",
            {"cell": "claude_code", "query": "SELECT 1"},
        )
        semaphore.release()
        return json.loads(result[0].text)

    payload = asyncio.run(run())

    assert payload["error"] == "Flex query concurrency limit reached"
    assert payload["limit"] == 1


def test_flex_passes_caller_scoped_runtime_identity_to_executor(monkeypatch):
    from mcp.server.lowlevel.server import request_ctx
    from flex import mcp_server

    seen = {}

    async def run():
        token = request_ctx.set(SimpleNamespace(
            meta=SimpleNamespace(model_dump=lambda **_kwargs: {
                "x-codex-turn-metadata": {"session_id": "sid-1"},
            })
        ))
        try:
            monkeypatch.setattr(mcp_server, "_QUERY_SEMAPHORE", asyncio.Semaphore(1))

            def fake_execute(cell, query, runtime_environ, params, notices, language="sql"):
                seen.update(
                    cell=cell, query=query, runtime_environ=runtime_environ
                )
                return '[{"ok": 1}]'

            monkeypatch.setattr(mcp_server, "_execute_cell_query", fake_execute)
            return await mcp_server.handle_call_tool(
                "flex", {"cell": "ledger", "query": "SELECT 1"}
            )
        finally:
            request_ctx.reset(token)

    result = asyncio.run(run())

    assert json.loads(result[0].text.split("\n", 1)[1]) == [{"ok": 1}]
    assert seen == {
        "cell": "ledger",
        "query": "SELECT 1",
        "runtime_environ": {"CODEX_THREAD_ID": "sid-1"},
    }


def test_mcp_default_discovery_hides_unlisted_but_exact_query_works(monkeypatch, tmp_path):
    from flex import mcp_server, registry

    flex_home = tmp_path / ".flex"
    monkeypatch.setattr(registry, "FLEX_HOME", flex_home)
    monkeypatch.setattr(registry, "CELLS_DIR", flex_home / "cells")
    monkeypatch.setattr(registry, "REGISTRY_DB", flex_home / "registry.db")
    monkeypatch.setattr(mcp_server, "_known_cells", set())
    monkeypatch.setattr(mcp_server, "_explicit_cells", set())

    cells_dir = flex_home / "cells"
    cells_dir.mkdir(parents=True)
    listed_path = cells_dir / "listed.db"
    hidden_path = cells_dir / "hidden.db"
    inactive_path = cells_dir / "inactive.db"
    for path, label in [
        (listed_path, "listed"),
        (hidden_path, "hidden"),
        (inactive_path, "inactive"),
    ]:
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
        db.execute("INSERT INTO _meta VALUES ('description', ?)", (f"{label} cell",))
        db.commit()
        db.close()

    registry.register_cell("listed", listed_path, active=True, publish=True)
    registry.register_cell("hidden", hidden_path, active=True, unlisted=True)
    registry.register_cell("inactive", inactive_path, active=False)

    mcp_server.init(registry.discover_cells(), active_names=["listed", "hidden"], warm=False)

    schema = mcp_server._build_tool_schema()
    assert schema["properties"]["database"]["examples"] == ["listed"]
    assert "enum" not in schema["properties"]["database"]

    hidden_result = mcp_server._execute_cell_query("hidden", "SELECT 1 AS ok")
    assert json.loads(hidden_result) == [{"ok": 1}]
    assert "hidden" not in mcp_server._build_tool_schema()["properties"]["database"]["examples"]

    inactive_result = mcp_server._execute_cell_query("inactive", "SELECT 1 AS ok")
    assert "inactive" in json.loads(inactive_result)["error"]


def test_deprecated_cli_skill_mode_installs_requested_mcp_skill(monkeypatch, tmp_path, capsys):
    from flex import cli

    claude_dir = tmp_path / "claude"
    monkeypatch.setattr(cli, "CLAUDE_DIR", claude_dir)
    monkeypatch.setenv("FLEX_SKILL_MODE", "cli")

    cli._install_claude_assets()

    skill = claude_dir / "skills" / "flex" / "SKILL.md"
    assert skill.exists()
    text = skill.read_text(encoding="utf-8")
    assert "mcp__flex__flex" in text
    assert "FLEX_SKILL_MODE='cli' is deprecated" in capsys.readouterr().out
    assert not (claude_dir / "skills" / "flex-cli" / "SKILL.md").exists()
    assert not (claude_dir / "skills" / "flex-sessions" / "SKILL.md").exists()
    assert not (claude_dir / "skills" / "flex-sessions-claudecode" / "SKILL.md").exists()
    assert not (claude_dir / "skills" / "flex-sessions-codex" / "SKILL.md").exists()


def test_module_specific_skills_install_only_requested_skill(monkeypatch, tmp_path):
    from flex import cli

    claude_dir = tmp_path / "claude"
    monkeypatch.setattr(cli, "CLAUDE_DIR", claude_dir)

    cli._install_claude_assets(("flex:sessions:codex",))

    assert (claude_dir / "skills" / "flex-sessions-codex" / "SKILL.md").exists()
    assert not (claude_dir / "skills" / "flex" / "SKILL.md").exists()
    assert not (claude_dir / "skills" / "flex-sessions" / "SKILL.md").exists()
    assert not (claude_dir / "skills" / "flex-sessions-claudecode" / "SKILL.md").exists()


def test_idle_model_owner_is_released(monkeypatch):
    from flex import embedder as engine

    marker = object()
    monkeypatch.setattr(engine, "_nomic_fp32_embedder", marker)
    monkeypatch.setattr(
        engine, "_embedder_last_used", {"nomic-fp32": engine.time.monotonic() - 10},
    )

    released = engine.release_idle_embedders(idle_seconds=1)

    assert released == ["nomic-fp32"]
    assert engine._nomic_fp32_embedder is None
    assert engine.embedder_state()["resident"] == []


def test_open_query_cell_falls_back_to_immutable_readonly(monkeypatch, tmp_path):
    from flex import mcp_server

    db_path = tmp_path / "cell.db"
    seen = {}

    class FakeConnection:
        pass

    def fake_open_cell_readonly(path):
        seen["path"] = path
        return FakeConnection()

    monkeypatch.setattr(mcp_server, "open_cell_readonly", fake_open_cell_readonly)

    db = mcp_server._open_query_cell(db_path)

    assert isinstance(db, FakeConnection)
    assert seen["path"] == db_path


def test_document_encode_proceeds_after_bounded_wait(monkeypatch):
    import threading
    from flex import embedder as engine

    waits = []
    class CV:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def wait_for(self, pred, timeout=None):
            waits.append(timeout)
            return False  # timed out with a query still pending
        def notify_all(self): pass
    monkeypatch.setattr(engine, "_query_cv", CV())
    monkeypatch.setattr(engine, "_query_waiting", 1)

    class Fake:
        def encode(self, text, **kw): return "ok"

    assert engine._encode_with_owner("t", Fake(), ["x"], prefix="search_document: ") == "ok"
    assert waits == [10]


def test_describe_skips_unresolvable_cell_and_lists_the_rest(monkeypatch, tmp_path, capsys):
    """One registered cell that cannot resolve to a trusted path must not
    remove every tool: schema generation skips it, logs once, lists the rest."""
    from flex import mcp_server

    good = tmp_path / "good.db"
    sqlite3.connect(good).execute("CREATE TABLE _meta(key TEXT, value TEXT)").connection.commit()

    meta = {"good": {"active": 1, "unlisted": 0}, "outside": {"active": 1, "unlisted": 0}}
    monkeypatch.setattr(mcp_server, "registry_cell_metadata", lambda n: meta.get(n))
    # registry.resolve_cell returns None for an untrusted external path
    monkeypatch.setattr(mcp_server, "registry_resolve",
                        lambda n: good if n == "good" else None)
    monkeypatch.setattr(mcp_server, "_known_cells", {"good", "outside"})
    monkeypatch.setattr(mcp_server, "_explicit_cells", set())
    monkeypatch.setattr(mcp_server, "_unresolvable_logged", set(), raising=False)

    first = mcp_server._build_query_description()
    mcp_server._build_query_description()

    assert "good:" in first
    assert "outside:" not in first
    err = capsys.readouterr().err
    assert err.count("outside") == 1  # logged once across two describes


def test_query_path_still_refuses_unresolvable_cell(monkeypatch):
    from flex import mcp_server

    monkeypatch.setattr(mcp_server, "registry_cell_metadata",
                        lambda n: {"active": 1, "unlisted": 0})
    monkeypatch.setattr(mcp_server, "registry_resolve", lambda n: None)
    monkeypatch.setattr(mcp_server, "_explicit_cells", set())

    with mcp_server.get_cell("outside") as db:
        assert db is None


def _bad_cells_fixture(monkeypatch, tmp_path):
    from flex import mcp_server

    good = tmp_path / "good.db"
    c = sqlite3.connect(good)
    c.execute("CREATE TABLE _meta(key TEXT, value TEXT)")
    c.execute("INSERT INTO _meta VALUES ('description', 'good cell')")
    c.commit(); c.close()
    notdb = tmp_path / "notdb.db"
    notdb.write_bytes(b"this is not a sqlite file" * 100)

    paths = {"good": good, "outside": None, "notdb": notdb}
    monkeypatch.setattr(mcp_server, "registry_cell_metadata",
                        lambda n: {"active": 1, "unlisted": 0} if n in paths else None)
    monkeypatch.setattr(mcp_server, "registry_resolve", lambda n: paths.get(n))
    monkeypatch.setattr(mcp_server, "_known_cells", {"good", "outside", "notdb"})
    monkeypatch.setattr(mcp_server, "_explicit_cells", set())
    monkeypatch.setattr(mcp_server, "_unresolvable_logged", set())
    return mcp_server


def test_skipped_cells_leave_examples_and_available_list(monkeypatch, tmp_path, capsys):
    mcp_server = _bad_cells_fixture(monkeypatch, tmp_path)

    schema = mcp_server._build_tool_schema()
    cell = schema["properties"]["database"]
    assert cell["examples"] == ["good"]
    assert "outside" not in cell["description"] and "notdb" not in cell["description"]

    mcp_server._build_tool_schema()
    err = capsys.readouterr().err
    assert err.count("'outside'") == 1 and err.count("'notdb'") == 1


def test_unopenable_cell_does_not_fail_listing(monkeypatch, tmp_path):
    mcp_server = _bad_cells_fixture(monkeypatch, tmp_path)

    assert "good:" in mcp_server._build_query_description()


