"""Unabridged serving: limits are declared values, never mechanism defaults.

Each test pins one removed mechanism limit.  A limit returning as a hidden
default makes the matching test fail.
"""

import asyncio
import json
import shlex
import sqlite3
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest


def _env_probe(code: str, **env) -> str:
    """Evaluate ``code`` in a fresh interpreter with the given environment."""
    import os

    clean = {k: v for k, v in os.environ.items() if not k.startswith("FLEX_")
             or k in ("FLEX_HOME", "FLEX_CODE_DECLARATIONS")}
    clean.update(env)
    return subprocess.run(
        [sys.executable, "-c", code], env=clean, capture_output=True,
        text=True, check=True,
    ).stdout.strip()


def _call(query="SELECT 1", cell=None, params=None, sid="sid-1"):
    from mcp.server.lowlevel.server import request_ctx
    from flex import mcp_server

    args = {"query": query}
    if cell is not None:
        args["cell"] = cell
    if params is not None:
        args["params"] = params

    async def run():
        token = request_ctx.set(SimpleNamespace(
            meta=SimpleNamespace(model_dump=lambda **_kw: {
                "x-codex-turn-metadata": {"session_id": sid},
            }),
            session=SimpleNamespace(),
        ))
        try:
            return await mcp_server.handle_call_tool("flex", args)
        finally:
            request_ctx.reset(token)

    return asyncio.run(run())[0].text


# --- no gate, no ceiling, no expiry unless declared -----

def test_large_result_is_returned_whole_by_default(monkeypatch):
    from flex import mcp_server

    big = json.dumps([{"body": "x" * 1_200_000}])
    monkeypatch.setattr(mcp_server, "_execute_cell_query", lambda *a: big)

    text = _call()

    header, body = text.split("\n", 1)
    assert header.startswith("[1 rows,")
    assert body == big  # not a window, not a preview, not an error


def test_orientation_has_no_ceiling_by_default(monkeypatch):
    from flex import mcp_server

    big = json.dumps([{"body": "x" * 900_000}])
    monkeypatch.setattr(mcp_server, "_execute_cell_query", lambda *a: big)

    assert _call("@orient").split("\n", 1)[1] == big


def test_unreadable_declared_limit_is_an_error_not_a_default():
    with pytest.raises(subprocess.CalledProcessError):
        _env_probe("import flex.mcp_server", FLEX_QUERY_TIMEOUT_S="soon")


# --- no time budget unless declared -----------------------------------

@pytest.mark.parametrize("declared", [None, 7.0])
def test_a_query_is_stopped_only_at_a_declared_time(monkeypatch, declared):
    from flex import mcp_server

    seen = {}

    def run(command, timeout=None, **kwargs):
        seen["timeout"] = timeout
        if timeout:
            raise subprocess.TimeoutExpired(command, timeout)
        return subprocess.CompletedProcess(command, 0, "[]", "")

    monkeypatch.setattr(mcp_server, "_QUERY_TIMEOUT_S", declared)
    monkeypatch.setattr(mcp_server.portable, "run", run)
    said = mcp_server._execute_cell_query("c", "SELECT 1")
    assert seen["timeout"] == declared
    assert said == "[]" if declared is None else "timed out after 7.0s" in said


# --- no concurrency ceiling unless declared ---------------------------

def test_query_concurrency_is_declared_and_zero_means_none(monkeypatch):
    out = _env_probe(
        "from flex import mcp_server as m;"
        "print(m._QUERY_CONCURRENCY, m._QUERY_SEMAPHORE is not None)"
    )
    assert out == "8 True"
    unlimited = _env_probe(
        "from flex import mcp_server as m;"
        "print(m._QUERY_CONCURRENCY, m._QUERY_SEMAPHORE)",
        FLEX_QUERY_CONCURRENCY="0",
    )
    assert unlimited == "None None"
    declared = _env_probe(
        "from flex import mcp_server as m;print(m._QUERY_CONCURRENCY)",
        FLEX_QUERY_CONCURRENCY="3",
    )
    assert declared == "3"


def test_calls_run_without_a_semaphore(monkeypatch):
    from flex import mcp_server

    monkeypatch.setattr(mcp_server, "_QUERY_SEMAPHORE", None)
    monkeypatch.setattr(mcp_server, "_execute_cell_query", lambda *a: '[{"ok": 1}]')

    assert json.loads(_call().split("\n", 1)[1]) == [{"ok": 1}]


# --- parameters keep their type ---------------------------------------

def _preset_db(sql, params="", description="t"):
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute(
        "CREATE TABLE _presets (name TEXT PRIMARY KEY, description TEXT, "
        "params TEXT, sql TEXT)"
    )
    db.execute("INSERT INTO _presets VALUES ('p', ?, ?, ?)", (description, params, sql))
    return db


def _run_preset(db, query, params=None):
    from tests.through_flexsql import ask

    return ask(db, query + "".join(" " + shlex.quote(f"{k}={v}") for k, v in (params or {}).items()))


def test_text_param_that_looks_like_a_number_stays_text():
    db = _preset_db("SELECT :code AS code, typeof(:code) AS t", "code (default: x)")

    assert _run_preset(db, "@p code=007")[0] == {"code": "007", "t": "text"}


def test_undeclared_param_keeps_leading_zero_but_plain_integer_is_integer():
    db = _preset_db("SELECT typeof(:n) AS t, :n AS n", "n")

    assert _run_preset(db, "@p n=012")[0] == {"t": "text", "n": "012"}
    assert _run_preset(db, "@p n=12")[0] == {"t": "integer", "n": 12}


def test_declared_integer_default_makes_the_word_an_integer():
    db = _preset_db("SELECT typeof(:n) AS t", "n (default: 5)")

    assert _run_preset(db, "@p n=9")[0]["t"] == "integer"


def test_params_dict_is_not_reparsed_from_text():
    db = _preset_db("SELECT :q AS q", "q")

    # A value with spaces and an equals sign used to be split into words.
    row = _run_preset(db, "@p", params={"q": "a=b c d"})[0]

    assert row == {"q": "a=b c d"}


def test_handler_passes_params_through_as_a_dict(monkeypatch):
    from flex import mcp_server

    seen = {}

    def execute(cell, query, runtime_environ, params, notices, language="sql"):
        seen.update(query=query, params=params)
        return "[]"

    monkeypatch.setattr(mcp_server, "_execute_cell_query", execute)

    _call("@p", params={"id": "0042", "n": 3})

    assert seen == {"query": "@p", "params": {"id": "0042", "n": 3}}  # query not rewritten


# --- no body cap, no silent default cell ------------------------------

def test_queries_are_not_capped_at_one_megabyte(monkeypatch):
    from flex import mcp_server

    monkeypatch.setattr(mcp_server, "_execute_cell_query", lambda *a: "[]")

    text = _call("SELECT '" + "a" * 2_000_000 + "'")

    assert text.startswith("[0 rows")


def test_declared_query_size_limit_is_a_named_refusal(monkeypatch):
    from flex import mcp_server

    monkeypatch.setenv("FLEX_MAX_QUERY_BYTES", "10")

    out = json.loads(_call("SELECT 12345678901234567890"))

    assert out["error"] == "Query too large"
    assert out["declared_by"] == "FLEX_MAX_QUERY_BYTES"


def test_default_cell_is_declared_in_the_schema_and_used_by_calls(monkeypatch):
    from flex import mcp_server

    seen = []
    monkeypatch.setattr(
        mcp_server, "_execute_cell_query", lambda cell, *a: seen.append(cell) or "[]"
    )
    _call()

    schema = mcp_server._build_tool_schema()
    assert schema["properties"]["database"]["default"] == mcp_server.DEFAULT_CELL
    assert seen == [mcp_server.DEFAULT_CELL]
    declared = _env_probe(
        "from flex import mcp_server as m;print(m.DEFAULT_CELL)",
        FLEX_DEFAULT_CELL="notes",
    )
    assert declared == "notes"


def _serve_app(monkeypatch):
    import uvicorn
    from flex import serve

    captured = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: captured.update(app=app))
    serve.run_http_server(no_embed=True)
    return captured["app"]


def test_http_request_body_has_no_cap_unless_declared(monkeypatch):
    from starlette.testclient import TestClient
    from flex import mcp_server

    monkeypatch.delenv("FLEX_MAX_REQUEST_BYTES", raising=False)
    monkeypatch.setattr(mcp_server, "_execute_cell_query", lambda *a: "[]")
    app = _serve_app(monkeypatch)

    with TestClient(app, base_url="http://127.0.0.1") as client:
        r = client.post("/query", json={"cell": "c", "query": "SELECT '" + "a" * 3_000_000 + "'"})

    assert r.status_code == 200


def test_http_request_cap_when_declared_names_its_source(monkeypatch):
    from starlette.testclient import TestClient

    monkeypatch.setenv("FLEX_MAX_REQUEST_BYTES", "100")
    app = _serve_app(monkeypatch)

    with TestClient(app, base_url="http://127.0.0.1") as client:
        r = client.post("/query", json={"cell": "c", "query": "SELECT '" + "a" * 500 + "'"})

    assert r.status_code == 413
    assert r.json()["declared_by"] == "FLEX_MAX_REQUEST_BYTES"


def test_http_default_cell_and_params_reach_the_executor(monkeypatch):
    from starlette.testclient import TestClient
    from flex import mcp_server

    seen = {}

    def execute(cell, query, runtime_environ, params, notices, language="sql"):
        seen.update(cell=cell, params=params)
        return "[]"

    monkeypatch.setattr(mcp_server, "_execute_cell_query", execute)
    app = _serve_app(monkeypatch)

    with TestClient(app, base_url="http://127.0.0.1") as client:
        client.post("/query", json={"query": "@p", "params": {"n": "01"}})

    assert seen == {"cell": mcp_server.DEFAULT_CELL, "params": {"n": "01"}}


def test_embedding_request_text_count_is_declared_and_zero_means_none(monkeypatch):
    import numpy as np
    from starlette.testclient import TestClient
    from flex import embedder as engine

    monkeypatch.setenv("FLEX_EMBED_MAX_TEXTS", "0")
    monkeypatch.setenv("FLEX_MAX_REQUEST_BYTES", "0")

    def resolver(model, dim):
        def encode(texts, **_kw):
            return np.zeros((len(texts), dim), dtype=np.float32)
        return encode, encode

    monkeypatch.setattr(engine, "_query_embedder_for", resolver)
    app = _serve_app(monkeypatch)

    with TestClient(app, base_url="http://127.0.0.1") as client:
        r = client.post("/internal/embed", json={
            "model": "m", "mode": "query", "dim": 64,
            "texts": [f"t{i}" for i in range(200)],
        })
        limits = client.get("/internal/embed/limits").json()

    assert r.status_code == 200 and r.json()["shape"] == [200, 64]
    assert limits == {"max_texts": None, "max_request_bytes": None}


def test_declared_embedding_text_cap_is_announced_and_enforced(monkeypatch):
    from starlette.testclient import TestClient

    monkeypatch.setenv("FLEX_EMBED_MAX_TEXTS", "4")
    app = _serve_app(monkeypatch)

    with TestClient(app, base_url="http://127.0.0.1") as client:
        limits = client.get("/internal/embed/limits").json()
        r = client.post("/internal/embed", json={
            "model": "m", "mode": "query", "dim": 64, "texts": ["a"] * 5,
        })

    assert limits["max_texts"] == 4
    assert r.status_code == 400 and r.json()["declared_by"] == "FLEX_EMBED_MAX_TEXTS"
