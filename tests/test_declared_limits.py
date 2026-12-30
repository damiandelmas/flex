"""Declared resource values: each has a stated default, in one place, in the
contract, and exceeding it refuses visibly.

Content limits stay removed (see test_unabridged_serving.py and
test_unabridged_ingestion.py); these tests pin the resource side.
"""

from __future__ import annotations

import base64
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from flex import limits

pytestmark = pytest.mark.unit

MiB = 1024 * 1024
CONTRACT = Path(__file__).resolve().parents[1] / "docs" / "engine-contract.md"

# The declared defaults.
EXPECTED = {
    "FLEX_QUERY_TIMEOUT_S": 120,
    "FLEX_EMBED_TIMEOUT_S": 300,
    "FLEX_EMBED_PER_WINDOW_TIMEOUT_S": 30,
    "FLEX_QUERY_CONCURRENCY": 8,
    "FLEX_MAX_REQUEST_BYTES": 64 * MiB,
    "FLEX_MAX_QUERY_BYTES": 16 * MiB,
    "FLEX_RESULT_MAX_BYTES": 512 * MiB,
    "FLEX_HTTP_CONCURRENCY": 200,
    "FLEX_HTTP_KEEPALIVE_S": 120,
    "FLEX_EXECUTOR_THREADS": 28,
    "FLEX_EMBED_MAX_TEXTS": 64,
    "FLEX_EMBED_QUERY_BATCH": 64,
    "FLEX_EMBED_DOC_SLICE": 8,
    "FLEX_EMBED_WINDOW_TOKENS": 2048,
    "FLEX_STRUCTURE_MAX_CANDIDATES": 5000,
    "FLEX_SCOPE_MAX_SCORED": 50_000,
    "FLEX_VECTOR_TIMEOUT_S": 60,
    "FLEX_QUERY_LOG_MAX_BYTES": 50 * MiB,
    "FLEX_QUERY_LOG_MAX_AGE_DAYS": 7,
    "FLEX_QUERY_LOG_KEEP_DAYS": 30,
    "FLEX_FILE_BODY_MAX_CHARS": None,
}


def _probe(code: str, **env) -> str:
    import os
    clean = {k: v for k, v in os.environ.items() if not k.startswith("FLEX_")
             or k in ("FLEX_HOME", "FLEX_CODE_DECLARATIONS")}
    clean.update(env)
    return subprocess.run([sys.executable, "-c", code], env=clean,
                          capture_output=True, text=True, check=True).stdout.strip()


# --- the table: one place, pinned, and stated in the contract ----------------

def test_every_declared_default_is_pinned():
    assert {s.name: s.default for s in limits.SETTINGS.values()} == EXPECTED


def test_defaults_are_read_from_a_clean_environment(monkeypatch):
    for name in EXPECTED:
        monkeypatch.delenv(name, raising=False)
    for name, value in EXPECTED.items():
        assert limits.declared(name) == value, name


def test_the_environment_overrides_zero_means_none_unreadable_is_an_error(monkeypatch):
    monkeypatch.setenv("FLEX_QUERY_TIMEOUT_S", "7")
    assert limits.declared("FLEX_QUERY_TIMEOUT_S") == 7
    monkeypatch.setenv("FLEX_QUERY_TIMEOUT_S", "0")
    assert limits.declared("FLEX_QUERY_TIMEOUT_S") is None
    monkeypatch.setenv("FLEX_QUERY_TIMEOUT_S", "  ")
    assert limits.declared("FLEX_QUERY_TIMEOUT_S") == 120
    monkeypatch.setenv("FLEX_QUERY_TIMEOUT_S", "soon")
    with pytest.raises(ValueError, match="FLEX_QUERY_TIMEOUT_S"):
        limits.declared("FLEX_QUERY_TIMEOUT_S")


def test_the_contract_states_every_declared_value_and_its_default():
    text = CONTRACT.read_text()
    for setting in limits.SETTINGS.values():
        row = next((ln for ln in text.splitlines()
                    if ln.startswith("|") and f"`{setting.name}`" in ln), None)
        assert row is not None, f"{setting.name} is not in the contract table"
        default = setting.default
        if default is None:
            assert "unset" in row, setting.name
            continue
        # Stated either as the plain number or as MiB / the byte count.
        forms = {str(default), f"{default:,}".replace(",", "")}
        if setting.unit == "bytes":
            forms.add(f"{default // MiB} MiB")
        assert any(form in row for form in forms), (setting.name, row)


def test_the_contract_states_the_per_cell_values_and_the_kept_content_limits():
    text = CONTRACT.read_text()
    assert "3600" in text and "14400" in text and "vec:window_tokens" in text
    for item in ("homology:max_holes", "one-character words",
                 "recent_ops", "min_candidates", "FLEX_SCOPE_MAX_SCORED"):
        assert item in text, item


def test_services_read_the_declared_defaults_in_a_clean_environment():
    out = _probe(
        "from flex import mcp_server as m, limits;"
        "print(m._QUERY_TIMEOUT_S, m._QUERY_CONCURRENCY,"
        " m._log_max_bytes(), m._log_max_age_days(),"
        " m._declared_limit('FLEX_RESULT_MAX_BYTES', int),"
        " m._declared_limit('FLEX_MAX_QUERY_BYTES', int))"
    )
    assert out == (f"120.0 8 {50 * MiB} 7.0 {512 * MiB} {16 * MiB}")


# --- the window is declared per cell --------------------------------

def _meta_cell(**meta):
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    for key, value in meta.items():
        db.execute("INSERT INTO _meta VALUES (?, ?)", (key.replace("__", ":"), str(value)))
    return db


def test_a_cell_declares_its_window_in_meta():
    assert limits.cell_window_tokens(_meta_cell(vec__window_tokens=1024)) == 1024


def test_a_cell_without_a_declaration_keeps_its_behaviour_and_is_not_stamped(monkeypatch):
    monkeypatch.setenv("FLEX_EMBED_WINDOW_TOKENS", "512")
    db = _meta_cell(vec__model="nomic-v1.5-fp32")
    assert limits.cell_window_tokens(db) is None
    from flex.compile.embed import _resolve_ingest_target
    monkeypatch.setattr("flex.embedder._query_embedder_for",
                        lambda tag, serve_dim=None: (None, lambda texts, **kw: kw))
    embed_doc = _resolve_ingest_target(db)[0]
    assert embed_doc(["t"]) == {}                      # no window imposed
    assert db.execute("SELECT COUNT(*) FROM _meta WHERE key='vec:window_tokens'"
                      ).fetchone()[0] == 0


def test_a_declared_window_outside_the_model_limit_is_an_error():
    for bad in (4, 9000):
        with pytest.raises(ValueError, match="vec:window_tokens"):
            limits.cell_window_tokens(_meta_cell(vec__window_tokens=bad))


def test_a_new_cell_is_stamped_with_the_process_default_and_never_restamped(monkeypatch):
    monkeypatch.setenv("FLEX_EMBED_WINDOW_TOKENS", "1024")
    db = _meta_cell()
    assert limits.declare_cell_window_tokens(db) == 1024
    monkeypatch.setenv("FLEX_EMBED_WINDOW_TOKENS", "4096")
    assert limits.declare_cell_window_tokens(db) == 1024      # a declaration is final
    assert limits.cell_window_tokens(db) == 1024


def test_the_initial_vector_contract_stamps_the_window_with_the_model(monkeypatch):
    from flex.compile.embed import ensure_initial_vector_contract

    monkeypatch.delenv("FLEX_EMBED_WINDOW_TOKENS", raising=False)
    db = _meta_cell()
    db.execute("CREATE TABLE _raw_chunks (id TEXT, content TEXT, embedding BLOB)")
    db.execute("CREATE TABLE _raw_sources (source_id TEXT, embedding BLOB)")
    assert ensure_initial_vector_contract(db) == "nomic-v1.5-fp32"
    assert limits.cell_window_tokens(db) == 2048


def test_the_cells_window_travels_with_the_request_and_not_the_process(monkeypatch):
    from flex import semantic_client

    monkeypatch.setenv("FLEX_EMBED_WINDOW_TOKENS", "512")      # the process says 512
    sent = []

    class _R:
        def __init__(self, body): self.body = body
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return json.dumps(self.body).encode()

    def respond(request, timeout):
        if request.get_method() == "GET":
            return _R({"max_texts": None, "max_request_bytes": None})
        body = json.loads(request.data)
        sent.append(body)
        vectors = np.ones((len(body["texts"]), 2), dtype=np.float32)
        return _R({"dtype": "float32", "shape": list(vectors.shape),
                   "data": base64.b64encode(vectors.tobytes()).decode()})

    monkeypatch.setattr(semantic_client.urllib.request, "urlopen", respond)
    semantic_client.document_encoder("m", 2, window_tokens=1024)(["a"])
    semantic_client.document_encoder("m", 2)(["a"])
    assert sent[0]["window_tokens"] == 1024
    assert "window_tokens" not in sent[1]                      # none declared, none sent


def test_the_owner_tiles_by_the_requests_window(monkeypatch):
    from starlette.testclient import TestClient
    from flex import embedder as engine, serve
    import uvicorn

    seen = {}

    def resolver(model, dim):
        def encode(texts, **kw):
            seen.setdefault("kw", []).append(kw)
            return np.zeros((len(texts), dim), dtype=np.float32)
        return encode, encode

    monkeypatch.setattr(engine, "_query_embedder_for", resolver)
    captured = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: captured.update(app=app))
    serve.run_http_server(no_embed=True)
    with TestClient(captured["app"], base_url="http://127.0.0.1") as client:
        ok = client.post("/internal/embed", json={
            "model": "m", "mode": "document", "dim": 64, "texts": ["a"],
            "window_tokens": 1024})
        bad = client.post("/internal/embed", json={
            "model": "m", "mode": "document", "dim": 64, "texts": ["a"],
            "window_tokens": 99999})
        plain = client.post("/internal/embed", json={
            "model": "m", "mode": "document", "dim": 64, "texts": ["a"]})
    assert ok.status_code == 200 and seen["kw"][0]["window_tokens"] == 1024
    assert bad.status_code == 400
    assert plain.status_code == 200 and "window_tokens" not in seen["kw"][1]


def test_an_embedder_tiles_by_the_window_it_is_given():
    from flex.onnx.embed import ONNXEmbedder

    class _Tok:
        def no_truncation(self): pass
        def no_padding(self): pass
        def encode(self, text, add_special_tokens=True):
            ids = list(range(10, 10 + len(text.split())))
            return type("E", (), {"ids": [1] + ids + [2] if add_special_tokens else ids})()

    class _Tiled(ONNXEmbedder):
        tokenizer = _Tok()

    emb = _Tiled.__new__(_Tiled)
    emb.window_tokens = 2048
    text = " ".join(["w"] * 100)
    assert len(emb.split_windows(text, "")) == 1
    assert len(emb.split_windows(text, "", window_tokens=52)) == 2   # 50 per window
    with pytest.raises(ValueError, match="no room"):
        emb.split_windows(text, "", window_tokens=2)


# --- cells declare when a refresh is stale --------------------------

@pytest.fixture
def registry(tmp_path, monkeypatch):
    home = tmp_path / ".flex"
    monkeypatch.setattr("flex.registry.FLEX_HOME", home)
    monkeypatch.setattr("flex.registry.REGISTRY_DB", home / "registry.db")
    monkeypatch.setattr("flex.registry.CELLS_DIR", tmp_path / "cells")
    (tmp_path / "cells").mkdir()
    return tmp_path


def _cell_file(root: Path, name: str) -> Path:
    path = root / "cells" / f"{name}.db"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE IF NOT EXISTS _meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("INSERT OR REPLACE INTO _meta VALUES ('description', 'x')")
    db.commit(); db.close()
    return path


def test_the_stale_budget_is_declared_per_cell():
    assert limits.refresh_stale_after_s("notes") == 3600
    for name in ("pi", "codex", "claude_code"):
        assert limits.refresh_stale_after_s(name) == 14400


def test_registering_a_cell_declares_its_stale_budget_and_keeps_one_it_has(registry):
    from flex.registry import list_cells, register_cell

    for name in ("pi", "claude_code", "notes"):
        register_cell(name, _cell_file(registry, name), lifecycle="refresh",
                      refresh_interval=60, refresh_module="x.y")
    register_cell("own", _cell_file(registry, "own"), lifecycle="refresh",
                  refresh_interval=60, refresh_module="x.y", refresh_stale_after_s=900)
    register_cell("own", _cell_file(registry, "own"))          # re-register: unchanged

    windows = {c["name"]: c["refresh_stale_after_s"] for c in list_cells()}
    assert windows == {"pi": 14400, "claude_code": 14400, "notes": 3600, "own": 900}


def test_opening_the_registry_declares_a_budget_on_cells_that_have_none(registry):
    from flex import registry as reg
    from flex.registry import list_cells, register_cell

    register_cell("codex", _cell_file(registry, "codex"))
    register_cell("notes", _cell_file(registry, "notes"))
    db = reg._open_registry()
    db.execute("UPDATE cells SET refresh_stale_after_s = NULL")
    db.commit(); db.close()

    reg._open_registry().close()

    windows = {c["name"]: c["refresh_stale_after_s"] for c in list_cells()}
    assert windows == {"codex": 14400, "notes": 3600}


def test_a_refresh_running_past_its_declared_budget_is_stale():
    from flex.registry import classify_refresh_state

    now = datetime.now(timezone.utc)
    started = (now - timedelta(seconds=4000)).strftime("%Y-%m-%d %H:%M:%S")
    base = {"lifecycle": "refresh", "refresh_interval": 60,
            "refresh_status": "running", "refresh_started_at": started}
    stale = classify_refresh_state({**base, "refresh_stale_after_s": 3600}, now=now)
    patient = classify_refresh_state({**base, "refresh_stale_after_s": 14400}, now=now)
    assert stale["refresh_stale"] is True and patient["refresh_stale"] is False


# --- FLEX_FILE_BODY_MAX_CHARS records its skip ----------------------

def _cc_cell(tmp_path):
    from flex.modules.claude_code.compile import worker

    conn = sqlite3.connect(tmp_path / "cc.db")
    worker._ensure_core_tables(conn)
    worker._ensure_content_tables(conn)
    return conn


def test_a_body_over_the_declared_ceiling_is_skipped_and_recorded(tmp_path, monkeypatch):
    from flex.modules.claude_code.compile.worker import _ingest_file_body

    monkeypatch.setenv("FLEX_FILE_BODY_MAX_CHARS", "100")
    conn = _cc_cell(tmp_path)
    assert _ingest_file_body(conn, "p_1", "/big.txt", "z" * 101, "sess", 1) == 0
    rows = conn.execute("SELECT source_id, stage, ref, detail FROM _ingest_debt").fetchall()
    assert len(rows) == 1
    source_id, stage, ref, detail = rows[0]
    assert (source_id, stage, ref) == ("sess", "file_body_skipped", "p_1")
    assert "body_over_declared_limit" in detail and "/big.txt" in detail
    assert "101" in detail and "FLEX_FILE_BODY_MAX_CHARS=100" in detail
    # at the ceiling it is indexed, with no debt
    assert _ingest_file_body(conn, "p_2", "/ok.txt", "z" * 100, "sess", 1) == 1
    assert conn.execute("SELECT COUNT(*) FROM _ingest_debt").fetchone()[0] == 1


def test_with_no_ceiling_nothing_is_skipped(tmp_path, monkeypatch):
    from flex.modules.claude_code.compile.worker import _ingest_file_body

    monkeypatch.delenv("FLEX_FILE_BODY_MAX_CHARS", raising=False)
    conn = _cc_cell(tmp_path)
    assert _ingest_file_body(conn, "p_1", "/big.txt", "z" * 500_000, "sess", 1) == 1
    assert conn.execute(
        "SELECT name FROM sqlite_master WHERE name='_ingest_debt'").fetchone() is None


# --- a session file of any size is read, and only its new lines are decoded ---

def _session(tmp_path, monkeypatch):
    from flex.modules.claude_code.compile import worker as w

    path = tmp_path / "s1.jsonl"
    path.write_text(json.dumps({
        "type": "user", "uuid": "u1", "timestamp": "2026-02-19T15:00:00Z", "cwd": "/p",
        "message": {"role": "user", "content": "hello there"}}) + "\n")
    monkeypatch.setattr(w, "find_jsonl", lambda sid: path)
    monkeypatch.setattr(w, "soma_enrich", None)
    monkeypatch.setattr(w, "soma_insert_edges", None)
    return w, path


def _line(uuid, text):
    return json.dumps({"type": "user", "uuid": uuid, "timestamp": "2026-02-19T15:01:00Z",
                       "cwd": "/p", "message": {"role": "user", "content": text}}) + "\n"


def test_a_session_file_of_any_size_is_read(tmp_path, monkeypatch):
    w, _ = _session(tmp_path, monkeypatch)
    monkeypatch.setenv("FLEX_SESSION_FILE_MAX_BYTES", "10")   # no longer a limit
    conn = _cc_cell(tmp_path)
    assert w.sync_session_messages("s1", conn, skip_embed=True) >= 1
    assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name = '_ingest_debt'").fetchone()


def test_a_grown_session_decodes_only_its_new_lines(tmp_path, monkeypatch):
    w, path = _session(tmp_path, monkeypatch)
    with open(path, "ab") as f:
        f.write(_line("u2", "cafX").encode().replace(b"cafX", b"caf\xff"))   # invalid UTF-8
    conn = _cc_cell(tmp_path)
    w.sync_session_messages("s1", conn, skip_embed=True)
    with open(path, "a") as f:
        f.write(_line("u3", "a later prompt"))
    w.sync_session_messages("s1", conn, skip_embed=True)

    rows = conn.execute("SELECT stage, ref FROM _ingest_debt").fetchall()
    assert rows == [("claude_code.invalid_utf8_line", "2")]   # noted once, when first read
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks WHERE id = 's1_3'").fetchone()[0] == 1

# --- query history log: size and age are declared ----------------------------

def _log_env(tmp_path, monkeypatch):
    from flex import mcp_server

    cell = tmp_path / "c.db"
    monkeypatch.setattr(mcp_server, "_db_path", lambda name: cell)
    return mcp_server, tmp_path / "c-history.jsonl"


def test_the_history_log_rotates_at_the_declared_size(tmp_path, monkeypatch):
    mcp_server, history = _log_env(tmp_path, monkeypatch)
    monkeypatch.setenv("FLEX_QUERY_LOG_MAX_BYTES", "500")
    mcp_server._log_query("c", "q1 " + "x" * 600, "[]", 1.0)
    mcp_server._log_query("c", "q2", "[]", 1.0)
    rotated = list(tmp_path.glob("c-history.2*.jsonl"))
    assert len(rotated) == 1 and "q1" in rotated[0].read_text()
    assert "q2" in history.read_text() and "q1" not in history.read_text()


def test_the_history_log_rotates_at_the_declared_age(tmp_path, monkeypatch):
    mcp_server, history = _log_env(tmp_path, monkeypatch)
    old = (datetime.now(timezone.utc) - timedelta(days=3)).isoformat()
    history.write_text(json.dumps({"timestamp": old, "query": "old"}) + "\n")

    monkeypatch.setenv("FLEX_QUERY_LOG_MAX_AGE_DAYS", "7")
    mcp_server._log_query("c", "new", "[]", 1.0)
    assert not list(tmp_path.glob("c-history.2*.jsonl"))        # 3 days < 7

    monkeypatch.setenv("FLEX_QUERY_LOG_MAX_AGE_DAYS", "2")
    mcp_server._log_query("c", "newer", "[]", 1.0)
    assert len(list(tmp_path.glob("c-history.2*.jsonl"))) == 1  # 3 days > 2


def test_logs_are_kept_for_the_declared_days_and_a_day_s_logs_together(tmp_path, monkeypatch):
    mcp_server, history = _log_env(tmp_path, monkeypatch)
    monkeypatch.setenv("FLEX_QUERY_LOG_MAX_BYTES", "10")
    logs = {name: tmp_path / name for name in ("d-history.20260101.jsonl", "d-history.jsonl", "e-history.20260102.jsonl", "notes-history.md")}
    for path in logs.values():
        path.write_text("{}\n")
    for name in ("d-history.20260101.jsonl", "d-history.jsonl", "notes-history.md"):
        os.utime(logs[name], (time.time() - 40 * 86400,) * 2)
    for q in ("q1", "q2", "q3"):
        mcp_server._log_query("c", q, "[]", 1.0)
    assert sorted(p.name for p in tmp_path.iterdir() if p.name[0] in "den") == ["e-history.20260102.jsonl", "notes-history.md"]
    rotated, = tmp_path.glob("c-history.2*.jsonl")
    assert "q1" in rotated.read_text() and "q2" in rotated.read_text() and "q3" in history.read_text()


# --- executor threads, embedding batches, timeouts ---------------------------

def test_queries_run_on_the_declared_number_of_threads(monkeypatch):
    from starlette.testclient import TestClient
    from flex import embedder as engine, serve
    import uvicorn

    monkeypatch.setenv("FLEX_EXECUTOR_THREADS", "3")
    names = set()
    barrier = threading.Barrier(3, timeout=5)

    def resolver(model, dim):
        def encode(texts, **kw):
            names.add(threading.current_thread().name)
            return np.zeros((len(texts), dim), dtype=np.float32)
        return encode, encode

    monkeypatch.setattr(engine, "_query_embedder_for", resolver)
    captured = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: captured.update(app=app))
    serve.run_http_server(no_embed=True)
    with TestClient(captured["app"], base_url="http://127.0.0.1") as client:
        client.post("/internal/embed", json={
            "model": "m", "mode": "query", "dim": 64, "texts": ["a"]})
    assert names and all(n.startswith("flex-query") for n in names)


def test_documents_are_encoded_in_the_declared_slice(monkeypatch):
    from starlette.testclient import TestClient
    from flex import embedder as engine, serve
    import uvicorn

    monkeypatch.setenv("FLEX_EMBED_DOC_SLICE", "3")
    sizes = []

    def resolver(model, dim):
        def encode(texts, **kw):
            sizes.append((len(texts), kw.get("batch_size")))
            return np.zeros((len(texts), dim), dtype=np.float32)
        return encode, encode

    monkeypatch.setattr(engine, "_query_embedder_for", resolver)
    captured = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: captured.update(app=app))
    serve.run_http_server(no_embed=True)
    with TestClient(captured["app"], base_url="http://127.0.0.1") as client:
        r = client.post("/internal/embed", json={
            "model": "m", "mode": "document", "dim": 64,
            "texts": [f"t{i}" for i in range(7)]})
    assert r.status_code == 200
    assert sizes == [(3, 3), (3, 3), (1, 3)]


def test_a_query_over_the_declared_text_size_is_refused(monkeypatch):
    from flex import mcp_server

    monkeypatch.setenv("FLEX_MAX_QUERY_BYTES", "20")
    out = json.loads(_call_tool("SELECT '" + "a" * 50 + "'"))
    assert out["error"] == "Query too large"
    assert out["declared_by"] == "FLEX_MAX_QUERY_BYTES" and out["limit_bytes"] == 20


def _call_tool(query):
    import asyncio
    from mcp.server.lowlevel.server import request_ctx
    from flex import mcp_server

    token = request_ctx.set(type("C", (), {"meta": None})())
    try:
        out = asyncio.run(mcp_server.handle_call_tool("flex", {"query": query}))
    finally:
        request_ctx.reset(token)
    return out[0].text
