"""Session ingestion follows the unabridged philosophy.

A limit lives in the contract, never the mechanism: nothing is dropped,
clipped or reshaped at load. Each test here fails if its limit comes back.
"""

from __future__ import annotations

import base64
import json
import sqlite3
import struct
from pathlib import Path

import numpy as np
import pytest

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------------
# Embedding: every chunk whole, as windows within the model's declared limit
# ---------------------------------------------------------------------------

class _Encoding:
    def __init__(self, ids):
        self.ids = ids


class _WordTokenizer:
    """One id per word (ids 10..); [CLS]=1 and [SEP]=2 wrap every encoding."""

    def __init__(self):
        self.vocab = {}

    def no_truncation(self):
        pass

    def no_padding(self):
        pass

    def encode(self, text, add_special_tokens=True):
        ids = [10 + (hash(w) % 50) for w in text.split()]
        return _Encoding(([1] + ids + [2]) if add_special_tokens else ids)

    def encode_batch(self, texts):
        return [self.encode(t) for t in texts]


class _Input:
    def __init__(self, name):
        self.name = name


class _Session:
    """Hidden state of a token is one-hot on its id, so mean pooling is exact."""

    def __init__(self):
        self.calls = []

    def get_inputs(self):
        return [_Input("input_ids"), _Input("attention_mask")]

    def run(self, _outputs, feed):
        ids = feed["input_ids"]
        self.calls.append(ids.copy())
        hidden = np.zeros(ids.shape + (64,), dtype=np.float32)
        for row in range(ids.shape[0]):
            for col in range(ids.shape[1]):
                hidden[row, col, int(ids[row, col]) % 64] = 1.0
        return [hidden]


def _embedder(window_tokens):
    from flex.onnx.embed import ONNXEmbedder

    embedder = ONNXEmbedder(model_path=Path("unused.onnx"), window_tokens=window_tokens)
    embedder._tokenizer = _WordTokenizer()
    embedder._session = _Session()
    return embedder


def test_declared_model_limit_is_the_models_not_512():
    """The model declares 8,192 tokens (sentence_bert_config, tokenizer_config,
    n_positions). 512 tokens and 4,096 characters were the mechanism's own."""
    from flex.onnx import embed

    assert embed.MODEL_MAX_TOKENS == 8192
    assert embed.DEFAULT_WINDOW_TOKENS <= embed.MODEL_MAX_TOKENS
    assert not hasattr(embed, "MAX_CHARS")
    assert not hasattr(embed, "MAX_LENGTH")


def test_window_size_above_the_declared_limit_is_refused(monkeypatch):
    from flex.onnx import embed

    monkeypatch.setenv("FLEX_EMBED_WINDOW_TOKENS", "8193")
    with pytest.raises(ValueError, match="declared input limit"):
        embed.window_tokens_setting()
    monkeypatch.setenv("FLEX_EMBED_WINDOW_TOKENS", "4096")
    assert embed.window_tokens_setting() == 4096


def test_every_token_of_a_long_text_is_embedded_once():
    embedder = _embedder(window_tokens=20)
    words = [f"w{i}" for i in range(1000)]
    text = " ".join(words)
    pooled, windows = embedder.encode(
        [text], prefix="", matryoshka_dim=64, return_windows=True)

    seen = sum(len(call[0]) for call in embedder._session.calls)  # sanity: calls ran
    assert seen > 0
    # 1000 body tokens, 18 per window (20 less [CLS] and [SEP]) -> ceil(1000/18)
    assert windows[0].shape == (56, 64)
    # Token coverage: the window inputs, minus their [CLS]/[SEP], are the text.
    tokenizer = embedder._tokenizer
    expected = tokenizer.encode(text, add_special_tokens=False).ids
    rebuilt = []
    for window in embedder.split_windows(text):
        assert len(window) <= 20
        assert window[0] == 1 and window[-1] == 2
        rebuilt.extend(window[1:-1])
    assert rebuilt == expected
    assert pooled.shape == (1, 64)
    assert abs(float(np.linalg.norm(pooled[0])) - 1.0) < 1e-5


def test_text_past_the_old_4096_character_cut_still_changes_the_vector():
    """If a character or token cut returned, the tail would not move the vector."""
    embedder = _embedder(window_tokens=512)
    head = " ".join(f"alpha{i}" for i in range(900))      # > 4096 characters
    assert len(head) > 4096
    short = embedder.encode([head], prefix="", matryoshka_dim=64)
    long = embedder.encode([head + " " + " ".join(f"omega{i}" for i in range(900))],
                           prefix="", matryoshka_dim=64)
    assert not np.allclose(short, long)


def test_pooled_vector_is_the_token_weighted_mean_of_its_windows():
    embedder = _embedder(window_tokens=12)
    text = " ".join(f"t{i}" for i in range(25))
    pooled, windows = embedder.encode(
        [text], prefix="", matryoshka_dim=64, return_windows=True)
    lengths = [len(w) for w in embedder.split_windows(text)]
    weights = np.array(lengths, dtype=np.float32)
    mean = (windows[0] * weights[:, None]).sum(axis=0) / weights.sum()
    mean /= np.linalg.norm(mean)
    np.testing.assert_allclose(pooled[0], mean, atol=1e-5)


def test_short_text_is_one_window_equal_to_pooled():
    embedder = _embedder(window_tokens=512)
    pooled, windows = embedder.encode(
        ["a short chunk"], prefix="", matryoshka_dim=64, return_windows=True)
    assert windows[0].shape[0] == 1
    np.testing.assert_allclose(pooled[0], windows[0][0], atol=1e-6)


def test_every_window_carries_the_task_prefix():
    embedder = _embedder(window_tokens=12)
    text = " ".join(f"t{i}" for i in range(40))
    windows = embedder.split_windows(text, prefix="search_document: ")
    lead = embedder._tokenizer.encode("search_document: ", add_special_tokens=False).ids
    assert len(windows) > 2
    for window in windows:
        assert window[1:1 + len(lead)] == lead


def test_service_client_sends_text_whole_and_decodes_windows(monkeypatch):
    from flex import semantic_client

    sent = []

    class Response:
        def __init__(self, payload):
            self.payload = payload

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return json.dumps(self.payload).encode()

    def respond(request, timeout):
        body = json.loads(request.data)
        sent.extend(body["texts"])
        assert body.get("windows") is True
        pooled = np.ones((len(body["texts"]), 4), dtype=np.float32)
        multi = np.arange(12, dtype=np.float32).reshape(3, 4)
        return Response({
            "dtype": "float32", "shape": [len(body["texts"]), 4],
            "data": base64.b64encode(pooled.tobytes()).decode(),
            "window_counts": [1, 3],
            "window_shape": [3, 4],
            "window_data": base64.b64encode(multi.tobytes()).decode(),
        })

    monkeypatch.delenv("FLEX_EMBED_REQUEST_BYTES", raising=False)
    monkeypatch.setattr(semantic_client.urllib.request, "urlopen", respond)
    huge = "x" * 2_000_000
    pooled, windows = semantic_client.encode_via_service(
        ["short", huge], model="minilm", mode="document", dim=4, return_windows=True)

    assert sent == ["short", huge]                 # nothing clipped on the way
    assert pooled.shape == (2, 4)
    assert windows[0].shape == (1, 4) and windows[1].shape == (3, 4)
    assert not hasattr(semantic_client, "SERVICE_TEXT_CHARS")


def test_request_size_is_the_serving_value_not_a_second_one(monkeypatch):
    """One name governs the request size: FLEX_MAX_REQUEST_BYTES."""
    from flex import semantic_client

    monkeypatch.delenv("FLEX_EMBED_REQUEST_BYTES", raising=False)
    monkeypatch.setenv("FLEX_MAX_REQUEST_BYTES", "500")
    monkeypatch.setattr(semantic_client, "owner_limits", lambda timeout=None: {})
    with pytest.raises(ValueError, match="FLEX_MAX_REQUEST_BYTES"):
        semantic_client.encode_via_service(
            "y" * 1000, model="minilm", mode="document", dim=4)


def test_single_window_chunks_get_no_window_rows():
    from flex.compile.windows import WINDOW_TABLE, ensure_window_table, store_windows

    db = sqlite3.connect(":memory:")
    ensure_window_table(db)
    assert store_windows(db, "one", np.ones((1, 4), dtype=np.float32)) == 0
    assert store_windows(db, "two", np.ones((3, 4), dtype=np.float32)) == 3
    assert store_windows(db, "two", np.ones((1, 4), dtype=np.float32)) == 0   # shrank
    assert db.execute(f"SELECT COUNT(*) FROM {WINDOW_TABLE}").fetchone()[0] == 0


def _vec(value, dim=4):
    return struct.pack(f"{dim}f", *([value] * dim))


def test_batch_embed_keeps_every_window_vector():
    from flex.modules.claude_code.compile import worker

    db = sqlite3.connect(":memory:")
    worker._ensure_core_tables(db)
    db.execute("INSERT INTO _raw_chunks (id, content, embedding, timestamp) "
               "VALUES ('c1', 'long chunk', NULL, 1)")
    db.commit()

    class Embedder:
        def encode(self, texts, **kw):
            assert kw.get("return_windows")
            wins = [np.array([[1, 0, 0, 0], [0, 1, 0, 0], [0, 0, 1, 0]], dtype=np.float32)
                    for _ in texts]
            return np.ones((len(texts), 4), dtype=np.float32), wins

    done = worker._batch_embed_chunks(db, embedder=Embedder(), quiet=True)
    assert done == 1
    rows = db.execute("SELECT window_index FROM _raw_chunk_windows "
                      "WHERE chunk_id='c1' ORDER BY window_index").fetchall()
    assert [r[0] for r in rows] == [0, 1, 2]
    assert db.execute("SELECT embedding FROM _raw_chunks WHERE id='c1'").fetchone()[0]


def test_reembed_cut_chunks_finds_only_what_the_old_limit_clipped():
    from flex.compile.windows import LEGACY_CUT_CHARS, reembed_cut_chunks
    from flex.modules.claude_code.compile import worker

    db = sqlite3.connect(":memory:")
    worker._ensure_core_tables(db)
    short = "short " * 20
    cut = "word " * (LEGACY_CUT_CHARS // 4)          # past the old character cut
    for chunk_id, text in (("short", short), ("cut", cut)):
        db.execute("INSERT INTO _raw_chunks (id, content, embedding, timestamp) "
                   "VALUES (?, ?, ?, 1)", (chunk_id, text, _vec(0.5)))
        db.execute("INSERT INTO _edges_source (chunk_id, source_id) VALUES (?, 's1')",
                   (chunk_id,))
    db.commit()

    def embed_doc(texts, **kw):
        wins = [np.array([[1, 0, 0, 0], [0, 1, 0, 0]], dtype=np.float32) for _ in texts]
        return np.full((len(texts), 4), 0.5, dtype=np.float32), wins

    dry = reembed_cut_chunks(db, embed_doc, _WordTokenizer(), dry_run=True)
    assert dry["cut_chunks"] == 1 and dry["reembedded"] == 0

    stats = reembed_cut_chunks(db, embed_doc, _WordTokenizer())
    assert stats["reembedded"] == 1 and stats["window_rows"] == 2
    assert db.execute("SELECT COUNT(*) FROM _raw_chunk_windows WHERE chunk_id='short'"
                      ).fetchone()[0] == 0


# ---------------------------------------------------------------------------
# Claude Code
# ---------------------------------------------------------------------------

def _cc_cell(tmp_path):
    from flex.modules.claude_code.compile import worker

    conn = sqlite3.connect(tmp_path / "cc.db")
    conn.row_factory = sqlite3.Row
    worker._ensure_core_tables(conn)
    worker._ensure_content_tables(conn)
    return conn


def _cc_sync(tmp_path, monkeypatch, entries, session_id="cc-session"):
    from flex.modules.claude_code.compile import worker as w

    directory = tmp_path / "claude" / "projects" / "t"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{session_id}.jsonl"
    path.write_text("".join(json.dumps(e) + "\n" for e in entries))
    conn = _cc_cell(tmp_path)
    monkeypatch.setattr(w, "find_jsonl", lambda sid: path if sid == session_id else None)
    monkeypatch.setattr(w, "soma_enrich", None)
    monkeypatch.setattr(w, "soma_insert_edges", None)
    w.sync_session_messages(session_id, conn, skip_embed=True)
    return conn


def _assistant(uuid, items, ts="2026-02-19T15:01:00Z"):
    return {"type": "assistant", "uuid": uuid, "timestamp": ts, "cwd": "/p",
            "message": {"role": "assistant", "content": items}}


def _result_user(uuid, tool_use_id, content, ts="2026-02-19T15:02:00Z"):
    return {"type": "user", "uuid": uuid, "timestamp": ts, "cwd": "/p",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": tool_use_id, "content": content}]}}


def test_cc_short_tool_inputs_and_results_are_stored(tmp_path, monkeypatch):
    """Inputs and results of 10 characters or fewer are kept."""
    entries = [
        _assistant("a1", [{"type": "tool_use", "id": "t1", "name": "Bash",
                           "input": {"command": "ls"}}]),
        _result_user("u1", "t1", "ok"),
    ]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    bodies = {r[0] for r in conn.execute("SELECT content FROM _raw_content")}
    assert '{"command": "ls"}' in bodies
    assert "ok" in bodies


def test_cc_empty_tool_result_is_stored(tmp_path, monkeypatch):
    entries = [
        _assistant("a1", [{"type": "tool_use", "id": "t1", "name": "Bash",
                           "input": {"command": "true"}}]),
        _result_user("u1", "t1", ""),
    ]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    assert "" in {r[0] for r in conn.execute("SELECT content FROM _raw_content")}


def test_cc_thinking_only_line_gets_its_chunk(tmp_path, monkeypatch):
    """The thinking body hangs off a chunk that is written."""
    entries = [_assistant("a1", [{"type": "thinking", "thinking": "weighing the options"}])]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    orphans = conn.execute(
        "SELECT COUNT(*) FROM _edges_raw_content e "
        "LEFT JOIN _raw_chunks c ON c.id = e.chunk_id WHERE c.id IS NULL").fetchone()[0]
    assert orphans == 0
    row = conn.execute("SELECT c.content, m.type FROM _raw_chunks c "
                       "JOIN _types_message m ON m.chunk_id = c.id").fetchone()
    assert row[0] == "weighing the options" and row[1] == "thinking"


def test_cc_target_file_from_any_tool_with_a_path(tmp_path, monkeypatch):
    """target_file is not limited to a few tool names."""
    entries = [_assistant("a1", [
        {"type": "tool_use", "id": "t1", "name": "mcp__fs__read_text_file",
         "input": {"path": "/work/notes.txt"}},
        {"type": "tool_use", "id": "t2", "name": "LS", "input": {"path": "/work"}},
    ])]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    assert conn.execute(
        "SELECT target_file FROM _edges_tool_ops WHERE tool_name = ?",
        ("mcp__fs__read_text_file",)).fetchone()[0] == "/work/notes.txt"


def test_cc_every_string_input_is_searchable(tmp_path, monkeypatch):
    """Edit new text, TodoWrite, MCP and Skill arguments are indexed."""
    entries = [_assistant("a1", [
        {"type": "tool_use", "id": "t1", "name": "Edit",
         "input": {"file_path": "/a.py", "old_string": "x = 1", "new_string": "x = 2  # replaced"}},
        {"type": "tool_use", "id": "t2", "name": "TodoWrite",
         "input": {"todos": [{"content": "write the thing", "status": "pending"}]}},
        {"type": "tool_use", "id": "t3", "name": "Skill", "input": {"skill": "deploy", "args": "prod"}},
    ])]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    # Each call has a row of its own.
    content = "\n".join(r[0] for r in conn.execute("SELECT content FROM _raw_chunks"))
    for needle in ("x = 2  # replaced", "write the thing", "deploy", "prod"):
        assert needle in content


def test_cc_title_is_kept_whole(tmp_path, monkeypatch):
    """Titles are not cut to 250 characters."""
    long_title = "title " * 100
    entries = [
        {"type": "custom-title", "customTitle": long_title, "timestamp": "2026-02-19T15:00:00Z"},
        {"type": "user", "uuid": "u0", "timestamp": "2026-02-19T15:00:01Z", "cwd": "/p",
         "message": {"role": "user", "content": "hello there"}},
    ]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    assert conn.execute("SELECT title FROM _raw_sources").fetchone()[0] == long_title


def test_store_content_raw_keeps_bytes_and_hashes_them(tmp_path):
    """Invalid UTF-8 is not replaced, so the stored hash matches the file."""
    import hashlib

    from flex.modules.claude_code.compile.worker import _store_content_raw

    conn = _cc_cell(tmp_path)
    raw = b"caf\xe9 latin-1 \xff\xfe"
    _store_content_raw(conn, "c1", raw, "_file_backup", 1)
    stored_hash, stored = conn.execute("SELECT hash, content FROM _raw_content").fetchone()
    assert stored_hash == hashlib.sha256(raw).hexdigest()
    assert bytes(stored) == raw
    _store_content_raw(conn, "c2", "plain text", "Bash", 1)
    assert conn.execute("SELECT content FROM _raw_content WHERE tool_name='Bash'"
                        ).fetchone()[0] == "plain text"


def test_file_bodies_have_no_size_floor_or_ceiling(tmp_path, monkeypatch):
    """Under 50 or over 100,000 characters still get sub-chunks."""
    from flex.compile import chunkers
    from flex.modules.claude_code.compile.worker import _ingest_file_body

    monkeypatch.delenv("FLEX_FILE_BODY_MAX_CHARS", raising=False)
    assert chunkers.max_body_size() is None and chunkers.MIN_BODY_SIZE == 0
    conn = _cc_cell(tmp_path)
    assert _ingest_file_body(conn, "p_1", "/tiny.txt", "tiny", "s", 1) == 1
    big = "line of text\n" * 20_000                      # 260,000 characters
    assert _ingest_file_body(conn, "p_2", "/big.txt", big, "s", 1) == 1
    assert conn.execute("SELECT length(content) FROM _raw_chunks WHERE id='p_2:fb:0'"
                        ).fetchone()[0] == len(big)


def test_file_body_ceiling_is_declared_not_built_in(tmp_path, monkeypatch):
    from flex.modules.claude_code.compile.worker import _ingest_file_body

    monkeypatch.setenv("FLEX_FILE_BODY_MAX_CHARS", "100")
    conn = _cc_cell(tmp_path)
    assert _ingest_file_body(conn, "p_1", "/big.txt", "z" * 101, "s", 1) == 0


def test_every_version_of_a_file_stays_indexed(tmp_path):
    """A rewrite keeps the earlier version's sub-chunks."""
    from flex.modules.claude_code.compile.worker import _ingest_file_body

    conn = _cc_cell(tmp_path)
    _ingest_file_body(conn, "p_1", "/f.md", "## A\nfirst version of the section body\n", "s", 1)
    _ingest_file_body(conn, "p_2", "/f.md", "## A\nsecond version of the section body\n", "s", 2)
    ids = {r[0] for r in conn.execute("SELECT id FROM _raw_chunks WHERE id LIKE '%:fb:%'")}
    assert ids == {"p_1:fb:0", "p_2:fb:0"}


# ---------------------------------------------------------------------------
# Codex
# ---------------------------------------------------------------------------

_CODEX_SESSION = "11111111-1111-1111-1111-111111111111"


def _codex_cell(tmp_path):
    from flex.modules.claude_code import ENRICHMENT_STUBS
    from flex.modules.codex.compile import worker as cw

    conn = sqlite3.connect(tmp_path / "codex.db")
    conn.row_factory = sqlite3.Row
    from flex.modules.claude_code.compile.worker import _ensure_content_tables, _ensure_core_tables
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    cw.ensure_codex_tables(conn)
    return conn


def _rollout(tmp_path, records):
    path = tmp_path / "rollout.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in records))
    return path


def _ts(second):
    return f"2026-07-23T14:38:{second:02d}Z"


def _meta(extra=None):
    payload = {"id": _CODEX_SESSION, "cwd": "/w", "timestamp": _ts(0)}
    payload.update(extra or {})
    return {"type": "session_meta", "timestamp": _ts(0), "payload": payload}


def _call(call_id, name, arguments, second):
    return {"type": "response_item", "timestamp": _ts(second), "payload": {
        "type": "function_call", "name": name, "call_id": call_id,
        "arguments": json.dumps(arguments)}}


def _output(call_id, output, second):
    return {"type": "response_item", "timestamp": _ts(second), "payload": {
        "type": "function_call_output", "call_id": call_id, "output": output}}


def _codex_sync(tmp_path, records):
    from flex.modules.codex.compile import worker as cw

    conn = _codex_cell(tmp_path)
    cw._sync_session_jsonl(_rollout(tmp_path, records), conn, thread_meta={})
    return conn


def test_codex_tool_output_is_stored_whole():
    """A long result is not clipped at 1500 characters."""
    import tempfile

    big = "0123456789" * 1000                              # 10,000 characters
    with tempfile.TemporaryDirectory() as tmp:
        conn = _codex_sync(Path(tmp), [
            _meta(),
            _call("c1", "exec_command", {"cmd": "cat big"}, 1),
            _output("c1", big, 2),
        ])
        content = conn.execute(
            "SELECT content FROM _raw_chunks WHERE id = ?", (f"{_CODEX_SESSION}_3",)
        ).fetchone()[0]
        assert content == big
        assert big in {r[0] for r in conn.execute("SELECT content FROM _raw_content")}


def test_codex_no_clip_remains_in_the_loader():
    source = (Path(__file__).resolve().parents[1]
              / "flex/modules/codex/compile/worker.py").read_text()
    for clip in ("[:1500]", "[:200]", "[:300]", "[:500]", "steps[:6]", 'queries"][:3]'):
        assert clip not in source, f"{clip} is back in the Codex loader"


def test_codex_long_assistant_message_and_summaries_are_whole(tmp_path):
    long_text = "assistant words " * 400
    records = [_meta(),
               {"type": "response_item", "timestamp": _ts(1), "payload": {
                   "type": "compaction", "summary": long_text}},
               _call("c1", "write_stdin", {"chars": "k" * 600}, 2),
               _call("c2", "spawn_agent", {"agent_type": "w", "message": "m" * 900}, 3),
               _call("c3", "update_plan", {"plan": [{"step": f"s{i}", "status": "pending"}
                                                     for i in range(9)]}, 4)]
    conn = _codex_sync(tmp_path, records)
    texts = {r[0] for r in conn.execute("SELECT content FROM _raw_chunks")}
    assert long_text in texts
    assert f"write_stdin: {'k' * 600}" in texts
    assert f"spawn_agent[w]: {'m' * 900}" in texts
    plan = next(t for t in texts if t.startswith("TodoWrite:"))
    assert plan.count("[pending]") == 9


def test_codex_short_and_empty_outputs_and_arguments_are_stored(tmp_path):
    """No 10 or 50 character gate, and an empty output has a row."""
    conn = _codex_sync(tmp_path, [
        _meta(),
        _call("c1", "exec_command", {"cmd": "ls"}, 1),
        _output("c1", "ok", 2),
        _call("c2", "exec_command", {"cmd": "true"}, 3),
        _output("c2", "", 4),
    ])
    bodies = {r[0] for r in conn.execute("SELECT content FROM _raw_content")}
    assert "ok" in bodies and "" in bodies
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks WHERE id=?",
                        (f"{_CODEX_SESSION}_5",)).fetchone()[0] == 1


def test_codex_non_string_output_is_stored_as_the_source_gave_it(tmp_path):
    """A dict keeps all of content/text/output/value, and a list is not joined."""
    structured = {"content": "first", "metadata": {"exit_code": 3}, "text": "second"}
    listed = [{"type": "text", "text": "a"}, {"type": "image", "url": "u"}]
    conn = _codex_sync(tmp_path, [
        _meta(),
        _call("c1", "x", {"a": 1}, 1), _output("c1", structured, 2),
        _call("c2", "y", {"a": 2}, 3), _output("c2", listed, 4),
    ])
    bodies = {r[0] for r in conn.execute("SELECT content FROM _raw_content")}
    assert json.dumps(structured, separators=(",", ":")) in bodies
    assert json.dumps(listed, separators=(",", ":")) in bodies


def test_codex_exec_command_end_keeps_stdout_and_stderr(tmp_path):
    """More than exit code, duration, command and status is kept."""
    end = {"type": "event_msg", "timestamp": _ts(3), "payload": {
        "type": "exec_command_end", "call_id": "c1", "exit_code": 1,
        "stdout": "S" * 3000, "stderr": "boom", "duration": {"secs": 1}, "status": "failed"}}
    conn = _codex_sync(tmp_path, [
        _meta(), _call("c1", "exec_command", {"cmd": "make"}, 1), _output("c1", "short", 2), end])
    stored = [r[0] for r in conn.execute(
        "SELECT content FROM _raw_content WHERE tool_name='exec_command_end'")]
    assert stored and json.loads(stored[0])["stdout"] == "S" * 3000
    assert json.loads(stored[0])["stderr"] == "boom"


def test_codex_unchunked_records_are_kept_verbatim(tmp_path):
    """session_meta, turn_context, event_msg, developer messages."""
    meta = _meta({"base_instructions": "be careful", "originator": "cli", "extra_field": 7})
    turn = {"type": "turn_context", "timestamp": _ts(1), "payload": {
        "turn_id": "t1", "cwd": "/w", "model": "m", "summary": "auto", "truncation_policy": {"mode": "tokens"}}}
    token_count = {"type": "event_msg", "timestamp": _ts(2), "payload": {
        "type": "token_count", "info": {"total": 9}}}
    developer = {"type": "response_item", "timestamp": _ts(3), "payload": {
        "type": "message", "role": "developer",
        "content": [{"type": "input_text", "text": "system rules"}]}}
    conn = _codex_sync(tmp_path, [meta, turn, token_count, developer])
    rows = {r[0]: r[1] for r in conn.execute(
        "SELECT record_number, content FROM _raw_records ORDER BY record_number")}
    assert set(rows) == {1, 2, 3, 4}
    assert json.loads(rows[1])["payload"]["extra_field"] == 7
    assert json.loads(rows[2])["payload"]["truncation_policy"] == {"mode": "tokens"}
    assert json.loads(rows[3])["payload"]["type"] == "token_count"
    assert "system rules" in rows[4]


def test_codex_every_file_of_a_patch_gets_an_edge(tmp_path):
    """A multi-file patch keeps every file."""
    patch_text = ("*** Begin Patch\n*** Update File: a.py\n@@\n-x\n+y\n"
                  "*** Update File: b.py\n@@\n-x\n+y\n*** Add File: c.py\n+new\n*** End Patch")
    record = {"type": "response_item", "timestamp": _ts(1), "payload": {
        "type": "custom_tool_call", "name": "apply_patch", "call_id": "p1", "input": patch_text}}
    conn = _codex_sync(tmp_path, [_meta(), record])
    files = [r[0] for r in conn.execute(
        "SELECT file_path FROM _edges_tool_op_files ORDER BY position")]
    assert files == ["a.py", "b.py", "c.py"]


def test_codex_missing_timestamp_stays_null(tmp_path):
    """A record without a timestamp is not stamped with the current time."""
    from flex.modules.codex.compile import worker as cw

    meta_no_ts = {"type": "session_meta", "payload": {"id": _CODEX_SESSION, "cwd": "/w"}}
    record = {"type": "response_item", "payload": {
        "type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]}}
    conn = _codex_cell(tmp_path)
    cw._sync_session_jsonl(_rollout(tmp_path, [meta_no_ts, record]), conn, thread_meta={})
    assert conn.execute("SELECT timestamp FROM _raw_chunks").fetchone()[0] is None


def test_codex_empty_session_keeps_its_source_row(tmp_path):
    """Stubs explain provenance and are kept."""
    conn = _codex_sync(tmp_path, [_meta()])
    assert conn.execute("SELECT COUNT(*) FROM _raw_sources WHERE source_id=?",
                        (_CODEX_SESSION,)).fetchone()[0] == 1


def test_codex_failed_insert_leaves_a_debt_row(tmp_path, monkeypatch):
    """An insert failure is not skipped with the receipt advancing."""
    from flex.modules.codex.compile import worker as cw

    conn = _codex_cell(tmp_path)

    def boom(*_a, **_k):
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(cw, "insert_chunk_atom", boom)
    cw._sync_session_jsonl(_rollout(tmp_path, [_meta(), {
        "type": "response_item", "timestamp": _ts(1), "payload": {
            "type": "message", "role": "user",
            "content": [{"type": "input_text", "text": "hello"}]}}]), conn, thread_meta={})
    row = conn.execute("SELECT stage, ref, detail FROM _ingest_debt").fetchone()
    assert row[0] == "codex.chunk" and "disk full" in row[2]


def test_codex_job_items_are_all_kept(tmp_path):
    """One row per thread would keep one of several assigned items."""
    from flex.modules.codex.compile import worker as cw

    state = tmp_path / "state_5.sqlite"
    db = sqlite3.connect(state)
    db.executescript("""
        CREATE TABLE agent_jobs (id TEXT, name TEXT, instruction TEXT);
        CREATE TABLE agent_job_items (assigned_thread_id TEXT, job_id TEXT, item_id TEXT,
                                      row_index INTEGER, row_json TEXT);
        INSERT INTO agent_jobs VALUES ('j','job','do it');
        INSERT INTO agent_job_items VALUES ('T','j','i1',0,'{}'),('T','j','i2',1,'{}');
    """)
    db.commit()
    db.close()
    assert [i["item_id"] for i in cw._load_job_items(state)["T"]] == ["i1", "i2"]

    conn = _codex_cell(tmp_path)
    cw._sync_session_jsonl(_rollout(tmp_path, [_meta({"id": "T"})]), conn, thread_meta={},
                           job_items=cw._load_job_items(state))
    assert conn.execute("SELECT COUNT(*) FROM _types_codex_job WHERE source_id='T'"
                        ).fetchone()[0] == 2


def test_codex_job_table_with_the_old_single_key_is_widened(tmp_path):
    from flex.modules.codex.compile import worker as cw

    conn = sqlite3.connect(tmp_path / "old.db")
    conn.execute("CREATE TABLE _types_codex_job (source_id TEXT PRIMARY KEY, job_id TEXT, "
                 "job_name TEXT, job_instruction TEXT, item_id TEXT, row_index INTEGER, row_json TEXT)")
    conn.execute("INSERT INTO _types_codex_job VALUES ('s','j','n','i','a',0,'{}')")
    cw.ensure_codex_tables(conn)
    conn.execute("INSERT INTO _types_codex_job VALUES ('s','j','n','i','b',1,'{}')")
    assert conn.execute("SELECT COUNT(*) FROM _types_codex_job").fetchone()[0] == 2


def test_codex_declared_sessions_directory_is_accepted(tmp_path):
    """A configured entry counts whatever its directory is named."""
    from flex.modules.codex import sources

    source = sources._source_from_entry(
        {"sessions_dir": str(tmp_path / "rollouts")},
        source_kind="explicit", source_field="f", source_order=1)
    assert source is not None
    assert source.sessions_dir == tmp_path / "rollouts"


# ---------------------------------------------------------------------------
# Pi
# ---------------------------------------------------------------------------

def test_pi_title_is_kept_whole(tmp_path):
    """The title is not first_user_prompt cut at 160."""
    from tests.test_pi_public_surface import _cell
    from flex.modules.pi.compile.worker import transpile

    long_prompt = "describe " * 60
    root = tmp_path / "sessions" / "--repo--"
    root.mkdir(parents=True)
    (root / "2026-08-21T00-00-00-000Z_pi-long.jsonl").write_text("".join(
        json.dumps(e) + "\n" for e in [
            {"type": "session", "version": 3, "id": "pi-long",
             "timestamp": "2026-08-21T00:00:00.000Z", "cwd": "/repo"},
            {"type": "message", "id": "u1", "parentId": None,
             "timestamp": "2026-08-21T00:00:03.000Z",
             "message": {"role": "user", "content": long_prompt}},
        ]))
    conn = _cell(tmp_path / "pi.db")
    transpile(tmp_path / "sessions", conn)
    title = conn.execute("SELECT title FROM _raw_sources WHERE source_id='pi-long'").fetchone()[0]
    assert title == long_prompt.strip()


def test_pi_refresh_pass_is_unlimited_unless_declared(monkeypatch):
    """A pass is not limited to 20 sessions."""
    from flex.modules.pi import refresh

    monkeypatch.delenv("FLEX_PI_REFRESH_BATCH", raising=False)
    assert refresh._refresh_batch() is None
    monkeypatch.setenv("FLEX_PI_REFRESH_BATCH", "3")
    assert refresh._refresh_batch() == 3
    assert not hasattr(refresh, "_REFRESH_BATCH")


def test_pi_file_body_failure_propagates(monkeypatch):
    """A failure is not printed with the receipt recorded anyway."""
    from flex.modules.pi.compile import worker as pw

    def boom(*_a, **_k):
        raise RuntimeError("body failed")

    monkeypatch.setattr(pw, "insert_chunk_atom", lambda *_a, **_k: True)
    monkeypatch.setattr(pw, "_store_content_raw", lambda *_a, **_k: None)
    monkeypatch.setattr(pw, "_ingest_file_body", boom)

    class Conn:
        def execute(self, *_a, **_k):
            return self

    chunk = {"id": "x", "tool_name": "multiedit", "target_file": "/f", "content": "c",
             "doc_id": "d", "timestamp": 1, "type": "tool_call"}
    with pytest.raises(RuntimeError, match="body failed"):
        pw._insert_pi_chunk(Conn(), chunk, {"raw": 1})


def test_pi_file_body_index_covers_multiedit_grep_and_glob(monkeypatch):
    """multiedit, grep and glob are included."""
    from flex.modules.pi.compile import worker as pw

    seen = []
    monkeypatch.setattr(pw, "insert_chunk_atom", lambda *_a, **_k: True)
    monkeypatch.setattr(pw, "_store_content_raw", lambda *_a, **_k: None)
    monkeypatch.setattr(pw, "_ingest_file_body", lambda *a, **k: seen.append(a[2]))
    monkeypatch.setattr(pw, "soma_enrich_operation", None)

    class Conn:
        def execute(self, *_a, **_k):
            return self

    for tool in ("multiedit", "grep", "glob"):
        pw._insert_pi_chunk(Conn(), {"id": tool, "tool_name": tool, "target_file": f"/{tool}",
                                      "content": "c", "doc_id": "d", "timestamp": 1,
                                      "type": "tool_call"}, {})
    assert seen == ["/multiedit", "/grep", "/glob"]


# ---------------------------------------------------------------------------
# What the skills need from the loader
# ---------------------------------------------------------------------------

def test_cc_agent_calls_get_delegation_edges(tmp_path, monkeypatch):
    """Agent launches produce edges, as the old name Task does."""
    entries = [
        _assistant("a1", [{"type": "tool_use", "id": "t1", "name": "Agent",
                           "input": {"subagent_type": "explorer", "prompt": "look around"}}]),
        _result_user("u1", "t1", "done\nagentId: abc123def"),
    ]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    row = conn.execute("SELECT child_session_id, agent_type FROM _edges_delegations").fetchone()
    assert tuple(row) == ("agent-abc123def", "explorer")


def test_cc_every_line_is_kept_with_uuid_and_parent(tmp_path, monkeypatch):
    """tool-result lines, progress, system and attachment entries."""
    entries = [
        {"type": "user", "uuid": "u0", "parentUuid": None, "timestamp": "2026-02-19T15:00:00Z",
         "cwd": "/p", "message": {"role": "user", "content": "hello"}},
        _assistant("a1", [{"type": "tool_use", "id": "t1", "name": "Bash",
                           "input": {"command": "ls"}}]),
        {**_result_user("u1", "t1", "out"), "parentUuid": "a1"},
        {"type": "attachment", "uuid": "at1", "parentUuid": "u1",
         "timestamp": "2026-02-19T15:03:00Z", "attachment": {"type": "system-reminder", "text": "R"}},
        {"type": "progress", "uuid": "p1", "parentUuid": "a1", "data": {"x": 1}},
        {"type": "system", "uuid": "s1", "parentUuid": "u1", "content": "note"},
    ]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    rows = {r[0]: tuple(r)[1:] for r in conn.execute(
        "SELECT line_number, entry_type, entry_uuid, parent_uuid FROM _raw_entries")}
    assert rows[3] == ("user", "u1", "a1")             # the tool-result carrier
    assert rows[4] == ("attachment", "at1", "u1")
    assert rows[5][0] == "progress" and rows[6][0] == "system"
    assert rows[1] == ("user", "u0", None)             # a line that became a chunk
    assert rows[2][0] == "assistant"
    assert len(rows) == len(entries)                   # counts reconcile to the file
    assert [json.loads(r[0]) for r in conn.execute(
        "SELECT content FROM _raw_entries ORDER BY line_number")] == entries
    assert json.loads(conn.execute(
        "SELECT content FROM _raw_entries WHERE line_number=4").fetchone()[0]
    )["attachment"]["text"] == "R"


def test_cc_failed_tool_result_clears_success_and_keeps_its_status_body(tmp_path, monkeypatch):
    """success is not 1 on every call, and the status body is stored."""
    ok = _assistant("a1", [{"type": "tool_use", "id": "t1", "name": "Bash",
                            "input": {"command": "false"}},
                           {"type": "tool_use", "id": "t2", "name": "Read",
                            "input": {"file_path": "/x"}}])
    failed = _result_user("u1", "t1", "Exit code 1")
    failed["message"]["content"][0]["is_error"] = True
    failed["toolUseResult"] = {"stdout": "", "stderr": "boom", "interrupted": False}
    entries = [ok, failed]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    assert conn.execute("SELECT success FROM _edges_tool_ops WHERE tool_name='Bash'"
                        ).fetchone()[0] == 0
    status = [r[0] for r in conn.execute(
        "SELECT content FROM _raw_content WHERE tool_name='Bash_end'")]
    assert status and json.loads(status[0])["stderr"] == "boom"


def test_cc_snapshot_keeps_the_path_to_backup_key(tmp_path, monkeypatch):
    """Bodies are stored once by hash, and each path is still kept."""
    session_id = "cc-session"
    backups = tmp_path / "home" / ".claude" / "file-history" / session_id
    backups.mkdir(parents=True)
    (backups / "abc@v1").write_bytes(b"same body")
    (backups / "def@v1").write_bytes(b"same body")          # identical body, other file
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    entries = [
        {"type": "user", "uuid": "m1", "timestamp": "2026-02-19T15:00:00Z", "cwd": "/p",
         "message": {"role": "user", "content": "go"}},
        {"type": "file-history-snapshot", "messageId": "m1", "snapshot": {"messageId": "m1",
         "trackedFileBackups": {"/a.txt": {"backupFileName": "abc@v1"},
                                "/b.txt": {"backupFileName": "def@v1"}}}},
    ]
    conn = _cc_sync(tmp_path, monkeypatch, entries, session_id)
    rows = {tuple(r) for r in conn.execute(
        "SELECT file_path, backup_file_name FROM _edges_file_backup")}
    assert rows == {("/a.txt", "abc@v1"), ("/b.txt", "def@v1")}
    assert conn.execute("SELECT COUNT(DISTINCT content_hash) FROM _edges_file_backup"
                        ).fetchone()[0] == 1


def test_cc_line_with_invalid_utf8_does_not_lose_the_session(tmp_path, monkeypatch):
    """One bad byte does not make the whole file fail to read."""
    from flex.modules.claude_code.compile import worker as w

    directory = tmp_path / "claude" / "projects" / "t"
    directory.mkdir(parents=True)
    path = directory / "cc-session.jsonl"
    good = json.dumps({"type": "user", "uuid": "u1", "timestamp": "2026-02-19T15:00:00Z",
                       "cwd": "/p", "message": {"role": "user", "content": "kept"}}).encode()
    bad = b'{"type": "user", "uuid": "u2", "message": {"role": "user", "content": "bad \xff"}}'
    path.write_bytes(good + b"\n" + bad + b"\n")
    conn = _cc_cell(tmp_path)
    monkeypatch.setattr(w, "find_jsonl", lambda sid: path)
    monkeypatch.setattr(w, "soma_enrich", None)
    monkeypatch.setattr(w, "soma_insert_edges", None)
    w.sync_session_messages("cc-session", conn, skip_embed=True)
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 2
    assert conn.execute("SELECT ref FROM _ingest_debt").fetchone()[0] == "2"


def test_codex_base_instructions_and_compaction_are_loaded(tmp_path):
    """session_meta base_instructions and compaction events are kept."""
    records = [
        _meta({"base_instructions": {"text": "You are Codex."}}),
        {"type": "compacted", "timestamp": _ts(1), "payload": {"message": "summary of the thread"}},
        {"type": "event_msg", "timestamp": _ts(2), "payload": {"type": "context_compacted"}},
    ]
    conn = _codex_sync(tmp_path, records)
    meta = json.loads(conn.execute(
        "SELECT content FROM _raw_records WHERE record_number=1").fetchone()[0])
    assert meta["payload"]["base_instructions"]["text"] == "You are Codex."
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks WHERE content='summary of the thread'"
                        ).fetchone()[0] == 1
    assert conn.execute("SELECT payload_type FROM _raw_records WHERE record_number=3"
                        ).fetchone()[0] == "context_compacted"


def test_codex_patch_files_get_one_observation_row_each(tmp_path):
    """The observation names every file of a multi-file patch."""
    patch_text = ("*** Begin Patch\n*** Add File: /w/story.md\n+x\n"
                  "*** Add File: /w/timeline.md\n+y\n*** End Patch")
    record = {"type": "response_item", "timestamp": _ts(1), "payload": {
        "type": "custom_tool_call", "name": "apply_patch", "call_id": "p1", "input": patch_text}}
    conn = _codex_sync(tmp_path, [_meta(), record])
    rows = [tuple(r) for r in conn.execute(
        "SELECT ordinal, path_basename, operation_type FROM _enrich_observation_files "
        "ORDER BY ordinal")]
    assert rows == [(0, "story.md", "mutation"), (1, "timeline.md", "mutation")]


def test_codex_patch_carried_through_exec_is_a_mutation_per_file(tmp_path):
    """An apply_patch heredoc inside exec_command is more than shell evidence."""
    cmd = ("apply_patch <<'EOF'\n*** Begin Patch\n*** Update File: /w/a.py\n@@\n-1\n+2\n"
           "*** Update File: /w/b.py\n@@\n-1\n+2\n*** End Patch\nEOF")
    conn = _codex_sync(tmp_path, [_meta(), _call("c1", "exec_command", {"cmd": cmd}, 1)])
    rows = [tuple(r) for r in conn.execute(
        "SELECT path_basename, operation_type FROM _enrich_observation_files ORDER BY ordinal")]
    assert rows == [("a.py", "mutation"), ("b.py", "mutation")]
    assert conn.execute("SELECT operation_type FROM _enrich_observations").fetchone()[0] == "mutation"
    assert conn.execute("SELECT origin FROM _edges_tool_op_files").fetchone()[0] == "exec_patch"


def test_native_record_backfill_fills_sessions_loaded_before_the_tables(tmp_path):
    """The loaders never revisit lines below the last chunk; the backfill does."""
    from flex.modules.claude_code.manage import backfill_native as bf

    records = [
        _meta({"base_instructions": "x"}),
        {"type": "response_item", "timestamp": _ts(1), "payload": {
            "type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]}},
        {"type": "event_msg", "timestamp": _ts(2), "payload": {"type": "token_count"}},
    ]
    conn = _codex_sync(tmp_path, records)
    conn.execute("UPDATE _types_codex_source SET rollout_path=?",
                 (str(tmp_path / "rollout.jsonl"),)) if conn.execute(
        "SELECT COUNT(*) FROM _types_codex_source").fetchone()[0] else conn.execute(
        "INSERT INTO _types_codex_source (session_id, rollout_path) VALUES (?, ?)",
        (_CODEX_SESSION, str(tmp_path / "rollout.jsonl")))
    conn.execute("DELETE FROM _raw_records")
    assert bf.backfill_codex(conn, dry_run=True)["records"] == 2
    assert conn.execute("SELECT COUNT(*) FROM _raw_records").fetchone()[0] == 0
    assert bf.backfill_codex(conn)["records"] == 2
    assert [r[0] for r in conn.execute("SELECT record_number FROM _raw_records ORDER BY 1")] == [1, 3]


def test_claude_code_native_entry_backfill(tmp_path, monkeypatch):
    from flex.modules.claude_code.manage import backfill_native as bf

    entries = [
        {"type": "user", "uuid": "u0", "timestamp": "2026-02-19T15:00:00Z", "cwd": "/p",
         "message": {"role": "user", "content": "hello"}},
        {"type": "progress", "uuid": "p1", "parentUuid": "u0", "data": {}},
    ]
    conn = _cc_sync(tmp_path, monkeypatch, entries)
    conn.execute("DELETE FROM _raw_entries")
    path = tmp_path / "claude" / "projects" / "t" / "cc-session.jsonl"
    stats = bf.backfill_claude_code(conn, find_jsonl=lambda sid: path)
    assert stats["records"] == 2
    assert [tuple(r) for r in conn.execute(
        "SELECT entry_type, entry_uuid, parent_uuid FROM _raw_entries ORDER BY line_number")] == [
        ("user", "u0", None), ("progress", "p1", "u0")]
    assert bf.backfill_claude_code(conn, find_jsonl=lambda sid: path)["records"] == 0
    # A last line still being written is left for the loader, not stored as broken.
    with open(path, "a") as handle:
        handle.write('{"type": "assi')
    assert bf.backfill_claude_code(conn, find_jsonl=lambda sid: path)["records"] == 0
