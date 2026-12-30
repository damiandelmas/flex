import base64
import json

import numpy as np
import pytest


pytestmark = pytest.mark.unit


class _Response:
    def __init__(self, payload):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def read(self):
        return json.dumps(self.payload).encode()


def test_semantic_client_decodes_float32_vectors(monkeypatch):
    from flex import semantic_client

    vectors = np.arange(12, dtype=np.float32).reshape(2, 6)
    monkeypatch.setattr(
        semantic_client.urllib.request,
        "urlopen",
        lambda _request, timeout: _Response({
            "dtype": "float32",
            "shape": [2, 6],
            "data": base64.b64encode(vectors.tobytes()).decode("ascii"),
        }),
    )

    result = semantic_client.encode_via_service(
        ["one", "two"], model="nomic-v1.5-fp32", mode="document", dim=6,
    )

    np.testing.assert_array_equal(result, vectors)


def test_coding_agent_worker_routes_nomic_embedding_to_service(monkeypatch):
    from flex.modules.claude_code.compile import worker

    seen = {}
    monkeypatch.setenv("FLEX_EMBED_SERVICE_ONLY", "1")
    # The encode only reads the tag; stamping the contract (a write) must not
    # happen while the HTTP call is in flight.
    monkeypatch.setattr(
        "flex.compile.embed.ensure_initial_vector_contract",
        lambda _conn: pytest.fail("contract must not be written before the encode"),
    )
    monkeypatch.setattr(worker, "_peek_vector_contract", lambda _conn: "nomic-v1.5-fp32")
    monkeypatch.setattr(
        "flex.semantic_client.encode_via_service",
        lambda texts, **kwargs: seen.update(texts=texts, **kwargs)
        or np.zeros((len(texts), 768), dtype=np.float32),
    )

    import sqlite3
    # A fresh cell (no stamped tag) embeds under the declared process default,
    # the value its contract stamp will record.
    result = worker._encode_for_cell(sqlite3.connect(":memory:"), ["hello"])

    assert result.shape == (1, 768)
    assert seen == {
        "texts": ["hello"],
        "model": "nomic-v1.5-fp32",
        "mode": "document",
        "dim": 768,
        "window_tokens": 2048,
    }


def _owner(monkeypatch, semantic_client, limits, seen=None):
    """A fake owner that declares ``limits`` and answers embeddings."""
    seen = seen if seen is not None else {"posts": []}

    def respond(request, timeout):
        if request.get_method() == "GET":
            assert request.full_url.endswith("/internal/embed/limits")
            seen["timeouts"] = seen.get("timeouts", []) + [timeout]
            return _Response(limits)
        values = json.loads(request.data)["texts"]
        seen["posts"].append(values)
        seen.setdefault("timeouts", []).append(timeout)
        vectors = np.array(
            [[len(v), 1] for v in values], dtype=np.float32)
        return _Response({"dtype": "float32", "shape": list(vectors.shape),
                          "data": base64.b64encode(vectors.tobytes()).decode()})

    monkeypatch.setattr(semantic_client.urllib.request, "urlopen", respond)
    return seen


def test_ingest_commit_is_split_to_the_limits_the_owner_declares(monkeypatch):
    from flex import semantic_client

    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": 64, "max_request_bytes": 1_000_000})

    result = semantic_client.encode_via_service(
        [str(i) for i in range(500)], model="minilm", mode="document", dim=2)

    assert sum(len(batch) for batch in seen["posts"]) == 500
    assert max(len(batch) for batch in seen["posts"]) <= 64
    assert result.shape == (500, 2)


def test_the_client_holds_no_limit_of_its_own(monkeypatch):
    """An owner that declares nothing receives one whole request."""
    from flex import semantic_client

    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": None, "max_request_bytes": None})

    semantic_client.encode_via_service(
        [str(i) for i in range(500)], model="minilm", mode="document", dim=2)

    assert [len(batch) for batch in seen["posts"]] == [500]


def test_the_owners_declared_limits_follow_the_owner_not_the_client(monkeypatch):
    from flex import semantic_client

    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": 10, "max_request_bytes": None})

    semantic_client.encode_via_service(
        ["a"] * 25, model="minilm", mode="document", dim=2)

    assert max(len(batch) for batch in seen["posts"]) <= 10


def test_a_service_that_does_not_answer_gets_the_clients_declared_defaults(monkeypatch):
    from flex import semantic_client

    posts = []

    def respond(request, timeout):
        if request.get_method() == "GET":
            raise semantic_client.urllib.error.HTTPError(
                request.full_url, 404, "not found", {}, None)
        values = json.loads(request.data)["texts"]
        posts.append(len(values))
        vectors = np.ones((len(values), 2), dtype=np.float32)
        return _Response({"dtype": "float32", "shape": list(vectors.shape),
                          "data": base64.b64encode(vectors.tobytes()).decode()})

    monkeypatch.setattr(semantic_client.urllib.request, "urlopen", respond)

    semantic_client.encode_via_service(
        ["a"] * 100, model="minilm", mode="document", dim=2)

    assert sum(posts) == 100 and max(posts) <= 64  # FLEX_EMBED_MAX_TEXTS default 64


def test_text_is_sent_whole_for_the_owner_to_cut(monkeypatch):
    from flex import semantic_client

    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": None, "max_request_bytes": None})
    huge = "x" * 2_000_000

    semantic_client.encode_via_service(
        ["short", huge], model="minilm", mode="document", dim=2)

    assert seen["posts"] == [["short", huge]]   # not clipped to 4096


def test_one_text_over_the_owners_byte_limit_is_refused_with_the_owners_limit(monkeypatch):
    from flex import semantic_client

    _owner(monkeypatch, semantic_client,
           {"max_texts": None, "max_request_bytes": 1_000})

    with pytest.raises(ValueError, match="declared request limit of 1000 bytes"):
        semantic_client.encode_via_service(
            ["x" * 5_000], model="minilm", mode="document", dim=2)


def test_request_time_budget_is_declared_300s_and_zero_means_none(monkeypatch):
    from flex import semantic_client

    monkeypatch.delenv("FLEX_EMBED_TIMEOUT_S", raising=False)
    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": None, "max_request_bytes": None})

    semantic_client.encode_via_service(["a"], model="m", mode="document", dim=2)
    assert set(seen["timeouts"]) == {300.0}

    # 30 s more per window the text can fill (3 chars a token, 2048-token window)
    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": None, "max_request_bytes": None})
    semantic_client.encode_via_service(
        ["x" * (3 * 2048 * 2)], model="m", mode="document", dim=2)
    assert set(seen["timeouts"]) == {300.0 + 30 * 2}

    monkeypatch.setenv("FLEX_EMBED_TIMEOUT_S", "0")
    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": None, "max_request_bytes": None})
    semantic_client.encode_via_service(["a"], model="m", mode="document", dim=2)
    assert set(seen["timeouts"]) == {None}
    monkeypatch.delenv("FLEX_EMBED_TIMEOUT_S")

    monkeypatch.setenv("FLEX_EMBED_TIMEOUT_S", "45")
    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": None, "max_request_bytes": None})
    semantic_client.encode_via_service(["a"], model="m", mode="document", dim=2)
    assert set(seen["timeouts"]) == {45.0}


def test_document_encoder_carries_the_declared_timeout(monkeypatch):
    from flex import semantic_client

    seen = _owner(monkeypatch, semantic_client,
                  {"max_texts": None, "max_request_bytes": None})

    semantic_client.document_encoder("nomic-v1.5-fp32", 2, timeout=7.5)(["a"])

    assert set(seen["timeouts"]) == {7.5}


def test_document_encoder_has_no_default_model():
    from flex import semantic_client

    with pytest.raises(ValueError, match="vec:model"):
        semantic_client.document_encoder(None, 128)
    with pytest.raises(ValueError, match="vec:model"):
        semantic_client.document_encoder("", 128)
