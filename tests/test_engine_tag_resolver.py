"""Tests for `flex.embedder._query_embedder_for` — the tag-driven embedder
resolver (minilm | nomic-v1.5 (int8) | nomic-v1.5-fp32).

The resolver has three branches. int8 is
NOT reproducible cross-ISA and has no CUDA kernels, so int8-tagged cells
must keep being served by the int8 embedder until explicitly re-embedded —
this file's job is to prove the three-way switch never cross-wires a tag to
the wrong model, and that explicit tags fail closed rather than silently
querying a different vector space.
"""
import sqlite3

import numpy as np
import pytest

from flex import embedder as _engine


class _FakeEmbedder:
    """Records which prefix/dim it was called with; returns a deterministic
    unit vector so callers that check shape/normalization still pass."""

    def __init__(self, tag):
        self.tag = tag
        self.calls = []

    def encode(self, text, prefix=None, matryoshka_dim=None, **kw):
        self.calls.append((prefix, matryoshka_dim))
        dim = matryoshka_dim or 768
        v = np.zeros(dim, dtype=np.float32)
        v[0] = 1.0
        return v


@pytest.fixture(autouse=True)
def _reset_singletons(monkeypatch):
    """Every test starts from a clean slate — no leaked singleton from a
    previous test in the same process."""
    monkeypatch.setattr(_engine, "_nomic_embedder", None)
    monkeypatch.setattr(_engine, "_nomic_fp32_embedder", None)
    monkeypatch.setattr(_engine, "_legacy_embedder", None)
    monkeypatch.setattr(_engine, "_embedder", None)


def _install_fake_legacy(monkeypatch, tmp_path, fake):
    model = tmp_path / "model.onnx"
    tokenizer = tmp_path / "tokenizer.json"
    model.write_text("legacy")
    tokenizer.write_text("legacy")
    monkeypatch.setattr(_engine, "_LEGACY_MODEL_PATH", model)
    monkeypatch.setattr(_engine, "_LEGACY_TOKENIZER_PATH", tokenizer)
    monkeypatch.setattr(_engine, "_get_legacy_embedder", lambda: fake)


def test_minilm_tag_uses_legacy_embedder(monkeypatch, tmp_path):
    fake_default = _FakeEmbedder("minilm")
    _install_fake_legacy(monkeypatch, tmp_path, fake_default)

    embed_query, embed_doc = _engine._query_embedder_for("minilm")
    assert embed_query is not None
    embed_query("hello")
    assert fake_default.calls == [("search_query: ", 128)]


def test_absent_tag_uses_legacy_embedder(monkeypatch, tmp_path):
    fake_default = _FakeEmbedder("default")
    _install_fake_legacy(monkeypatch, tmp_path, fake_default)

    embed_query, embed_doc = _engine._query_embedder_for(None)
    assert embed_query is not None
    embed_doc("hi")
    assert fake_default.calls == [("search_document: ", 128)]


def test_legacy_tag_missing_model_fails_closed(monkeypatch, tmp_path):
    monkeypatch.setattr(_engine, "_LEGACY_MODEL_PATH", tmp_path / "missing.onnx")
    monkeypatch.setattr(_engine, "_LEGACY_TOKENIZER_PATH", tmp_path / "missing.json")
    with pytest.raises(RuntimeError, match="legacy minilm database requires"):
        _engine._query_embedder_for(None)


def test_int8_tag_uses_int8_embedder_not_fp32(monkeypatch, tmp_path):
    """The legacy `nomic-v1.5` tag must resolve to the int8 embedder — never
    the fp32 one — so an unconverted cell never gets a mixed-space query."""
    fake_int8 = _FakeEmbedder("int8")
    fake_fp32 = _FakeEmbedder("fp32")
    model_path = tmp_path / "int8.onnx"
    model_path.write_text("exists-check only")

    monkeypatch.setattr(_engine, "_NOMIC_MODEL_PATH", model_path)
    monkeypatch.setattr(_engine, "_get_nomic_embedder", lambda: fake_int8)
    monkeypatch.setattr(_engine, "_get_nomic_fp32_embedder", lambda: fake_fp32)

    embed_query, embed_doc = _engine._query_embedder_for("nomic-v1.5", serve_dim=128)
    embed_query("q")
    embed_doc("d")

    assert fake_int8.calls == [("search_query: ", 128), ("search_document: ", 128)]
    assert fake_fp32.calls == []


def test_fp32_tag_uses_fp32_embedder_not_int8(monkeypatch, tmp_path):
    fake_int8 = _FakeEmbedder("int8")
    fake_fp32 = _FakeEmbedder("fp32")
    model_path = tmp_path / "fp32.onnx"
    model_path.write_text("exists-check only")

    monkeypatch.setattr(_engine, "_NOMIC_FP32_MODEL_PATH", model_path)
    monkeypatch.setattr(_engine, "_get_nomic_fp32_embedder", lambda: fake_fp32)
    monkeypatch.setattr(_engine, "_get_nomic_embedder", lambda: fake_int8)
    monkeypatch.setattr("flex.retrieve.question.available", lambda: False)

    embed_query, embed_doc = _engine._query_embedder_for("nomic-v1.5-fp32", serve_dim=768)
    embed_query("q")
    embed_doc("d")

    assert fake_fp32.calls == [("search_query: ", 768), ("search_document: ", 768)]
    assert fake_int8.calls == []


def test_fp32_questions_go_to_sqlite_ai_and_documents_to_onnx(monkeypatch, tmp_path):
    fake_fp32 = _FakeEmbedder("fp32")
    model_path = tmp_path / "fp32.onnx"
    model_path.write_text("exists-check only")
    asked = []
    monkeypatch.setattr(_engine, "_NOMIC_FP32_MODEL_PATH", model_path)
    monkeypatch.setattr(_engine, "_get_nomic_fp32_embedder", lambda: fake_fp32)
    monkeypatch.setattr("flex.retrieve.question.available", lambda: True)
    monkeypatch.setattr("flex.retrieve.question.embed", lambda text, dim, **kw: asked.append((text, dim)))

    embed_query, embed_doc = _engine._query_embedder_for("nomic-v1.5-fp32", serve_dim=256)
    embed_query("q")
    embed_doc("d")

    assert asked == [("q", 256)]
    assert fake_fp32.calls == [("search_document: ", 256)]


def test_fp32_tag_missing_model_fails_closed(monkeypatch, tmp_path):
    missing_path = tmp_path / "does-not-exist" / "model.onnx"
    monkeypatch.setattr(_engine, "_NOMIC_FP32_MODEL_PATH", missing_path)
    with pytest.raises(RuntimeError, match="requires missing model"):
        _engine._query_embedder_for("nomic-v1.5-fp32")


def test_int8_tag_missing_model_fails_closed(monkeypatch, tmp_path):
    missing_path = tmp_path / "does-not-exist" / "model.onnx"
    monkeypatch.setattr(_engine, "_NOMIC_MODEL_PATH", missing_path)
    with pytest.raises(RuntimeError, match="requires missing model"):
        _engine._query_embedder_for("nomic-v1.5")


def test_unknown_tag_fails_closed():
    with pytest.raises(ValueError, match="unrecognized vec:model"):
        _engine._query_embedder_for("some-future-model")
