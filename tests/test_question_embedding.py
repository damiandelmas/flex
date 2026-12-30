"""Questions are embedded by sqlite-ai on the engine, as on the flexSQL shell."""

import sqlite3
import subprocess
from pathlib import Path

import numpy as np
import pytest

from flex.retrieve import question

pytestmark = pytest.mark.skipif(not question.available(), reason="sqlite-ai or its model is not installed")

LAUNCHER = Path(__file__).resolve().parents[1] / "flexsql" / "sqlite3"
QUESTIONS = ["how the engine stores vectors", "sqlite as agent memory", "what flex is meant to be"]


def _shell_vector(text: str) -> np.ndarray:
    sql = f"SELECT hex(llm_embed_generate('search_query: ' || '{text}'));"
    out = subprocess.run([str(LAUNCHER), "-readonly", ":memory:", sql], capture_output=True, text=True, check=True)
    return np.frombuffer(bytes.fromhex(out.stdout.strip()), dtype=np.float32)


def test_engine_question_vector_is_the_shells():
    for text in QUESTIONS:
        shell = _shell_vector(text)[:256]
        shell = shell / np.linalg.norm(shell)
        engine = question.embed(text, 256)[0]
        assert float(engine @ shell) >= 0.99999


def test_engine_query_embedder_uses_sqlite_ai():
    from flex.embedder import _query_embedder_for
    embed_query, _ = _query_embedder_for("nomic-v1.5-fp32", 256)
    got = np.asarray(embed_query(QUESTIONS[0]), dtype=np.float32)
    assert got.shape == (1, 256)
    assert np.array_equal(got, question.embed(QUESTIONS[0], 256))


def test_query_connection_gets_llm_embed_generate_and_nothing_else():
    conn = sqlite3.connect(":memory:")
    question.register(conn)
    blob = conn.execute("SELECT llm_embed_generate('search_query: x')").fetchone()[0]
    assert len(blob) == 768 * 4
    assert conn.execute("SELECT llm_embed_generate(NULL)").fetchone()[0] is None
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("SELECT llm_model_load('/tmp/anything.gguf')")
