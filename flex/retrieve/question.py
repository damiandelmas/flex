"""Questions are embedded by sqlite-ai's `llm_embed_generate`, on every door.

The flexSQL shell embeds a question inside SQL with sqlite-ai and the pinned
Nomic v1.5 GGUF model. The engine uses the same extension and model, so one
question becomes the same vector whichever door it came through, and the same
SQL text runs on the engine and on the shell. The engine's ONNX embedder embeds
documents only.

sqlite-ai keeps its model per connection, so the process holds one connection
with the model loaded (about 550 MB, loaded on first use) and serialises calls
to it. Engine query connections get an `llm_embed_generate` function that calls
that connection; the extension itself is never loaded on a query connection, so
query SQL cannot reach sqlite-ai's other functions (model loading among them).

`FLEX_SQLITE_AI` names the extension (a path without its suffix, as SQLite's
load_extension takes it) and `FLEX_EMBED_MODEL` the GGUF model; both default to
the copies pinned in this repository's `flexsql/`. Without them (an install
that does not carry flexSQL), `available()` is False and the caller keeps its
ONNX query embedder, which produces the same vector space.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from pathlib import Path

import numpy as np

PREFIX = "search_query: "
_ROOT = Path(__file__).resolve().parents[2] / "flexsql"
_lock = threading.Lock()
_conn: sqlite3.Connection | None = None


def extension_path() -> Path:
    return Path(os.environ.get("FLEX_SQLITE_AI", "").strip() or _ROOT / "extensions" / "ai")


def model_path() -> Path:
    return Path(os.environ.get("FLEX_EMBED_MODEL", "").strip() or _ROOT / "models" / "nomic-embed-text-v1.5.f32.gguf")


def available() -> bool:
    ext = extension_path()
    return (ext.is_file() or any(ext.with_suffix(s).is_file() for s in (".so", ".dylib", ".dll"))) and model_path().is_file()


def _connection() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        conn = sqlite3.connect(":memory:", check_same_thread=False)
        conn.enable_load_extension(True)
        try:
            conn.load_extension(str(extension_path()))
        finally:
            conn.enable_load_extension(False)
        conn.execute("SELECT llm_model_load(?, 'gpu_layers=0')", (str(model_path()),))
        conn.execute("SELECT llm_context_create_embedding('embedding_type=FLOAT32')")
        _conn = conn
    return _conn


def generate(text: str) -> bytes:
    """sqlite-ai's llm_embed_generate(text): the full 768-dimension float32 vector."""
    with _lock:
        return _connection().execute("SELECT llm_embed_generate(?)", (text,)).fetchone()[0]


def embed(texts, dim: int = 256, **_ignored) -> np.ndarray:
    """Unit question vectors at dim, shape (n, dim), as the ONNX query embedder returns."""
    if isinstance(texts, str):
        texts = [texts]
    out = np.empty((len(texts), dim), dtype=np.float32)
    for i, text in enumerate(texts):
        v = np.frombuffer(generate(PREFIX + text), dtype=np.float32)[:dim]
        out[i] = v / max(float(np.linalg.norm(v)), 1e-12)
    return out


def _sql_generate(text, _options=None):
    return None if text is None else generate(str(text))


def register(conn: sqlite3.Connection) -> None:
    """Give conn an llm_embed_generate that answers as sqlite-ai's does."""
    conn.create_function("llm_embed_generate", 1, _sql_generate)
    conn.create_function("llm_embed_generate", 2, _sql_generate)
