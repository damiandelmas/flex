"""Public embedding-distribution contract."""

import hashlib
import sqlite3


def _cell():
    db = sqlite3.connect(":memory:")
    db.executescript(
        """
        CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE _raw_sources(
            source_id TEXT PRIMARY KEY,
            embedding BLOB
        );
        CREATE TABLE _raw_chunks(
            id TEXT PRIMARY KEY,
            content TEXT,
            embedding BLOB,
            source_id TEXT
        );
        """
    )
    return db


def test_first_embedding_stamps_fp32_space(monkeypatch):
    from flex.compile import embed as embed_mod

    db = _cell()
    db.execute("INSERT INTO _raw_sources VALUES ('s', NULL)")
    db.execute("INSERT INTO _raw_chunks VALUES ('c', 'hello', NULL, 's')")
    monkeypatch.setattr(embed_mod, "_python_embed", lambda *a, **k: 1)

    assert embed_mod.embed_new(db) == 1
    meta = dict(db.execute("SELECT key, value FROM _meta"))
    assert meta["vec:model"] == "nomic-v1.5-fp32"
    assert meta["vec:serve_dim"] == "256"
    assert meta["embedding_dim"] == "768"


def test_partial_legacy_cell_is_never_retagged(monkeypatch):
    from flex.compile import embed as embed_mod

    db = _cell()
    db.execute("INSERT INTO _raw_sources VALUES ('s', NULL)")
    db.execute("INSERT INTO _raw_chunks VALUES ('old', 'old', zeroblob(512), 's')")
    db.execute("INSERT INTO _raw_chunks VALUES ('new', 'new', NULL, 's')")
    monkeypatch.setattr(embed_mod, "_try_rust_embed", lambda _db: 1)

    assert embed_mod.embed_new(db) == 1
    assert db.execute(
        "SELECT value FROM _meta WHERE key='vec:model'"
    ).fetchone() is None


def test_fetch_installs_pinned_files_atomically(monkeypatch, tmp_path):
    from flex.onnx import fetch

    payloads = {
        "model.onnx": b"fp32-model",
        "tokenizer.json": b"tokenizer",
    }
    files = [
        (name, name, hashlib.sha256(body).hexdigest())
        for name, body in payloads.items()
    ]
    monkeypatch.setattr(fetch, "MODEL_DIR", tmp_path / "models")
    monkeypatch.setattr(fetch, "FILES", files)

    def fake_download(url, target):
        name = url.split("/")[-1].split("?")[0]
        target.write_bytes(payloads[name])

    monkeypatch.setattr(fetch, "_download", fake_download)

    dest = fetch.download_model()
    assert fetch.model_ready()
    assert {p.name for p in dest.iterdir()} == set(payloads)
    assert not list(dest.glob("*.part"))
