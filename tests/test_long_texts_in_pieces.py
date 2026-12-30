"""A text of many windows is embedded over several calls, and holds no other up."""
import sqlite3
import time

import numpy as np
import pytest

import flex.modules.claude_code.compile.worker as w
from flex import semantic_client
from flex.compile import windows
from flex.onnx.embed import ONNXEmbedder


class Model(ONNXEmbedder):
    """The real cutting, batching and pooling over a stand-in for the network."""

    def __init__(self):
        self.window_tokens = 8

    def split_windows(self, text, prefix="", window_tokens=None):
        words = text.split() or [""]
        return [[len(x) + 1 for x in words[i:i + 8]] for i in range(0, len(words), 8)]

    def _run_windows(self, batch, normalize):
        out = np.stack([np.random.default_rng(sum(ids) * 31 + len(ids)).normal(size=768) for ids in batch]).astype(np.float32)
        return out / np.linalg.norm(out, axis=1, keepdims=True)


LONG = " ".join("x" * (i % 13 + 1) for i in range(8 * 11 + 3))     # 12 windows, the last one short


@pytest.fixture
def cell(monkeypatch):
    model, calls = Model(), []

    def ranged(text, start, count, *, model=None, dim, window_tokens=None, timeout=None):
        calls.append((text[:9], start))
        return cell.model.encode(text, matryoshka_dim=dim, window_range=(start, count))

    def whole(texts, return_windows=False, **_):
        calls.extend((t[:9], None) for t in texts)
        return cell.model.encode(texts, matryoshka_dim=768, return_windows=return_windows)

    monkeypatch.setenv("FLEX_EMBED_SERVICE_ONLY", "1")
    monkeypatch.setattr(semantic_client, "encode_window_range", ranged)
    monkeypatch.setattr(semantic_client, "encode_via_service", whole)
    monkeypatch.setattr(w, "LONG_TEXT_CHARS", 200)
    db = sqlite3.connect(":memory:")
    db.executescript("""CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
        CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, embedding BLOB);
        CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO _meta VALUES ('vec:model', 'nomic-v1.5-fp32'), ('embedding_dim', '768');""")
    cell.model, cell.db, cell.calls = model, db, calls
    return cell


def _add(db, **texts):
    db.executemany("INSERT INTO _raw_chunks VALUES (?, ?, NULL, ?)", [(i, t, n) for n, (i, t) in enumerate(texts.items())])
    db.commit()


def test_pieces_make_the_same_vectors_as_one_call(cell):
    pooled, wins = cell.model.encode([LONG], matryoshka_dim=768, return_windows=True)
    _add(cell.db, long=LONG)
    ends = [windows.embed_long_text(cell.db, "long", LONG, lambda t, s, c: semantic_client.encode_window_range(t, s, c, dim=768), 5) for _ in range(3)]
    assert ends == [False, False, True]
    assert cell.db.execute("SELECT embedding FROM _raw_chunks").fetchone()[0] == pooled[0].tobytes()
    assert [r[0] for r in cell.db.execute("SELECT embedding FROM _raw_chunk_windows ORDER BY window_index")] == [v.tobytes() for v in wins[0]]
    assert cell.db.execute("SELECT count(*) FROM _embedding_progress").fetchone()[0] == 0


def test_a_cut_off_turn_goes_on_where_it_stopped(cell, monkeypatch):
    _add(cell.db, long=LONG)
    ranged, left = semantic_client.encode_window_range, [2]

    def cut_off(*a, **k):
        left[0] -= 1
        if left[0] < 0:
            raise RuntimeError("semantic model service unavailable: timed out")
        return ranged(*a, **k)

    monkeypatch.setattr(semantic_client, "encode_window_range", cut_off)
    with pytest.raises(RuntimeError):
        w._batch_embed_chunks(cell.db, batch_size=64, quiet=True, deadline=time.time() + 60)
    left[0] = 99
    assert w._batch_embed_chunks(cell.db, batch_size=64, quiet=True, deadline=time.time() + 60) == 1
    assert [s for _, s in cell.calls] == [0, 4, 8]


def test_short_texts_come_first_whatever_the_long_one_does(cell, monkeypatch):
    _add(cell.db, a="one", long=LONG, b="two")      # the long one is neither newest nor oldest
    _add(cell.db, newest=LONG + " end")
    monkeypatch.setattr(semantic_client, "encode_window_range", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("timed out")))
    with pytest.raises(RuntimeError):
        w._batch_embed_chunks(cell.db, batch_size=64, quiet=True, deadline=time.time() + 60)
    assert {r[0] for r in cell.db.execute("SELECT id FROM _raw_chunks WHERE embedding IS NOT NULL")} == {"a", "b"}


def test_what_the_nightly_fill_finished_is_not_begun_again(cell):
    _add(cell.db, long=LONG)
    windows.embed_long_text(cell.db, "long", LONG, lambda t, s, c: semantic_client.encode_window_range(t, s, c, dim=768), 5)
    cell.db.execute("UPDATE _raw_chunks SET embedding = x'00'")
    cell.db.commit()
    assert w._batch_embed_chunks(cell.db, batch_size=64, quiet=True, deadline=time.time() + 60) == 0
    assert cell.db.execute("SELECT count(*) FROM _embedding_progress").fetchone()[0] == 0 and len(cell.calls) == 1


def test_an_untimed_drain_takes_every_text_whole(cell):
    _add(cell.db, a="one", long=LONG)
    assert w._batch_embed_chunks(cell.db, quiet=True) == 2
    assert {s for _, s in cell.calls} == {None}
