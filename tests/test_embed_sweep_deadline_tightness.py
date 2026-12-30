"""_batch_embed_chunks must honour its deadline even when chunks are slow.

The deadline is only tested BETWEEN batches, so batch_size is the granularity of
the bound. Per-chunk cost varies several times over between corpora, so a fixed
64-chunk batch can overrun a time budget by far. The sweep measures its own
throughput and takes only what fits.
"""
import sqlite3
import time

import pytest

import flex.modules.claude_code.compile.worker as w


def _cell(tmp_path, n=500):
    db = sqlite3.connect(str(tmp_path / "c.db"))
    db.execute("CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, "
               "embedding BLOB, timestamp TEXT)")
    for i in range(n):
        db.execute("INSERT INTO _raw_chunks (id, content, timestamp) VALUES (?,?,?)",
                   (f"c{i}", f"text {i}", f"2026-07-16T00:00:{i % 60:02d}"))
    db.commit()
    return db


def test_slow_chunks_do_not_blow_the_deadline(tmp_path):
    """SLOW corpus: a fixed 64-batch would overshoot ~3x."""
    db = _cell(tmp_path)

    SEC_PER_CHUNK = 0.02          # 50/s in test time; batch of 64 = 1.28s
    batches = []

    def slow_encode(texts):
        batches.append(len(texts))
        time.sleep(SEC_PER_CHUNK * len(texts))
        return [[0.0] * 4 for _ in texts]

    class _E:
        encode = staticmethod(slow_encode)

    BUDGET = 0.5                  # far smaller than one 64-chunk batch (1.28s)
    t0 = time.time()
    done = w._batch_embed_chunks(db, batch_size=64, quiet=True, embedder=_E(),
                                 deadline=t0 + BUDGET)

    assert done > 0, "must make progress, not stall"
    # What was taken on, not the clock, which also counts a busy computer's pauses.
    # One batch of slop for the seeding batch; a fixed batch size would be over it.
    assert sum(batches) * SEC_PER_CHUNK < BUDGET * 2.5, (
        f"batches of {batches} against a {BUDGET}s budget: the batch size must be "
        "sized to the time remaining")


def test_deadline_already_past_embeds_nothing(tmp_path):
    db = _cell(tmp_path)
    calls = []

    class _E:
        @staticmethod
        def encode(texts):
            calls.append(len(texts))
            return [[0.0] * 4 for _ in texts]

    done = w._batch_embed_chunks(db, batch_size=64, quiet=True, embedder=_E(),
                                 deadline=time.time() - 1)
    assert done == 0 and not calls, "an expired deadline must embed nothing"


def test_unbounded_call_still_drains_everything(tmp_path):
    """The guard must not break one-shot callers (initial_backfill, CLI recompile)
    where draining the whole backlog IS the job."""
    db = _cell(tmp_path, n=200)

    class _E:
        @staticmethod
        def encode(texts):
            return [[0.0] * 4 for _ in texts]

    done = w._batch_embed_chunks(db, batch_size=64, quiet=True, embedder=_E())
    assert done == 200, "no deadline => full drain, unchanged"
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
                      ).fetchone()[0] == 0


def test_the_newest_are_taken_first(tmp_path):
    db = _cell(tmp_path, n=40)
    db.execute("UPDATE _raw_chunks SET timestamp = printf('2026-01-%02d', CAST(substr(id,2) AS INT) + 1)")
    db.commit()
    seen = []

    class _E:
        @staticmethod
        def encode(texts):
            seen.append(texts)
            return [[0.0] * 4 for _ in texts]

    w._batch_embed_chunks(db, batch_size=5, quiet=True, embedder=_E(), max_chunks=20)
    assert [t[0] for t in seen] == ["text 39", "text 34", "text 29", "text 24"]


def test_total_count_only_when_reported(tmp_path):
    def counts(**kwargs):
        db = _cell(tmp_path, n=10)
        statements = []
        db.set_trace_callback(statements.append)

        class _E:
            @staticmethod
            def encode(texts):
                return [[0.0] * 4 for _ in texts]

        w._batch_embed_chunks(db, batch_size=5, embedder=_E(), **kwargs)
        db.close()
        (tmp_path / "c.db").unlink()
        return sum("count(*)" in s.lower() for s in statements)

    assert counts(quiet=True) == 0
    assert counts(quiet=False) == 1
    assert counts(quiet=True, progress_cb=lambda *_: None) == 1


def test_stale_writeback_is_skipped(tmp_path):
    """A row replaced or embedded by another writer during the encode is kept."""
    db = _cell(tmp_path, n=3)
    other = sqlite3.connect(str(tmp_path / "c.db"))
    calls = []

    def enc(texts):
        calls.append(list(texts))
        if len(calls) == 1:
            other.execute("UPDATE _raw_chunks SET content='replaced' WHERE id='c0'")
            other.execute("UPDATE _raw_chunks SET embedding=x'AA' WHERE id='c1'")
            other.commit()
        return [[0.0] * 4 for _ in texts]

    class _E:
        encode = staticmethod(enc)

    done = w._batch_embed_chunks(db, batch_size=10, quiet=True, embedder=_E())
    rows = dict(db.execute("SELECT id, embedding FROM _raw_chunks"))
    assert rows["c1"] == b"\xaa"                   # never overwritten
    assert calls[1] == ["replaced"]                # stale c0 write skipped, redone fresh
    assert rows["c0"] is not None and rows["c2"] is not None
    assert done == 2                               # rows actually written
