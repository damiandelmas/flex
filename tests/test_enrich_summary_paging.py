"""A session's fingerprint is the same however few chunks are read at a time.

Reading every chunk of every new session at once grows with the history, so they are read in pages: a page holds
whole sessions, and no fingerprint depends on where one ends.
"""

import shutil
import struct
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pytest

pytestmark = [pytest.mark.unit, pytest.mark.enrichment]

FLEX_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(FLEX_ROOT))

from flex.modules.claude_code.manage import enrich_summary as es
from flex.modules.claude_code.manage.fingerprint import HDBSCAN_MIN_CHUNKS

EMBED_DIM = 128


def _make_embedding(seed):
    rng = np.random.RandomState(seed)
    return struct.pack(f'{EMBED_DIM}f', *rng.randn(EMBED_DIM).astype(np.float32))


DDL = """
CREATE TABLE _raw_sources (
    source_id TEXT PRIMARY KEY,
    message_count INTEGER
);
CREATE TABLE _raw_chunks (
    id TEXT PRIMARY KEY,
    content TEXT,
    embedding BLOB,
    timestamp INTEGER
);
CREATE TABLE _edges_source (
    chunk_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_type TEXT DEFAULT 'claude-code',
    position INTEGER
);
CREATE INDEX idx_es_chunk ON _edges_source(chunk_id);
CREATE INDEX idx_es_source ON _edges_source(source_id);
CREATE TABLE _edges_tool_ops (
    chunk_id TEXT PRIMARY KEY,
    tool_name TEXT,
    target_file TEXT,
    success INTEGER,
    cwd TEXT,
    git_branch TEXT
);
CREATE TABLE _types_source_warmup (
    source_id TEXT PRIMARY KEY,
    is_warmup_only INTEGER
);
"""


def _populate(conn, n_sessions=40, chunks_per_session=range(15, 45), seed=0):
    """Deterministic synthetic corpus — a mix of HDBSCAN-eligible (>= HDBSCAN_MIN_CHUNKS
    content chunks) and short-fingerprint sessions, with tool-call chunks interleaved,
    so both code paths in run() get exercised."""
    rng = np.random.RandomState(seed)
    ts = 1_700_000_000
    for i in range(n_sessions):
        sid = f"session-{i:04d}"
        conn.execute("INSERT INTO _raw_sources (source_id, message_count) VALUES (?, ?)",
                     (sid, 50))
        n_chunks = int(rng.choice(list(chunks_per_session)))
        for pos in range(n_chunks):
            cid = f"{sid}_{pos}"
            is_tool = (pos % 4 == 3)
            if is_tool:
                content = f"tool call output for {sid} at position {pos}"
                conn.execute(
                    "INSERT INTO _edges_tool_ops (chunk_id, tool_name, target_file, success) "
                    "VALUES (?,?,?,1)",
                    (cid, 'Read', f'/repo/file_{pos}.py'))
            else:
                content = (f"Session {sid} message {pos}: a realistic assistant sentence "
                            f"with enough distinct vocabulary to survive the entropy filter "
                            f"and the fifty character span minimum easily, seed {i}-{pos}.")
            conn.execute(
                "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?,?,?,?)",
                (cid, content, _make_embedding(seed=i * 1000 + pos), ts + pos))
            conn.execute(
                "INSERT INTO _edges_source (chunk_id, source_id, source_type, position) "
                "VALUES (?,?,?,?)",
                (cid, sid, 'claude-code', pos))
    conn.commit()


def _new_db(tmp_path, name, **populate_kwargs):
    path = tmp_path / name
    conn = sqlite3.connect(str(path))
    conn.executescript(DDL)
    _populate(conn, **populate_kwargs)
    conn.close()
    return path


# ---------------------------------------------------------------------------
# Paging actually happens
# ---------------------------------------------------------------------------

class TestSessionBatchesActuallyPages:

    def test_batches_split_when_over_page_rows(self, tmp_path):
        """With a small FP_PAGE_ROWS, many sessions must yield MULTIPLE batches.

        A single batch that holds everything is rejected."""
        db_path = _new_db(tmp_path, "batch.db", n_sessions=30, chunks_per_session=range(20, 40))
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = None
        session_ids = [r[0] for r in conn.execute("SELECT source_id FROM _raw_sources ORDER BY source_id")]

        batches = list(es._session_batches(conn, session_ids, page_rows=100))
        assert len(batches) > 1, "expected multiple pages with a 100-row cap over 30 sessions of 20-40 chunks each"

        # Every session id appears in exactly one batch, order preserved, nothing dropped.
        flat = [sid for b in batches for sid in b]
        assert flat == session_ids
        conn.close()

    def test_single_oversized_session_gets_its_own_batch(self, tmp_path):
        """A session whose chunk count alone exceeds page_rows must still be
        processed whole — never split — per the non-negotiable constraint
        that a paged read must not corrupt a session's fingerprint input."""
        db_path = _new_db(tmp_path, "oversized.db", n_sessions=5, chunks_per_session=range(200, 220))
        conn = sqlite3.connect(str(db_path))
        session_ids = [r[0] for r in conn.execute("SELECT source_id FROM _raw_sources ORDER BY source_id")]

        batches = list(es._session_batches(conn, session_ids, page_rows=50))
        # page_rows=50 is smaller than any single session (200+ chunks) —
        # every batch must be exactly one session.
        assert all(len(b) == 1 for b in batches)
        assert len(batches) == 5
        conn.close()

    def test_bounded_at_default_page_rows_does_not_collapse_to_one_batch(self, tmp_path):
        """At the shipped default FP_PAGE_ROWS, a backlog well over the
        threshold must still page."""
        db_path = _new_db(tmp_path, "default.db", n_sessions=400, chunks_per_session=range(20, 40))
        conn = sqlite3.connect(str(db_path))
        session_ids = [r[0] for r in conn.execute("SELECT source_id FROM _raw_sources ORDER BY source_id")]

        batches = list(es._session_batches(conn, session_ids, page_rows=es.FP_PAGE_ROWS))
        assert len(batches) > 1
        conn.close()


# ---------------------------------------------------------------------------
# Identical output vs the unpaged implementation (loaded from git HEAD)
# ---------------------------------------------------------------------------

class TestPagesChangeNothing:

    def test_fingerprints_byte_identical(self, tmp_path):
        old_path = _new_db(tmp_path, "old.db", n_sessions=25, chunks_per_session=range(10, 50), seed=7)
        new_path = tmp_path / "new.db"
        shutil.copy2(old_path, new_path)

        old_conn = sqlite3.connect(str(old_path))
        new_conn = sqlite3.connect(str(new_path))

        # One page that holds everything, against many small ones.
        old_processed = es.run(old_conn, page_rows=10**9)
        new_processed = es.run(new_conn, page_rows=64)

        assert old_processed == new_processed
        assert old_processed > 0

        old_rows = dict(old_conn.execute(
            "SELECT source_id, fingerprint_index FROM _enrich_session_summary ORDER BY source_id"))
        new_rows = dict(new_conn.execute(
            "SELECT source_id, fingerprint_index FROM _enrich_session_summary ORDER BY source_id"))

        assert set(old_rows) == set(new_rows)
        mismatches = {sid: (old_rows[sid], new_rows[sid])
                      for sid in old_rows if old_rows[sid] != new_rows[sid]}
        assert mismatches == {}, f"fingerprint mismatch for sessions: {list(mismatches)}"

        old_conn.close()
        new_conn.close()

    def test_incremental_second_call_still_skips_processed_sessions(self, tmp_path):
        """Paging must not break the incremental contract: a second run()
        call with nothing new to fingerprint must process zero sessions."""
        db_path = _new_db(tmp_path, "incr.db", n_sessions=10, chunks_per_session=range(10, 30))
        conn = sqlite3.connect(str(db_path))
        first = es.run(conn)
        assert first > 0
        second = es.run(conn)
        assert second == 0
        conn.close()
