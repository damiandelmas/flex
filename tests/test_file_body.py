"""
Tests for file body sub-chunk ingestion in the claude_code worker.

Contract:
  _ingest_file_body(conn, parent_chunk_id, target_file, content, session_id, ts)
    -> int (number of sub-chunks inserted)
  Sub-chunks have IDs like {parent_chunk_id}:fb:{position}
  Content-hash dedup: same content = 0 new chunks, different content = old deleted + new inserted

Run with: pytest tests/test_file_body.py -v
"""

import sqlite3

import pytest

from flex.modules.claude_code.compile.worker import (
    _ensure_core_tables,
    _ingest_file_body,
)

pytestmark = [pytest.mark.unit]


@pytest.fixture
def db():
    """Fresh in-memory cell with core tables."""
    conn = sqlite3.connect(':memory:')
    _ensure_core_tables(conn)
    conn.commit()
    return conn


class TestIngestFileBody:
    """Core ingestion: chunk, insert, dedup."""

    def test_markdown_creates_sub_chunks(self, db):
        content = "## Section A\nThis is the first section with enough content to pass size gate.\n## Section B\nThis is the second section with enough content to pass size gate."
        count = _ingest_file_body(db, 'sess_10', '/tmp/doc.md', content, 'sess', 1000)
        assert count == 2

        rows = db.execute(
            "SELECT id, content FROM _raw_chunks WHERE id LIKE '%:fb:%' ORDER BY id"
        ).fetchall()
        assert len(rows) == 2
        assert rows[0][0] == 'sess_10:fb:0'
        assert rows[1][0] == 'sess_10:fb:1'
        assert 'Section A' in rows[0][1]
        assert 'Section B' in rows[1][1]

    def test_python_creates_sub_chunks(self, db):
        content = "def hello():\n    pass\n\ndef world():\n    return 42\n"
        count = _ingest_file_body(db, 'sess_20', '/tmp/app.py', content, 'sess', 1000)
        assert count == 2

        rows = db.execute(
            "SELECT id FROM _raw_chunks WHERE id LIKE '%:fb:%'"
        ).fetchall()
        assert len(rows) == 2

    def test_embeddings_are_null(self, db):
        content = "## Heading\nSome longer content that should be embedded later and needs to pass the size gate minimum."
        _ingest_file_body(db, 'sess_30', '/tmp/doc.md', content, 'sess', 1000)

        embedding = db.execute(
            "SELECT embedding FROM _raw_chunks WHERE id = 'sess_30:fb:0'"
        ).fetchone()
        assert embedding[0] is None

    def test_edges_source_created(self, db):
        content = "## A\nFirst section has enough content to pass the minimum size gate check.\n## B\nSecond section also has enough content to pass the minimum size gate."
        _ingest_file_body(db, 'sess_40', '/tmp/doc.md', content, 'sess', 1000)

        edges = db.execute(
            "SELECT chunk_id, source_id, source_type FROM _edges_source "
            "WHERE chunk_id LIKE '%:fb:%' ORDER BY chunk_id"
        ).fetchall()
        assert len(edges) == 2
        assert edges[0][1] == 'sess'          # source_id = session_id
        assert edges[0][2] == 'file-body'     # source_type distinguishes fb chunks

    def test_file_body_index_populated(self, db):
        content = "## Heading\nSome content for indexing test here that is long enough to pass the minimum body size gate check."
        _ingest_file_body(db, 'sess_50', '/tmp/doc.md', content, 'sess', 1000)

        idx = db.execute(
            "SELECT target_file, content_hash, parent_chunk_id, chunk_count "
            "FROM _file_body_index"
        ).fetchone()
        assert idx[0] == '/tmp/doc.md'
        assert idx[2] == 'sess_50'
        assert idx[3] == 1  # single section


class TestDedup:
    """Content-hash dedup: skip identical, replace changed."""

    def test_identical_content_skipped(self, db):
        content = "## Heading\nExactly the same content both times for dedup test."
        count1 = _ingest_file_body(db, 'sess_60', '/tmp/doc.md', content, 'sess', 1000)
        count2 = _ingest_file_body(db, 'sess_70', '/tmp/doc.md', content, 'sess', 2000)

        assert count1 == 1
        assert count2 == 0  # skipped — identical hash

        # Only 1 set of chunks
        total = db.execute(
            "SELECT COUNT(*) FROM _raw_chunks WHERE id LIKE '%:fb:%'"
        ).fetchone()[0]
        assert total == 1

    def test_changed_content_adds_a_version(self, db):
        content_v1 = "## Version 1\nOriginal content for the replacement test here."
        content_v2 = "## Version 2\nUpdated content\n## Extra\nMore stuff added now."

        count1 = _ingest_file_body(db, 'sess_80', '/tmp/doc.md', content_v1, 'sess', 1000)
        count2 = _ingest_file_body(db, 'sess_90', '/tmp/doc.md', content_v2, 'sess', 2000)

        assert count1 == 1
        assert count2 == 2

        # Every version stays indexed: new chunks added, old ones kept
        rows = db.execute(
            "SELECT id FROM _raw_chunks WHERE id LIKE '%:fb:%' ORDER BY id"
        ).fetchall()
        assert len(rows) == 3
        assert sum('sess_90' in r[0] for r in rows) == 2
        old = db.execute(
            "SELECT COUNT(*) FROM _raw_chunks WHERE id LIKE 'sess_80:fb:%'"
        ).fetchone()[0]
        assert old == 1

    def test_index_updated_on_replace(self, db):
        content_v1 = "## V1\nOriginal content for the index update test here."
        content_v2 = "## V2\nNew content for testing index update behavior."

        _ingest_file_body(db, 'sess_100', '/tmp/doc.md', content_v1, 'sess', 1000)
        _ingest_file_body(db, 'sess_110', '/tmp/doc.md', content_v2, 'sess', 2000)

        idx = db.execute(
            "SELECT parent_chunk_id, updated_at FROM _file_body_index "
            "WHERE target_file = '/tmp/doc.md'"
        ).fetchone()
        assert idx[0] == 'sess_110'
        assert idx[1] == 2000


class TestSizeGates:
    """No size floor or ceiling; a ceiling is declared (FLEX_FILE_BODY_MAX_CHARS)."""

    def test_small_body_is_indexed(self, db):
        assert _ingest_file_body(db, 'sess_120', '/tmp/tiny.md', 'hi', 'sess', 1000) == 1

    def test_large_body_is_indexed(self, db):
        content = 'x' * 200_000
        assert _ingest_file_body(db, 'sess_130', '/tmp/huge.md', content, 'sess', 1000) == 1

    def test_empty_skipped(self, db):
        count = _ingest_file_body(db, 'sess_140', '/tmp/empty.md', '', 'sess', 1000)
        assert count == 0

    def test_none_skipped(self, db):
        count = _ingest_file_body(db, 'sess_150', '/tmp/none.md', None, 'sess', 1000)
        assert count == 0
