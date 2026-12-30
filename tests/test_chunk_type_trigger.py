"""Every chunk has an _enrich_chunk_type row, so none drops out of a typed query.

The social modules' chunks views read a plain ect.type column off
_enrich_chunk_type, so that WHERE type=... can use an index: a chunk with no
row there resolves to NULL and silently vanishes from every such filter, with
no error. The AFTER INSERT trigger on _raw_chunks (see
chunk_type.CREATE_TRIGGER) makes that state unrepresentable: every
_raw_chunks row gets a default ('chunk') row, from any insert path, including
a raw sqlite3 write that never calls upsert_chunk_type. Mirrors
tests/test_chunk_rollup_trigger.py for the claude_code side.
"""
import sqlite3
import time
from pathlib import Path

from flex.manage.chunk_type import (
    ensure_chunk_type_fresh,
    ensure_chunk_type_schema,
    heal_missing_chunk_type_rows,
    upsert_chunk_type,
)
from flex.views import install_views

SCHEMA_DDL = """
CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
CREATE TABLE _raw_sources(source_id TEXT PRIMARY KEY, title TEXT);
CREATE TABLE _edges_source(chunk_id TEXT, source_id TEXT, source_type TEXT, position INTEGER);
CREATE TABLE _types_reddit(chunk_id TEXT PRIMARY KEY, post_type TEXT, score INTEGER);
"""
# What every module's chunks view does: the type is read from _enrich_chunk_type, and nothing stands in for a missing row.
VIEW_SQL = """DROP VIEW IF EXISTS all_chunks;
CREATE VIEW all_chunks AS
SELECT r.id, r.content, ect.type, t.score
FROM _raw_chunks r LEFT JOIN _enrich_chunk_type ect ON ect.chunk_id = r.id LEFT JOIN _types_reddit t ON t.chunk_id = r.id;
"""


def _new_db():
    """A small database of posts with the _enrich_chunk_type table, index and trigger, as a module's worker makes it."""
    conn = sqlite3.connect(":memory:")
    conn.executescript(SCHEMA_DDL)
    ensure_chunk_type_schema(conn)
    conn.commit()
    return conn


def _raw_insert_chunk(conn, chunk_id, content="hello", ts=None):
    """Insert into _raw_chunks directly — NO upsert_chunk_type, NO ingest
    helper. This is a backfill or migration that forgets the upsert, which the
    trigger guards against."""
    conn.execute(
        "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?, ?, NULL, ?)",
        (chunk_id, content, ts or int(time.time())),
    )
    conn.commit()


# ── The unrepresentable test ────────────────────────────────────────────

def test_raw_insert_without_upsert_is_still_visible_to_type_filter(tmp_path):
    conn = _new_db()
    _raw_insert_chunk(conn, "chunk-orphan-1")

    # No upsert_chunk_type call happened. Confirm the trigger alone
    # produced an _enrich_chunk_type row.
    row = conn.execute(
        "SELECT type FROM _enrich_chunk_type WHERE chunk_id = ?", ("chunk-orphan-1",)
    ).fetchone()
    assert row is not None, "trigger did not fire: chunk has NO _enrich_chunk_type row at all"
    assert row[0] == "chunk"

    # And prove it end-to-end through the real view the trap lives in.
    (tmp_path / "all_chunks.sql").write_text(VIEW_SQL)
    install_views(conn, tmp_path)
    found = conn.execute(
        "SELECT id FROM all_chunks WHERE type = 'chunk' AND id = ?", ("chunk-orphan-1",)
    ).fetchone()
    assert found is not None, (
        "chunk is invisible to WHERE type='chunk' — the exact silent "
        "data-loss trap this trigger exists to close"
    )


def test_trigger_survives_schema_bootstrap_alone():
    # A cell that has NEVER run install_views (no self-heal ever fired) —
    # only the module's own ingest-side schema bootstrap. The trigger must
    # already be live from ensure_chunk_type_schema alone.
    conn = _new_db()
    trigger = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND name='trg_chunk_type_default'"
    ).fetchone()
    assert trigger is not None
    _raw_insert_chunk(conn, "chunk-x")
    assert conn.execute(
        "SELECT type FROM _enrich_chunk_type WHERE chunk_id='chunk-x'"
    ).fetchone()[0] == "chunk"


def test_upsert_overwrites_trigger_default_not_fight_it():
    """Ordering proof: trigger fires first (default 'chunk' row), then the
    real ingest-time upsert corrects type — the ON CONFLICT DO UPDATE must
    win, not the trigger's default."""
    conn = _new_db()
    _raw_insert_chunk(conn, "chunk-post")

    # Before upsert: trigger default is still in place.
    assert conn.execute(
        "SELECT type FROM _enrich_chunk_type WHERE chunk_id='chunk-post'"
    ).fetchone()[0] == "chunk"

    upsert_chunk_type(conn, "chunk-post", "post")
    conn.commit()

    assert conn.execute(
        "SELECT type FROM _enrich_chunk_type WHERE chunk_id='chunk-post'"
    ).fetchone()[0] == "post"


# ── Heal: invariant-based backfill, not count comparison ───────────────

def test_heal_backfills_only_chunks_missing_a_row():
    conn = _new_db()
    # Simulate pre-trigger history: drop the trigger, insert a chunk with
    # no _enrich_chunk_type row at all, then restore normal operation.
    conn.execute("DROP TRIGGER trg_chunk_type_default")
    _raw_insert_chunk(conn, "chunk-gap")
    assert conn.execute(
        "SELECT 1 FROM _enrich_chunk_type WHERE chunk_id='chunk-gap'"
    ).fetchone() is None  # confirm the gap exists

    healed = heal_missing_chunk_type_rows(conn)
    assert healed == 1
    assert conn.execute(
        "SELECT type FROM _enrich_chunk_type WHERE chunk_id='chunk-gap'"
    ).fetchone()[0] == "chunk"


def test_heal_is_not_broken_by_orphan_rows():
    """Rows in _enrich_chunk_type for chunks later deleted from
    _raw_chunks are expected and harmless. A count-based guard sees these
    as permanent staleness; the invariant-based heal must
    not care — and must not touch the orphan."""
    conn = _new_db()
    _raw_insert_chunk(conn, "chunk-a")
    _raw_insert_chunk(conn, "chunk-b")
    # Orphan: an _enrich_chunk_type row with no matching _raw_chunks row.
    conn.execute(
        "INSERT INTO _enrich_chunk_type (chunk_id, type) VALUES ('chunk-deleted-long-ago', 'post')"
    )
    conn.commit()

    # enrich count (3) > raw_chunks count (2) — a count comparison would
    # misjudge this as stale. The invariant check must still find zero gaps.
    healed = heal_missing_chunk_type_rows(conn)
    assert healed == 0
    assert conn.execute(
        "SELECT 1 FROM _enrich_chunk_type WHERE chunk_id='chunk-deleted-long-ago'"
    ).fetchone() is not None


def test_ensure_chunk_type_fresh_heals_gap_and_is_idempotent():
    conn = _new_db()
    conn.execute("DROP TRIGGER trg_chunk_type_default")
    _raw_insert_chunk(conn, "chunk-1")
    _raw_insert_chunk(conn, "chunk-2")
    # Give _enrich_chunk_type at least one row so the OUTAGE branch
    # (rollup_empty) doesn't fire — exercise the PARTIAL-gap heal only.
    conn.execute(
        "INSERT INTO _enrich_chunk_type (chunk_id, type) VALUES ('chunk-1', 'chunk')"
    )
    conn.commit()

    ensure_chunk_type_fresh(conn)
    assert conn.execute(
        "SELECT 1 FROM _enrich_chunk_type WHERE chunk_id='chunk-2'"
    ).fetchone() is not None

    # Second call: meta flag set, no rescan, no error, no change.
    ensure_chunk_type_fresh(conn)


def test_ensure_chunk_type_fresh_is_noop_on_non_social_cell():
    """A cell that carries none of MODULE_TYPE_SOURCES (e.g. claude_code)
    must not get an _enrich_chunk_type table/trigger at all."""
    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE _raw_chunks (
        id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
    )""")
    conn.execute("INSERT INTO _raw_chunks (id, content) VALUES ('c1', 'x')")
    conn.commit()

    ensure_chunk_type_fresh(conn)
    assert conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='_enrich_chunk_type'"
    ).fetchone() is None
