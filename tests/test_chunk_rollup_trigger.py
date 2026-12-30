"""Every chunk has a rollup row, so none drops out of a typed query.

chunks.sql and messages.sql read cr.type directly (no COALESCE), for speed: a
chunk with no _enrich_chunk_rollup row resolves to NULL and silently vanishes
from every WHERE type=... filter. The AFTER INSERT trigger on _raw_chunks
(see chunk_rollup.CREATE_ROLLUP_TRIGGER) makes that state unrepresentable:
every _raw_chunks row gets a default rollup row, from any insert path,
including a raw sqlite3 write that never calls the ingest-time upsert.
"""
import sqlite3
import time

from flex.modules.claude_code.compile.worker import _ensure_core_tables
from flex.modules.claude_code.manage.chunk_rollup import (
    heal_missing_rollup_rows,
    rebuild_chunk_rollup,
)
from flex.views import install_views, _ensure_chunk_rollup_fresh

_STOCK_VIEWS = None


def _views_dir():
    global _STOCK_VIEWS
    if _STOCK_VIEWS is None:
        from pathlib import Path
        import flex.modules.claude_code.compile.worker as w
        _STOCK_VIEWS = w._NATIVE_VIEW_DIR.parent / 'views'
    return _STOCK_VIEWS


def _new_db():
    conn = sqlite3.connect(":memory:")
    _ensure_core_tables(conn)
    return conn


def _raw_insert_chunk(conn, chunk_id, content="hello", ts=None):
    """Insert into _raw_chunks directly — NO upsert, NO ingest helper.
    This is a backfill or migration that forgets the upsert, which the
    trigger guards against."""
    conn.execute(
        "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?, ?, NULL, ?)",
        (chunk_id, content, ts or int(time.time())),
    )
    conn.commit()


# ── The unrepresentable test ────────────────────────────────────────────

def test_raw_insert_without_upsert_is_still_visible_to_type_filter():
    conn = _new_db()
    _raw_insert_chunk(conn, "chunk-orphan-1")

    # No _upsert_chunk_rollup call happened. Confirm the trigger alone
    # produced a rollup row.
    row = conn.execute(
        "SELECT type FROM _enrich_chunk_rollup WHERE chunk_id = ?", ("chunk-orphan-1",)
    ).fetchone()
    assert row is not None, "trigger did not fire: chunk has NO rollup row at all"
    assert row[0] == "chunk"

    # And prove it end-to-end through the real view the trap lives in.
    install_views(conn, _views_dir())
    found = conn.execute(
        "SELECT id FROM chunks WHERE type = 'chunk' AND id = ?", ("chunk-orphan-1",)
    ).fetchone()
    assert found is not None, (
        "chunk is invisible to WHERE type='chunk' — the exact silent "
        "data-loss trap this trigger exists to close"
    )


def test_trigger_survives_table_recreated_via_ensure_core_tables_only():
    # A cell that has NEVER run install_views (no self-heal ever fired) —
    # only the ingest-side schema bootstrap. The trigger must already be
    # live from _ensure_core_tables alone.
    conn = _new_db()
    trigger = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND name='trg_chunk_rollup_default'"
    ).fetchone()
    assert trigger is not None
    _raw_insert_chunk(conn, "chunk-x")
    assert conn.execute(
        "SELECT type FROM _enrich_chunk_rollup WHERE chunk_id='chunk-x'"
    ).fetchone()[0] == "chunk"


def test_upsert_overwrites_trigger_default_not_fight_it():
    """Ordering proof: trigger fires first (default row), then the real
    ingest-time upsert corrects type/ext/file_uuids — the ON CONFLICT DO
    UPDATE must win, not the trigger's default."""
    from flex.modules.claude_code.compile.worker import _upsert_chunk_rollup

    conn = _new_db()
    _raw_insert_chunk(conn, "chunk-file", content="file body")
    conn.execute(
        "INSERT INTO _types_file_body (chunk_id, target_file, title, position) "
        "VALUES ('chunk-file', 'foo/bar.py', 'bar', 0)"
    )
    conn.commit()

    # Before upsert: trigger default is still in place.
    assert conn.execute(
        "SELECT type FROM _enrich_chunk_rollup WHERE chunk_id='chunk-file'"
    ).fetchone()[0] == "chunk"

    _upsert_chunk_rollup(conn, "chunk-file")
    conn.commit()

    row = conn.execute(
        "SELECT type, ext FROM _enrich_chunk_rollup WHERE chunk_id='chunk-file'"
    ).fetchone()
    assert row == ("file", "py")


# ── Heal: invariant-based backfill, not count comparison ───────────────

def test_heal_backfills_only_chunks_missing_a_rollup_row():
    conn = _new_db()
    # Simulate pre-trigger history: drop the trigger, insert a chunk with
    # no rollup row at all, then restore normal operation.
    conn.execute("DROP TRIGGER trg_chunk_rollup_default")
    _raw_insert_chunk(conn, "chunk-gap")
    assert conn.execute(
        "SELECT 1 FROM _enrich_chunk_rollup WHERE chunk_id='chunk-gap'"
    ).fetchone() is None  # confirm the gap exists

    healed = heal_missing_rollup_rows(conn)
    assert healed == 1
    assert conn.execute(
        "SELECT type FROM _enrich_chunk_rollup WHERE chunk_id='chunk-gap'"
    ).fetchone()[0] == "chunk"


def test_heal_is_not_broken_by_orphan_rollup_rows():
    """Rollup rows for chunks that were later deleted from _raw_chunks are
    expected and harmless. A count-based guard sees these as permanent
    staleness; the invariant-based heal must not care."""
    conn = _new_db()
    _raw_insert_chunk(conn, "chunk-a")
    _raw_insert_chunk(conn, "chunk-b")
    # Orphan: a rollup row with no matching _raw_chunks row.
    conn.execute(
        "INSERT INTO _enrich_chunk_rollup (chunk_id, type) VALUES ('chunk-deleted-long-ago', 'chunk')"
    )
    conn.commit()

    # rollup count (3) > raw_chunks count (2) — a count comparison would
    # misjudge this. The invariant check must still find zero gaps.
    healed = heal_missing_rollup_rows(conn)
    assert healed == 0
    # Orphan is untouched, not "fixed" or removed.
    assert conn.execute(
        "SELECT 1 FROM _enrich_chunk_rollup WHERE chunk_id='chunk-deleted-long-ago'"
    ).fetchone() is not None


def test_ensure_chunk_rollup_fresh_heals_gap_and_is_idempotent():
    conn = _new_db()
    conn.execute("DROP TRIGGER trg_chunk_rollup_default")
    _raw_insert_chunk(conn, "chunk-1")
    _raw_insert_chunk(conn, "chunk-2")
    # Give the rollup at least one row so the OUTAGE branch (rollup_empty)
    # doesn't fire — we want to exercise the PARTIAL-gap heal specifically.
    conn.execute(
        "INSERT INTO _enrich_chunk_rollup (chunk_id, type) VALUES ('chunk-1', 'chunk')"
    )
    conn.commit()

    _ensure_chunk_rollup_fresh(conn)
    assert conn.execute(
        "SELECT 1 FROM _enrich_chunk_rollup WHERE chunk_id='chunk-2'"
    ).fetchone() is not None

    # Second call: meta flag set, no rescan, no error, no change.
    _ensure_chunk_rollup_fresh(conn)


# ── Bulk-ingest overhead ────────────────────────────────────────────────

def test_trigger_bulk_insert_overhead_is_negligible():
    N = 10_000

    conn_on = _new_db()
    rows = [(f"c-on-{i}", "x", None, i) for i in range(N)]
    t0 = time.perf_counter()
    conn_on.executemany(
        "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?, ?, ?, ?)",
        rows,
    )
    conn_on.commit()
    t_on = time.perf_counter() - t0
    assert conn_on.execute("SELECT COUNT(*) FROM _enrich_chunk_rollup").fetchone()[0] == N

    conn_off = _new_db()
    conn_off.execute("DROP TRIGGER trg_chunk_rollup_default")
    rows2 = [(f"c-off-{i}", "x", None, i) for i in range(N)]
    t0 = time.perf_counter()
    conn_off.executemany(
        "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?, ?, ?, ?)",
        rows2,
    )
    conn_off.commit()
    t_off = time.perf_counter() - t0

    overhead = t_on - t_off
    print(f"\n[bulk 10k] trigger ON: {t_on*1000:.1f}ms  OFF: {t_off*1000:.1f}ms  "
          f"overhead: {overhead*1000:.1f}ms ({overhead/max(t_off,1e-6)*100:.0f}%)")
    # Generous ceiling — this is an overhead/regression guard, not a perf
    # benchmark. Each extra INSERT OR IGNORE per row should be cheap
    # (PK-indexed single-row write); allow up to 3x before failing.
    assert t_on < max(t_off * 3, t_off + 2.0)


def test_rebuild_chunk_rollup_also_installs_trigger():
    conn = _new_db()
    conn.execute("DROP TRIGGER trg_chunk_rollup_default")
    # _edges_file_identity is SOMA-owned (flex/modules/soma/tables.sql), not
    # part of the core ingest schema _ensure_core_tables creates — rebuild
    # joins against it, so provide the minimal shape standalone.
    conn.execute(
        "CREATE TABLE IF NOT EXISTS _edges_file_identity (chunk_id TEXT, file_uuid TEXT)"
    )
    rebuild_chunk_rollup(conn)
    assert conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND name='trg_chunk_rollup_default'"
    ).fetchone() is not None
