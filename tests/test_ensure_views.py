"""Drain self-heals presentation views on any docpac cell built without them
(purely-incremental / migration build). The view DEFINITIONS are identical to the
full-init path — this only changes WHERE the logic runs, so cell output is unchanged;
a view-complete cell is a no-op (guarded)."""
import sqlite3

from flex.modules.docpac.compile.init import SCHEMA_DDL
from flex.modules.docpac.compile.worker import _ensure_docpac_views, _PROFILE
from flex.views import install_views, regenerate_views


def _view_defs(conn):
    return dict(conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='view' ORDER BY name"))


def test_drain_heal_is_view_identical_to_full_build():
    # Comparand A = the FAITHFUL full-init view set: meditate's regenerate_views(db)
    # (views=None default -> {chunks, sources}) + init.py's curated {sections, documents}.
    a = sqlite3.connect(":memory:"); a.executescript(SCHEMA_DDL)
    regenerate_views(a)  # meditate default -> chunks, sources
    install_views(a, _PROFILE.views_dir)
    regenerate_views(a, views={"sections": "chunk", "documents": "source"})
    assert set(_view_defs(a)) == {"chunks", "sources", "sections", "documents"}  # all 4

    b = sqlite3.connect(":memory:"); b.executescript(SCHEMA_DDL)  # viewless
    assert _ensure_docpac_views(b) is True                        # heals
    assert set(_view_defs(b)) == {"chunks", "sources", "sections", "documents"}   # all 4
    assert _view_defs(b) == _view_defs(a)                         # byte-identical


def test_partial_2of4_cell_gets_healed_to_4():
    # A cell with only sections/documents (the earlier incomplete heal / interim
    # step) must still be healed — the guard can't judge it complete.
    b = sqlite3.connect(":memory:"); b.executescript(SCHEMA_DDL)
    install_views(b, _PROFILE.views_dir)
    regenerate_views(b, views={"sections": "chunk", "documents": "source"})
    assert set(_view_defs(b)) == {"sections", "documents"}  # the 2-of-4 gap
    assert _ensure_docpac_views(b) is True                  # not judged complete
    assert set(_view_defs(b)) == {"chunks", "sources", "sections", "documents"}


def test_ensure_is_noop_when_views_present():
    b = sqlite3.connect(":memory:"); b.executescript(SCHEMA_DDL)
    _ensure_docpac_views(b)
    assert _ensure_docpac_views(b) is False                       # guard: no re-heal


def test_healed_views_are_queryable():
    b = sqlite3.connect(":memory:"); b.executescript(SCHEMA_DDL)
    _ensure_docpac_views(b)
    for v in ("sections", "documents"):
        b.execute(f"SELECT * FROM {v} LIMIT 0")
