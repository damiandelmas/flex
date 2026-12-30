"""The docpac one-schema @orient contract.

Docpac-shaped cells must show an agent ONE documented schema. A docpac cell
exposes the REGENERATED views (`content`/`doc_type`), NOT the curated
`body`/`category` aliases, so @orient and its examples must reference the
regenerated columns. These tests build a cell the production way
(regenerate_views) and lock:

  1. @orient runs clean: no sub-query errors on the real view schema
  2. @orient never advertises a column the view lacks  (documented ⊆ actual)
  3. the canonical load-bearing columns are present    (no silent schema regression)
  4. the schema is embed-invariant                      (embed flips SCORING, never SCHEMA)
"""

import re
from pathlib import Path

from flex.retrieve.presets import PresetLoader, install_presets
from flex.views import regenerate_views

from tests.through_flexsql import run_preset

ROOT = Path(__file__).resolve().parents[1]
DOCPAC = ROOT / "flex" / "modules" / "docpac" / "stock"

# The regenerated docpac view columns an agent/skill relies on, present on every
# docpac cell. NOT body/category/subtype
# (curated-only aliases the live views do not expose).
CANON_SECTIONS = {
    "id", "content", "source_id", "position", "title", "source_path",
    "file_date", "temporal", "doc_type", "section_title",
    "centrality", "is_hub", "community_id",
}
CANON_DOCUMENTS = {
    "source_id", "title", "source_path", "file_date", "temporal", "doc_type",
    "chunk_count", "centrality", "is_hub", "community_id",
}


def _install(cell):
    # Production build: regenerate_views produces the raw passthrough sections/documents
    # views the live cells actually carry (content/doc_type), then presets are installed.
    regenerate_views(cell, views={"sections": "chunk", "documents": "source"})
    install_presets(cell, DOCPAC / "presets")


def _view_cols(cell, view):
    return {r[1] for r in cell.execute(f"PRAGMA table_info({view})").fetchall()}


def _orient(cell):
    return run_preset(cell, "orient")


def _documented_cols(cell, view):
    qs = next(r["results"] for r in _orient(cell) if r["query"] == "query_surface")
    row = next(r for r in qs if r["name"] == view)
    return {c.strip() for c in re.split(r"[,/]", row["columns"]) if c.strip()}


class TestDocpacSchemaContract:
    def test_orient_runs_clean_on_real_views(self, qmem_cell):
        """Every @orient sub-query resolves against the regenerated view schema — no
        'no such column: category'/'body'."""
        _install(qmem_cell)
        blocks = _orient(qmem_cell)
        errors = {b["query"]: b for b in blocks if "error" in b}
        assert not errors, f"@orient sub-queries errored on real views: {list(errors)}"

    def test_orient_never_advertises_a_missing_column(self, qmem_cell):
        """@orient must not promise a column the view can't deliver (documented ⊆ actual)."""
        _install(qmem_cell)
        for view in ("sections", "documents"):
            documented = _documented_cols(qmem_cell, view)
            actual = _view_cols(qmem_cell, view)
            assert not (documented - actual), \
                f"@orient advertises {documented - actual} absent from the {view} view"

    def test_canonical_columns_present(self, qmem_cell):
        """The load-bearing one-schema columns exist on every docpac cell."""
        _install(qmem_cell)
        assert CANON_SECTIONS <= _view_cols(qmem_cell, "sections")
        assert CANON_DOCUMENTS <= _view_cols(qmem_cell, "documents")

    def test_schema_is_embed_invariant(self, qmem_cell):
        """Embed mode changes the scoring surface (A2), never the schema."""
        _install(qmem_cell)
        cols_on = {v: _view_cols(qmem_cell, v) for v in ("sections", "documents")}
        doc_on = {v: _documented_cols(qmem_cell, v) for v in ("sections", "documents")}

        qmem_cell.execute("CREATE TABLE IF NOT EXISTS _meta (key TEXT PRIMARY KEY, value TEXT)")
        qmem_cell.execute("INSERT OR REPLACE INTO _meta (key, value) VALUES ('embed', 'false')")

        cols_off = {v: _view_cols(qmem_cell, v) for v in ("sections", "documents")}
        doc_off = {v: _documented_cols(qmem_cell, v) for v in ("sections", "documents")}

        assert cols_on == cols_off, "view schema differs across embed mode"
        assert doc_on == doc_off, "@orient documents a different schema across embed mode"
