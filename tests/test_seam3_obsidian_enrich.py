"""Additive Obsidian enrichment over a compiled docpac cell.

Proves the parity guardrail — the invariant projection (_raw_chunks
content/boundaries + _edges_source) is byte-identical before and after
enrich_obsidian — and that the four enrichment tables are populated.
"""
import sqlite3

import pytest

from flex.modules.docpac.compile.worker import index_file, make_source_id
from flex.modules.docpac.compile.init import SCHEMA_DDL as DOCPAC_SCHEMA_DDL
from flex.modules.fs.compile.enrich.obsidian import enrich_obsidian

pytestmark = [pytest.mark.unit]


def _failing_embed(texts):
    """embed_fn that raises so index_file skips embeddings (None blobs)."""
    raise RuntimeError("no embeddings in this test")


@pytest.fixture
def vault(tmp_path):
    """A tiny obsidian vault: .obsidian/ marker + 3 notes."""
    (tmp_path / ".obsidian").mkdir()

    # Note A: wikilink to an existing note, a ghost link, a body dataview block
    # field, frontmatter tags + aliases, and an inline #tag.
    (tmp_path / "Note A.md").write_text(
        "---\n"
        "tags: [x, y]\n"
        "aliases: [Alt]\n"
        "---\n"
        "# Note A\n\n"
        "Links to [[Note B]] and to [[ghost]].\n\n"
        "status:: active\n\n"
        "Some prose with an #inline tag here.\n",
        encoding="utf-8",
    )
    (tmp_path / "Note B.md").write_text(
        "# Note B\n\nBacklinked target.\n",
        encoding="utf-8",
    )
    (tmp_path / "Note C.md").write_text(
        "# Note C\n\nAnother note, links to [[Note A]].\n",
        encoding="utf-8",
    )
    return tmp_path


@pytest.fixture
def compiled_cell(vault):
    """Compile the vault as a docpac cell (per-file via index_file)."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(DOCPAC_SCHEMA_DDL)

    md_files = sorted(str(p) for p in vault.glob("*.md"))
    for path in md_files:
        assert index_file(conn, path, _failing_embed, corpus_root=str(vault)) is True

    return conn, vault, md_files


def _snapshot(conn):
    chunks = conn.execute(
        "SELECT id, content FROM _raw_chunks ORDER BY id"
    ).fetchall()
    edges = conn.execute(
        "SELECT chunk_id, source_id, position FROM _edges_source ORDER BY chunk_id"
    ).fetchall()
    return (
        [tuple(r) for r in chunks],
        [tuple(r) for r in edges],
    )


def test_obsidian_enrich_is_additive_and_populates(compiled_cell):
    conn, vault, md_files = compiled_cell

    # (3) snapshot the invariant projection BEFORE enrich
    chunks_before, edges_before = _snapshot(conn)
    assert chunks_before, "expected compiled chunks"
    assert edges_before, "expected source edges"

    # (4) run the additive enrichment
    counts = enrich_obsidian(conn, md_files, corpus_root=str(vault))

    # (5a) PARITY: the invariant projection is byte-identical after enrich
    chunks_after, edges_after = _snapshot(conn)
    assert chunks_after == chunks_before, "enrich mutated _raw_chunks (parity broken)"
    assert edges_after == edges_before, "enrich mutated _edges_source (parity broken)"

    # (5b) wikilinks: resolved link present, ghost recorded as unresolved
    note_b_sid = make_source_id(str(vault / "Note B.md"))
    note_a_sid = make_source_id(str(vault / "Note A.md"))

    resolved = conn.execute(
        "SELECT from_path, to_path FROM _edges_wikilink"
    ).fetchall()
    resolved_pairs = {(r[0], r[1]) for r in resolved}
    assert (note_a_sid, note_b_sid) in resolved_pairs, \
        "Note A -> Note B wikilink not resolved"

    unresolved = conn.execute(
        "SELECT from_path, raw_target FROM _edges_wikilink_unresolved"
    ).fetchall()
    assert (note_a_sid, "ghost") in {(r[0], r[1]) for r in unresolved}, \
        "ghost link not recorded as unresolved"

    # the transient raw table is consumed + dropped by resolution
    raw_exists = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='_edges_wikilink_raw'"
    ).fetchone()
    assert raw_exists is None, "_edges_wikilink_raw should be dropped after resolution"

    # (5c) inline fields: dataview + >=2 tags (frontmatter + inline) + alias
    dv = conn.execute(
        "SELECT field_value FROM _fields_inline "
        "WHERE source_id = ? AND field_key = 'status'",
        (note_a_sid,),
    ).fetchall()
    assert [r[0] for r in dv] == ["active"], "dataview status:: active not captured"

    tag_rows = conn.execute(
        "SELECT field_value FROM _fields_inline "
        "WHERE source_id = ? AND field_key = 'tag' ORDER BY field_value",
        (note_a_sid,),
    ).fetchall()
    tag_values = {r[0] for r in tag_rows}
    assert len(tag_rows) >= 2, f"expected >=2 tag rows, got {tag_rows}"
    assert {"x", "y"} <= tag_values, "frontmatter tags missing"
    assert "inline" in tag_values, "inline #tag missing"

    alias_rows = conn.execute(
        "SELECT field_value FROM _fields_inline "
        "WHERE source_id = ? AND field_key = 'alias'",
        (note_a_sid,),
    ).fetchall()
    assert [r[0] for r in alias_rows] == ["Alt"], "alias not captured"

    # (returned counts agree with what landed)
    assert counts["wikilink"] >= 1
    assert counts["wikilink_unresolved"] >= 1
    assert counts["dataview"] >= 1
    assert counts["tag"] >= 3
    assert counts["alias"] == 1


def test_tags_key_to_note_level_chunk(compiled_cell):
    """Tags/aliases are source-grain: keyed to the source's position-0 chunk."""
    conn, vault, md_files = compiled_cell
    enrich_obsidian(conn, md_files, corpus_root=str(vault))

    note_a_sid = make_source_id(str(vault / "Note A.md"))
    pos0_chunk = conn.execute(
        "SELECT chunk_id FROM _edges_source WHERE source_id = ? "
        "ORDER BY position, rowid LIMIT 1",
        (note_a_sid,),
    ).fetchone()[0]

    for key in ("tag", "alias"):
        rows = conn.execute(
            "SELECT DISTINCT chunk_id FROM _fields_inline "
            "WHERE source_id = ? AND field_key = ?",
            (note_a_sid, key),
        ).fetchall()
        for r in rows:
            assert r[0] == pos0_chunk, f"{key} not keyed to note-level chunk"
