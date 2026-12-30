"""An obsidian vault preserves its full-note chunk model when it rides the
docpac engine (routes through `whole`), while non-obsidian prose keeps docpac's
per-heading grain."""
import sqlite3
import tempfile
from pathlib import Path

import pytest

from flex.modules.docpac.compile.context_config import load_context_config
from flex.modules.docpac.compile.worker import index_file
from flex.modules.docpac.compile.init import SCHEMA_DDL

NOTE = "---\ndoc_type: changelog\n---\n# Alpha\n\nbody one.\n\n## Detail\n\nnested body.\n"


def _build(is_obsidian, marker=None):
    d = Path(tempfile.mkdtemp())
    (d / "context.json").write_text(marker or '{"name":"sf"}')
    if is_obsidian:
        (d / ".obsidian").mkdir()
    (d / "a.md").write_text(NOTE)
    cfg = load_context_config(str(d))
    conn = sqlite3.connect(":memory:")
    conn.executescript(SCHEMA_DDL)

    def _no_embed(_texts):
        raise RuntimeError("embed-off")

    index_file(conn, str(d / "a.md"), _no_embed, corpus_root=str(d))
    chunks = conn.execute(
        "SELECT e.position, c.content FROM _raw_chunks c "
        "JOIN _edges_source e ON c.id = e.chunk_id ORDER BY e.position"
    ).fetchall()
    return cfg, chunks


def test_obsidian_routes_full_note():
    cfg, chunks = _build(is_obsidian=True)
    assert cfg["flavor"] == "obsidian"
    assert cfg["chunking"].get("default") == {"split": "whole", "title_prefix": True}
    assert len(chunks) == 1, "obsidian must be full_note (one chunk per note)"
    content = chunks[0][1]
    # `{stem}\n{body}` — the note name (stem
    # 'a') is prepended as line 1, then the whole body.
    assert content.startswith("a\n"), "obsidian full_note must prepend the note stem"
    assert "# Alpha" in content and "nested body" in content, "full_note = whole body"


def test_prose_keeps_per_heading():
    cfg, chunks = _build(is_obsidian=False)
    assert cfg["flavor"] == "prose"
    assert cfg["chunking"].get("default") is None
    assert len(chunks) > 1, "non-obsidian prose keeps docpac per-heading grain"


def test_explicit_chunking_default_wins_over_flavor():
    # An obsidian vault that explicitly declares a chunking default is NOT
    # overridden — explicit config always wins.
    marker = '{"name":"sf","schema":{"chunking":{"default":{"split":"heading"}}}}'
    cfg, chunks = _build(is_obsidian=True, marker=marker)
    assert cfg["flavor"] == "obsidian"
    assert cfg["chunking"]["default"] == {"split": "heading"}
    assert len(chunks) > 1, "explicit heading default must survive flavor detection"
