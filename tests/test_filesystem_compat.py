import sqlite3

from tests.test_filesystem_install import _args, _isolate


def test_legacy_aliases_preserve_narrow_scope_and_embedding_posture(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    root = tmp_path / "corpus"
    root.mkdir()
    (root / "note.md").write_text("# Note\nSee [[Missing]].\n")
    (root / "app.py").write_text("def run():\n    return 1\n")
    (root / "plain.txt").write_text("plain text")

    import flex.cli as cli
    from flex.registry import resolve_cell

    cli.cmd_init(_args(
        root, "legacy_markdown", module="markdown", path=None, vault=str(root),
    ))
    markdown = sqlite3.connect(resolve_cell("legacy_markdown"))
    assert {row[0] for row in markdown.execute("SELECT source_id FROM _raw_sources")} == {
        "note.md"
    }
    assert markdown.execute("SELECT value FROM _meta WHERE key='embed'").fetchone()[0] == "true"
    assert markdown.execute("SELECT COUNT(*) FROM _edges_wikilink").fetchone()[0] == 0
    markdown.close()

    cli.cmd_init(_args(root, "legacy_code", module="codegraph"))
    code = sqlite3.connect(resolve_cell("legacy_code"))
    assert {row[0] for row in code.execute("SELECT source_id FROM _raw_sources")} == {
        "app.py"
    }
    assert code.execute("SELECT value FROM _meta WHERE key='embed'").fetchone()[0] == "false"
    assert code.execute("SELECT value FROM _meta WHERE key='vec:model'").fetchone() is None
    code.close()
