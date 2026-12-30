from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from flex.modules.wiki.links import extract_links, page_title
from tests.test_filesystem_install import _args, _isolate
from tests.through_flexsql import run_preset

ROOT = Path("/wiki")


def _links(body: str, page: str = "guide/start.md"):
    return [(link.text, link.target, link.anchor, link.place) for link in extract_links(body, page, ROOT)]


def test_where_an_ordinary_link_leads():
    assert _links("[a](next.md) [b](../index.md#top) [c](/tables/orders.md) [d](<my page.md> \"T\")") == [
        ("a", "guide/next.md", None, "page"), ("b", "index.md", "top", "page"),
        ("c", "tables/orders.md", None, "page"), ("d", "guide/my page.md", None, "page")]
    assert _links("[a](my%20page.md?x=1) [b](../setup/) [c](..) [d](../src/app.py)") == [
        ("a", "guide/my page.md", None, "page"), ("b", "setup", None, "file"),
        ("c", "", None, "file"), ("d", "src/app.py", None, "file")]
    assert _links("[a](https://x.dev/a_(b)) [b](mailto:a@b.c) [c](../../out.md) [d](/wiki/guide/n.md)") == [
        ("a", "https://x.dev/a_(b)", None, "web"), ("b", "mailto:a@b.c", None, "web"),
        ("c", "../out.md", None, "outside"), ("d", "guide/n.md", None, "page")]


def test_links_by_name_and_what_is_not_a_link():
    assert _links("See [the orders][o], [Orders] and [none][x].\n\n[o]: ../t/orders.md 'T'\n[orders]: <a.md>\n[^1]: note.md") == [
        ("the orders", "t/orders.md", None, "page"), ("Orders", "guide/a.md", None, "page")]
    assert _links("![pic](a.md) `[code](b.md)` \\[no](c.md) [here](#part) [self](start.md) <!-- [h](d.md) -->\n"
                  "```\n[fenced](e.md)\n```\n~~~\n[fenced](f.md)\n~~~\n") == []
    assert _links("[![badge](b.svg)](ci.md) [`name`](n.md)\n\n- item\n\n    more [nested](m.md)") == [
        ("![badge](b.svg)", "guide/ci.md", None, "page"), ("`name`", "guide/n.md", None, "page"),
        ("nested", "guide/m.md", None, "page")]


def test_a_long_page_of_brackets_is_read_quickly():
    import time
    started = time.monotonic()
    for text in ("[" * 50_000, "[a](" * 20_000, "[a](b" * 20_000 + "\n[x]: y.md", "[[a]" * 20_000 + "]("):
        extract_links(text + "](", "a.md", ROOT)
    assert time.monotonic() - started < 10


def test_what_a_page_calls_itself():
    assert page_title({"title": "Orders"}, "# Other", "x") == "Orders"
    assert page_title({}, "```\n# not this\n```\n# The page #\n", "x") == "The page"
    assert page_title({}, "text", "x") == "x"


@pytest.fixture
def wiki(tmp_path, monkeypatch):
    _isolate(monkeypatch, tmp_path)
    root = tmp_path / "handbook"
    (root / "tables" / "deep").mkdir(parents=True)
    (root / "index.md").write_text(
        "---\ntitle: Handbook\ntype: index\ntags: [start, sales]\n---\n# Welcome\n\n"
        + "Where the sales tables are described, one page each. " * 5
        + "\n\n## Tables\n\nRead [the orders](tables/orders.md#keys) before anything else here.\n\n"
          "## Gone\n\nThe [old page](old.md) and the [script](run.py) are named here too.\n")
    (root / "tables" / "orders.md").write_text("---\ntype: table\n---\n# Orders\n\nBack [home](../), see [[customers]].\n")
    (root / "tables" / "customers.md").write_text("# Customers\n\nPeople who buy.\n")
    (root / "tables" / "deep" / "lonely.md").write_text("Nothing points here.\n")
    (root / "run.py").write_text("def run():\n    return 1\n")

    import flex.cli as cli
    from flex.registry import resolve_cell

    def install(path=root, name="handbook", **overrides):
        cli.cmd_init(_args(path, name, module="flex-wiki", **overrides))
        return resolve_cell(name)

    install.root = root
    return install


def _rows(path, sql):
    with sqlite3.connect(path) as db:
        return db.execute(sql).fetchall()


def test_a_folder_becomes_pages_sections_links_and_fields(wiki, capsys):
    cell = wiki()
    assert "1 code file: use flex-code for those" in capsys.readouterr().out
    assert _rows(cell, "SELECT path, title, folder FROM pages ORDER BY path") == [
        ("index.md", "Handbook", ""), ("tables/customers.md", "Customers", "tables"),
        ("tables/deep/lonely.md", "lonely", "tables/deep"), ("tables/orders.md", "Orders", "tables")]
    assert _rows(cell, "SELECT l.from_path, s.heading, l.kind, l.target, l.to_path, l.state FROM links l "
                       "LEFT JOIN sections s ON s.id = l.section_id ORDER BY 1, 4") == [
        ("index.md", "Gone", "markdown", "old.md", None, "missing"),
        ("index.md", "Gone", "markdown", "run.py", None, "file"),
        ("index.md", "Tables", "markdown", "tables/orders.md", "tables/orders.md", "page"),
        ("tables/orders.md", "", "markdown", "", "index.md", "page"),
        ("tables/orders.md", "", "wikilink", "tables/customers.md", "tables/customers.md", "page")]
    assert _rows(cell, "SELECT path, value FROM fields WHERE field = 'type' ORDER BY path") == [
        ("index.md", "index"), ("tables/orders.md", "table")]
    names = {name for (name,) in _rows(cell, "SELECT name FROM _presets")}
    assert names == {"orient", "tree", "outline", "links", "missing", "unlinked"}


def test_a_link_finds_its_page_when_the_page_comes_later(wiki):
    from flex.modules.fs.compile.worker import reconcile_cell

    cell = wiki()
    (wiki.root / "old.md").write_text("# Old\n\nIt came back.\n")
    (wiki.root / "tables" / "orders.md").unlink()
    with sqlite3.connect(cell) as db:
        reconcile_cell(db, wiki.root, file_kinds=("markdown",), embed_enabled=False, defer_wikilinks=True)
    assert _rows(cell, "SELECT target, state FROM links ORDER BY 1") == [
        ("old.md", "page"), ("run.py", "file"), ("tables/orders.md", "missing")]


def test_each_brings_its_own_skill(wiki, tmp_path):
    import flex.cli as cli

    skills = tmp_path / "home" / ".claude" / "skills"
    wiki()
    assert {path.name for path in skills.iterdir()} == {"flex", "flex-wiki"}
    cli.cmd_init(_args(wiki.root, None, module="flex-code", declarations=None))
    assert {path.name for path in skills.iterdir()} == {"flex", "flex-wiki", "flex-code"}


def test_sync_leaves_a_wiki_its_own_queries(wiki):
    from flex.manage.install_presets import ensure_cell_presets

    cell = wiki()
    before = _rows(cell, "SELECT name, sql FROM _presets ORDER BY name")
    with sqlite3.connect(cell) as db:
        ensure_cell_presets(db, "filesystem")
    assert _rows(cell, "SELECT name, sql FROM _presets ORDER BY name") == before


def test_a_vault_is_read_as_one_and_another_database_keeps_no_links(wiki, tmp_path):
    (wiki.root / ".obsidian").mkdir()
    cell = wiki(name="vault")
    assert _rows(cell, "SELECT value FROM _meta WHERE key = 'obsidian'") == [("true",)]
    import flex.cli as cli
    from flex.registry import resolve_cell
    cli.cmd_init(_args(wiki.root, "plain"))
    assert _rows(resolve_cell("plain"), "SELECT name FROM sqlite_master WHERE name LIKE '%wiki_links%'") == []


def test_a_folder_that_cannot_be_a_wiki_says_why(wiki, tmp_path):
    (tmp_path / "empty").mkdir()
    with pytest.raises(SystemExit, match="no Markdown files"):
        wiki(tmp_path / "empty", "empty")
    with pytest.raises(SystemExit, match="not a folder"):
        wiki(tmp_path / "gone", "gone")
    wiki()
    with pytest.raises(SystemExit, match="flex-wiki: database 'handbook' already exists"):
        wiki()


def test_the_saved_queries_answer(wiki):
    cell = wiki(no_embed=True)
    with sqlite3.connect(cell) as db:
        db.row_factory = sqlite3.Row
        tree = run_preset(db, "tree")
        assert [(r["folder"], r["depth"], r["pages"], r["pages_below_and_here"]) for r in tree] == [
            (".", 0, 1, 4), ("tables", 1, 2, 3), ("tables/deep", 2, 1, 1)]
        assert [r["folder"] for r in run_preset(db, "tree", {"folder": "tables", "depth": 0})] == ["tables"]
        assert [r["heading"] for r in run_preset(db, "outline", {"page": "index.md"})] == ["Welcome", "Tables", "Gone"]
        links = run_preset(db, "links", {"page": "tables/orders.md"})
        assert {(r["direction"], r["page"]) for r in links} == {
            ("to this page", "index.md"), ("from this page", "index.md"), ("from this page", "tables/customers.md")}
        assert [(r["page"], r["target"]) for r in run_preset(db, "missing")] == [("index.md", "old.md")]
        assert [r["path"] for r in run_preset(db, "unlinked")] == ["tables/deep/lonely.md"]
        orient = {block["query"]: block["results"] for block in run_preset(db, "orient")}
        assert orient["about"][0]["pages"] == 4 and "no vectors" in orient["about"][0]["search"]
        assert [r["name"] for r in orient["relations"]] == ["pages", "sections", "links", "fields"]
