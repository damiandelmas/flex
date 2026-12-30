from __future__ import annotations

import json
import sqlite3
import subprocess
from pathlib import Path

import pytest

from flex.modules.code import refresh, scip as real_scip, unified
from flex.modules.code.manifest import discover, discover_inventory, manifest_signature
from flex.retrieve.presets import PresetLoader

from tests.through_flexsql import run_preset

INSTALL = real_scip.install     # the fixture below puts another in its place


@pytest.fixture(autouse=True)
def indexer(monkeypatch):
    """Stands for the SCIP indexers: links each name to the one definition of that name, and notes what it was asked."""
    from flex.compile import code
    from flex.modules.code import scip

    asked = []

    def read(root, paths):
        asked.append(root)
        read = {p.as_posix(): code.read(p.read_text(), p.suffix[1:], p.as_posix()) for p in paths if p.suffix in (".py", ".ts")}
        defined = {}
        for path, said in read.items():
            for node in said["nodes"]:
                if node["at"]:
                    defined.setdefault(node["section_title"], []).append((path, *node["at"]))
        found = {(path, line, column): defined[name][0] for path, said in read.items() for _i, name, line, column in said["calls"]
                 if len(defined.get(name, ())) == 1}
        return found, set(read), "linked" if read else ""

    monkeypatch.setattr(scip, "read", read)
    monkeypatch.setattr(scip, "install", lambda: None)
    return asked


def _declare(places: Path, place: str, roots: list[str]) -> Path:
    manifest = places / place / ".context" / "about" / "repo.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps(roots), encoding="utf-8")
    return manifest


def test_manifest_is_the_selection_authority_and_keeps_missing_roots(tmp_path):
    places = tmp_path / "places"
    repo = places / "engine" / "repo"
    repo.mkdir(parents=True)
    _declare(places, "engine", ["repo", str(tmp_path / "gone")])

    specs = discover(places)

    assert [spec.repo_id for spec in specs] == ["engine#0", "engine#1"]
    assert specs[0].root_path == repo.resolve()
    assert specs[0].exists is True
    assert specs[1].exists is False

    first = manifest_signature(places)
    (places / "engine" / ".context" / "about" / "repo.json").write_text(
        json.dumps(["repo", str(tmp_path / "gone"), "repo"]), encoding="utf-8"
    )
    assert manifest_signature(places) != first
    assert len(discover(places)) == 3


def test_unified_projection_keeps_exact_provenance(tmp_path):
    places = tmp_path / "places"
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "sample.py").write_text(
        "def callee():\n    return 1\n\n"
        "def caller():\n    return callee()\n",
        encoding="utf-8",
    )
    _declare(places, "engine", [str(repo)])
    output = tmp_path / "flex-code.db"
    stats = unified.build_unified(places, output)

    assert stats["repositories"] == 1
    assert stats["projection_signature"].startswith("sha256:")
    with sqlite3.connect(output) as db:
        assert db.execute(
            "SELECT value FROM _meta WHERE key='cell_type'"
        ).fetchone() == ("flex-code",)
        assert json.loads(db.execute(
            "SELECT value FROM _meta WHERE key='providers'"
        ).fetchone()[0]) == ["flex-exact"]
        assert db.execute(
            "SELECT provider,basis,relation_type,target_name FROM code_relations"
        ).fetchall() == [("flex-exact", "compiler", "CALLS", "callee")]
        assert db.execute(
            "SELECT DISTINCT provider FROM code_capability"
        ).fetchall() == [("flex-exact",)]
        assert db.execute(
            "SELECT name FROM _presets WHERE name='orient'"
        ).fetchone() == ("orient",)


def test_unified_navigation_presets_are_scoped_bounded_and_source_addressable(tmp_path):
    places = tmp_path / "places"
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "a.py").write_text(
        "def local(value: int) -> int:\n"
        "    return value\n\n"
        "def caller() -> int:\n"
        "    return local(1)\n",
        encoding="utf-8",
    )
    (repo / "b.py").write_text(
        "def cross() -> int:\n"
        "    return local(2)\n",
        encoding="utf-8",
    )
    other = tmp_path / "other-repo"
    other.mkdir()
    (other / "other.py").write_text(
        "def local() -> int:\n"
        "    return 3\n\n"
        "def other_caller() -> int:\n"
        "    return local()\n",
        encoding="utf-8",
    )
    _declare(places, "engine", [str(repo)])
    _declare(places, "other", [str(other)])
    output = tmp_path / "flex-code.db"
    unified.build_unified(places, output)

    with sqlite3.connect(output) as db:
        db.row_factory = sqlite3.Row
        loader = PresetLoader(db)

        orient = run_preset(db, "orient")
        preset_rows = next(item["results"] for item in orient if item["query"] == "presets")
        names = {row["name"] for row in preset_rows}
        assert {"blast", "callees", "callers", "graph", "impact", "map", "skeleton"} <= names

        skeleton = run_preset(
            db, "skeleton", {"repo": "engine", "file": "a.py", "max_nodes": 20}
        )
        assert [(row["name"], row["kind"], row["start_line"], row["end_line"])
                for row in skeleton] == [
                    ("local", "function", 1, 2),
                    ("caller", "function", 4, 5),
                ]
        assert skeleton[0]["signature"] == "def local(value: int) -> int:"
        assert "content" not in skeleton[0]

        callers = run_preset(
            db, "callers", {"repo": "engine", "symbol": "local", "file": "*", "def_id": "*"}
        )
        assert {row["caller"] for row in callers} == {"caller", "cross"}
        all_callers = run_preset(
            db, "callers", {"repo": "*", "symbol": "local", "file": "*", "def_id": "*"}
        )
        assert {row["caller"] for row in all_callers} == {"caller", "cross", "other_caller"}
        assert {row["resolution_state"] for row in callers} == {"unique"}
        assert {row["method"] for row in callers} == {"scip"}
        assert {row["lines"] for row in callers} == {"[5]", "[2]"}

        callees = run_preset(
            db, "callees", {"repo": "engine", "symbol": "caller", "file": "*", "def_id": "*"}
        )
        assert [(row["caller"], row["callee"], row["resolution_state"])
                for row in callees] == [("caller", "local", "unique")]

        impact = run_preset(
            db, "impact", {"repo": "engine", "symbol": "local", "depth": 2,
                            "file": "*", "def_id": "*"}
        )
        assert {row["affected"] for row in impact} == {"caller", "cross"}
        assert all(row["root_resolution_state"] == "unique" for row in impact)

        blast = run_preset(
            db, "blast", {"repo": "engine", "paths": json.dumps(["a.py"]),
                           "depth": 2, "max_nodes": 20}
        )
        blast_files = next(item["results"] for item in blast if item["query"] == "files")
        blast_impact = next(item["results"] for item in blast if item["query"] == "impact")
        assert [row["file"] for row in blast_files] == ["a.py"]
        assert {row["name"] for row in blast_impact} >= {"local", "caller", "cross"}
        assert any(row["role"] == "dependent" and row["name"] == "cross"
                   for row in blast_impact)

        mapped = run_preset(
            db, "map", {"repo": "engine", "max_dirs": 10, "max_hotspots": 10}
        )
        directories = next(item["results"] for item in mapped if item["query"] == "directories")
        hotspots = next(item["results"] for item in mapped if item["query"] == "hotspots")
        assert {row["cluster"] for row in directories} == {"a.py", "b.py"}
        assert hotspots[0]["name"] == "local"
        assert hotspots[0]["incoming_edges"] == 2

        graph = run_preset(
            db, "graph", {"repo": "engine", "max_nodes": 20, "max_edges": 20}
        )
        assert {item["query"] for item in graph} == {"nodes", "edges", "summary"}
        assert next(item for item in graph if item["query"] == "summary")["results"][0]["relation_rows"] == 2


def test_unified_skeleton_preserves_typescript_kinds_and_spans(tmp_path):
    places = tmp_path / "places"
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "web.ts").write_text(
        "export class Worker {\n"
        "  run(value: string): string {\n"
        "    return value;\n"
        "  }\n"
        "}\n"
        "export const helper = (value: string): string => value;\n",
        encoding="utf-8",
    )
    _declare(places, "engine", [str(repo)])
    output = tmp_path / "flex-code.db"
    unified.build_unified(places, output)

    with sqlite3.connect(output) as db:
        db.row_factory = sqlite3.Row
        rows = run_preset(
            db, "skeleton", {"repo": "engine", "file": "web.ts", "max_nodes": 20}
        )

    assert [(row["name"], row["kind"], row["start_line"], row["end_line"])
            for row in rows] == [
                ("Worker", "class", 1, 5),
                ("run", "method", 2, 4),
                ("helper", "function", 6, 6),
            ]
    assert [row["signature"] for row in rows] == [
        "export class Worker",
        "run(value: string): string",
        "export const helper = (value: string): string =>",
    ]


def test_unified_refresh_rebuilds_from_manifest_and_is_atomic_on_failure(tmp_path, monkeypatch):
    places = tmp_path / "places"
    repo = tmp_path / "repo"
    repo.mkdir()
    source = repo / "sample.py"
    source.write_text("def run():\n    return 1\n", encoding="utf-8")
    _declare(places, "engine", [str(repo)])
    output = tmp_path / "flex-code.db"
    unified.build_unified(places, output)

    before = sqlite3.connect(output).execute(
        "SELECT value FROM _meta WHERE key='projection_signature'"
    ).fetchone()[0]
    source.write_text("def run():\n    return 2\n", encoding="utf-8")
    assert refresh.refresh(str(output), dry_run=True)["changed"] is True
    refreshed = refresh.refresh(str(output))
    assert refreshed["changed"] is True
    with sqlite3.connect(output) as db:
        after = db.execute(
            "SELECT value FROM _meta WHERE key='projection_signature'"
        ).fetchone()[0]
        assert after != before

    source.write_text("def run():\n    return 3\n", encoding="utf-8")
    monkeypatch.setattr(unified, "_index_repository", lambda *args, **more: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="boom"):
        unified.build_unified(places, output)
    with sqlite3.connect(output) as db:
        assert db.execute(
            "SELECT value FROM _meta WHERE key='projection_signature'"
        ).fetchone()[0] == after
        assert "return 2" in db.execute("SELECT content FROM code_objects WHERE name='run'").fetchone()[0]


def test_failed_refresh_is_not_rebuilt_until_inputs_change(tmp_path, monkeypatch):
    places = tmp_path / 'places'
    repo = tmp_path / 'repo'
    repo.mkdir()
    source = repo / 'app.py'
    source.write_text('def app():\n    return 1\n')
    _declare(places, 'engine', [str(repo)])
    output = tmp_path / 'flex-code.db'
    unified.build_unified(places, output)
    source.write_text('def app():\n    return 222\n')
    calls = []
    real_refresh = unified.refresh_in_place
    def broken(*args, **kwargs):
        calls.append(args)
        raise RuntimeError('compiler failure')
    monkeypatch.setattr(unified, 'refresh_in_place', broken)
    with pytest.raises(RuntimeError, match='compiler failure'):
        refresh.refresh(str(output))
    with pytest.raises(RuntimeError, match='previous build failed'):
        refresh.refresh(str(output))
    assert len(calls) == 1
    # An interrupted attempt has the same protection as an ordinary exception.
    attempt = output.with_suffix('.db.refresh-attempt.json')
    receipt = json.loads(attempt.read_text());receipt['state'] = 'building'
    attempt.write_text(json.dumps(receipt))
    with pytest.raises(RuntimeError, match='previous build failed'):
        refresh.refresh(str(output))
    assert len(calls) == 1
    # Compiler fixes trigger automatic recovery for the same source inputs.
    monkeypatch.setattr(refresh, '_implementation_signature', lambda: 'fixed-compiler')
    monkeypatch.setattr(unified, 'refresh_in_place', real_refresh)
    assert refresh.refresh(str(output))['changed']
    assert not attempt.exists()
    source.write_text('def app():\n    return 333333\n')
    assert refresh.refresh(str(output))['changed']


def test_source_signature_detects_edit_older_than_newest_file(tmp_path):
    import os
    older = tmp_path / 'older.py'; newest = tmp_path / 'newest.py'
    older.write_text('old');newest.write_text('new')
    os.utime(older, ns=(1000000000,1000000000))
    os.utime(newest, ns=(9000000000,9000000000))
    before = unified._source_signature(tmp_path)
    older.write_text('NEW')
    os.utime(older, ns=(2000000000,2000000000))
    assert unified._source_signature(tmp_path) != before


def test_extractor_change_reparses_unchanged_content(tmp_path, monkeypatch):
    repo = tmp_path / 'repo';repo.mkdir()
    (repo/'one.py').write_text('def one():\n    return 1\n')
    places = tmp_path / 'places';_declare(places, 'one', [str(repo)])
    output = tmp_path/'flex-code.db'
    unified.build_unified(places, output)
    compiler, extractor = unified._compiler_signatures()
    monkeypatch.setattr(unified, '_compiler_signatures', lambda: (compiler+'new', extractor+'new'))
    unified.build_unified(places, output)
    with sqlite3.connect(output) as db:
        assert db.execute("SELECT parsed FROM code_repository_refresh").fetchone() == (1,)


def test_transient_build_failure_recovers_after_persisted_cooldown(tmp_path, monkeypatch):
    repo = tmp_path/'repo';repo.mkdir()
    source = repo/'one.py';source.write_text('def one():\n    return 1\n')
    places = tmp_path/'places';_declare(places,'one',[str(repo)])
    output = tmp_path/'flex-code.db';unified.build_unified(places,output)
    source.write_text('def one():\n    return 22\n')
    real_refresh = unified.refresh_in_place
    def unavailable(*args, **kwargs):
        raise RuntimeError('temporarily unavailable')
    monkeypatch.setattr(unified,'refresh_in_place',unavailable)
    with pytest.raises(RuntimeError,match='temporarily unavailable'):
        refresh.refresh(str(output))
    attempt = output.with_suffix('.db.refresh-attempt.json')
    receipt = json.loads(attempt.read_text())
    assert receipt['attempt_count'] == 1
    monkeypatch.setattr(unified,'refresh_in_place',real_refresh)
    with pytest.raises(RuntimeError,match='retry backoff'):
        refresh.refresh(str(output))
    receipt['retry_after'] = 0;attempt.write_text(json.dumps(receipt))
    assert refresh.refresh(str(output))['changed']
    assert not attempt.exists()


def test_runtime_data_and_build_output_do_not_invalidate_code_projection(tmp_path):
    (tmp_path/'app.py').write_text('def app():\n    return 1\n')
    before = unified._source_signature(tmp_path)
    (tmp_path/'activity.json').write_text('{"events": 1}')
    (tmp_path/'runtime.db').write_bytes(b'runtime database')
    build = tmp_path/'.wrangler'/'tmp';build.mkdir(parents=True)
    (build/'bundle.js').write_text('generated build artifact')
    assert unified._source_signature(tmp_path) == before
    (tmp_path/'app.py').write_text('def app():\n    return 222\n')
    assert unified._source_signature(tmp_path) != before


def _repo(path: Path, **files: str) -> Path:
    path.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", str(path)], check=True)
    for name, text in (files or {"app": "def app():\n    return 1\n"}).items():
        (path / f"{name}.py").write_text(text)
    return path


@pytest.fixture
def installed(tmp_path, monkeypatch):
    """Run flex-code's own install against a registry and folder of its own."""
    import io
    from types import SimpleNamespace

    from rich.console import Console

    import flex.modules.fs.install as fs_install
    import flex.registry as registry
    from flex.modules.code import install

    cells = tmp_path / "cells"
    calls = []
    monkeypatch.delenv("FLEX_CODE_DECLARATIONS", raising=False)
    monkeypatch.setenv("FLEX_REGISTRY", str(tmp_path / "no-registry.db"))
    monkeypatch.setattr(registry, "CELLS_DIR", cells)
    monkeypatch.setattr(registry, "resolve_cell",
                        lambda name: cells / f"{name}.db" if (cells / f"{name}.db").exists() else None)
    monkeypatch.setattr(registry, "register_cell", lambda *a, **k: calls.append(("register", k)))
    monkeypatch.setattr(registry, "mark_refresh_committed", lambda *a, **k: None)
    monkeypatch.setattr(fs_install, "configure_runtime", lambda *a: calls.append(("runtime", a[0])))

    def run(**args):
        out = io.StringIO()
        install.run(SimpleNamespace(**{"path": None, "declarations": None, "name": None, **args}),
                    Console(file=out, width=200))
        return out.getvalue()

    run.cell, run.calls = cells / "flex-code.db", calls
    return run


def _repositories(cell: Path) -> dict[str, str]:
    with sqlite3.connect(cell) as db:
        return dict(db.execute("SELECT repo_id,root_path FROM code_repositories"))


def test_a_plain_path_is_enough_and_a_second_one_is_added(tmp_path, installed):
    first, second = _repo(tmp_path / "a" / "shop"), _repo(tmp_path / "b" / "shop")
    (first / "README.md").write_text("# Shop\n")

    out = installed(path=str(first))
    assert "1 Markdown file:" in out
    assert _repositories(installed.cell) == {"shop": first.as_posix()}
    assert ("runtime", "flex-code") in installed.calls
    assert not (first / ".context").exists()

    assert "Markdown" not in installed(path=str(second))
    installed(path=str(first))                 # again changes nothing
    assert _repositories(installed.cell) == {"shop": first.as_posix(), "shop-2": second.as_posix()}
    with sqlite3.connect(installed.cell) as db:
        assert json.loads(db.execute("SELECT value FROM _meta WHERE key='selections'").fetchone()[0]) == [
            str(first), str(second)]


def test_a_path_joins_the_declared_repositories_and_never_replaces_them(tmp_path, installed):
    declared, added = _repo(tmp_path / "declared"), _repo(tmp_path / "engine")
    places = tmp_path / "places"
    _declare(places, "engine", [str(declared)])
    installed(declarations=str(places))
    installed(path=str(added))
    assert _repositories(installed.cell) == {"engine": declared.as_posix(), "engine-2": added.as_posix()}

    installed(path=str(declared))              # already declared: one repository, both reasons kept
    assert _repositories(installed.cell) == {"engine": declared.as_posix(), "engine-2": added.as_posix()}

    import shutil
    shutil.rmtree(places)
    with pytest.raises(SystemExit, match="does not exist"):
        installed(path=str(added))
    assert set(_repositories(installed.cell)) == {"engine", "engine-2"}


def test_a_repository_given_by_path_is_refreshed(tmp_path, installed):
    repo = _repo(tmp_path / "shop")
    installed(path=str(repo))
    assert refresh.refresh(str(installed.cell))["changed"] is False
    (repo / "app.py").write_text("def renamed():\n    return 22\n")
    assert refresh.refresh(str(installed.cell), dry_run=True)["changed"] is True
    assert refresh.refresh(str(installed.cell))["changed"] is True
    assert refresh.refresh(str(installed.cell))["changed"] is False
    with sqlite3.connect(installed.cell) as db:
        assert db.execute("SELECT name FROM code_objects WHERE name IS NOT NULL").fetchall() == [("renamed",)]


def test_a_path_that_cannot_be_read_says_why(tmp_path, installed):
    with pytest.raises(SystemExit, match="--path"):
        installed()
    with pytest.raises(SystemExit, match="not a folder"):
        installed(path=str(tmp_path / "gone"))
    (tmp_path / "empty").mkdir()
    with pytest.raises(SystemExit, match="no code files"):
        installed(path=str(tmp_path / "empty"))
    _declare(tmp_path / "places", "engine", [str(tmp_path)])
    with pytest.raises(SystemExit, match="--declarations"):
        installed(path=str(tmp_path / "places"))
    assert not installed.cell.exists()


def test_what_git_ignores_is_left_out_and_leaves_when_it_becomes_ignored(tmp_path):
    repo = _repo(tmp_path / "shop", app="def app():\n    return 1\n", kept="def kept():\n    return 1\n")
    subprocess.run(["git", "-C", str(repo), "add", "kept.py"], check=True)
    generated = repo / "generated"
    generated.mkdir()
    (generated / "g.py").write_text("def generated():\n    return 1\n")
    output = tmp_path / "flex-code.db"
    places = tmp_path / "places"
    _declare(places, "shop", [str(repo)])
    names = lambda: {Path(p).name for (p,) in sqlite3.connect(output).execute(
        "SELECT DISTINCT source_path FROM code_objects")}

    unified.build_unified(places, output)
    assert names() == {"app.py", "kept.py", "g.py"}
    (repo / ".gitignore").write_text("generated/\nkept.py\n")     # kept.py is tracked, so it stays
    assert refresh.refresh(str(output))["changed"]
    assert names() == {"app.py", "kept.py"}

    # a folder asked for by name is read even when the repository around it ignores it
    assert [p.name for p in unified.source_files(generated)] == ["g.py"]


def _edges(output) -> set[tuple]:
    with sqlite3.connect(output) as db:
        return set(db.execute("SELECT o.name, r.target_name, r.method FROM code_relations r JOIN code_exact_objects o "
                              "ON o.object_id = r.source_object_id AND o.repo_id = r.repo_id WHERE r.relation_type = 'CALLS'"))


def test_one_repository_changes_and_the_other_is_left_alone(tmp_path, indexer):
    first, other = _repo(tmp_path / "first", one="def one():\n    return two()\n\ndef two():\n    return 1\n"), _repo(
        tmp_path / "other", stable="def stable():\n    return target()\n\ndef target():\n    return 2\n")
    output = tmp_path / "flex-code.db"
    build = lambda: unified.build_unified(None, output, plan=unified.source_plan(None, (str(first), str(other))))
    build()
    held = lambda: sqlite3.connect(output).execute("SELECT * FROM code_relations WHERE repo_id='other'").fetchall()
    before = held()
    indexer.clear()
    (first / "one.py").write_text("def one():\n    return three()\n\ndef three():\n    return 333\n")
    assert build()["repositories_refreshed"] == 1
    assert indexer == [first] and held() == before
    assert _edges(output) == {("one", "three", "scip"), ("stable", "target", "scip")}
    (first / "one.py").unlink()
    build()
    with sqlite3.connect(output) as db:
        assert db.execute("SELECT count(*) FROM _raw_sources WHERE source_id LIKE '%/one.py'").fetchone() == (0,)
    assert _edges(output) == {("stable", "target", "scip")}


def test_links_outlive_an_edit_and_the_indexer_rests(tmp_path, indexer):
    repo = _repo(tmp_path / "shop", a="def find():\n    pass\n\ndef go():\n    find()\n")
    output = tmp_path / "flex-code.db"
    unified.build_unified(None, output, plan=unified.source_plan(None, (str(repo),)))
    (repo / "a.py").write_text("# moved down\n\ndef find():\n    return 1\n\ndef go():\n    find()\n    new()\n\ndef new():\n    pass\n")
    assert refresh.refresh(str(output))["changed"]
    assert len(indexer) == 1                                      # asked once, and not again so soon
    assert _edges(output) == {("go", "find", "scip"), ("go", "new", "open")}
    with sqlite3.connect(output) as db:
        assert db.execute("SELECT properties_json FROM code_relations WHERE target_name='find'").fetchone() == ('{"lines":[7]}',)
        db.execute("UPDATE code_repository_links SET linked_at = linked_at - 3600")
    assert refresh.refresh(str(output))["changed"]                # nothing was edited; the links were owed
    assert len(indexer) == 2 and _edges(output) == {("go", "find", "scip"), ("go", "new", "scip")}
    assert refresh.refresh(str(output))["changed"] is False


def test_without_an_indexer_a_call_is_known_by_its_name(tmp_path, monkeypatch):
    from flex.modules.code import scip

    monkeypatch.setattr(scip, "read", lambda root, paths: ({}, set(), "Python: calls not linked, no Node.js"))
    repo = _repo(tmp_path / "shop", a="def find():\n    pass\n\ndef go(x):\n    find()\n    x.elsewhere()\n")
    output = tmp_path / "flex-code.db"
    unified.build_unified(None, output, plan=unified.source_plan(None, (str(repo),)))
    assert _edges(output) == {("go", "find", "name")}
    with sqlite3.connect(output) as db:
        db.row_factory = sqlite3.Row
        ask = {"symbol": "find", "repo": "*", "file": "*", "def_id": "*"}
        warning = ("calls in shop are not fully linked, so some callers may be missing: in 1 of 1 files they are matched by name only "
                   "(Python: calls not linked, no Node.js)")
        assert [(r["caller"], r["resolution_state"]) for r in run_preset(db, "callers", ask)] == [(warning, "note"), ("go", "ambiguous")]
        assert [r["affected"] for r in run_preset(db, "impact", ask | {"depth": 3})] == [warning, "go"]
        assert [r["caller"] for r in run_preset(db, "callers", ask | {"symbol": "go"})] == [warning]       # none found, and it says why
        orient = {block["query"]: block["results"] for block in run_preset(db, "orient")}
        assert orient["not_fully_linked"] == [{"warning": warning}]


def test_a_language_flex_has_no_indexer_for_is_named(tmp_path):
    repo = _repo(tmp_path / "shop", a="def find():\n    pass\n\ndef go():\n    find()\n")
    (repo / "b.go").write_text("package m\nfunc F() { G() }\nfunc G() {}\n")
    output = tmp_path / "flex-code.db"
    build = lambda: unified.build_unified(None, output, plan=unified.source_plan(None, (str(repo),)))
    build()
    with sqlite3.connect(output) as db:
        assert db.execute("SELECT files, of, says FROM code_link_gaps").fetchall() == [(1, 2,
            "calls in shop are not fully linked, so some callers may be missing: in 1 of 2 files they are matched by name only "
            "(flex installs no indexer for go)")]
    (repo / "b.go").unlink()
    build()
    with sqlite3.connect(output) as db:
        assert db.execute("SELECT * FROM code_link_gaps").fetchall() == []


def test_what_scip_places_outside_is_not_linked_to_ours(tmp_path, monkeypatch):
    from flex.modules.code import scip

    repo = _repo(tmp_path / "shop", a="def open():\n    pass\n", b="open('x')\nthing.open()\n")
    b = (repo / "b.py").as_posix()
    monkeypatch.setattr(scip, "read", lambda root, paths: ({(b, 1, 0): None, (b, 2, 6): None}, {p.as_posix() for p in paths}, ""))
    output = tmp_path / "flex-code.db"
    unified.build_unified(None, output, plan=unified.source_plan(None, (str(repo),)))
    assert _edges(output) == set()


def test_two_definitions_of_one_name_keep_their_own_calls(tmp_path, monkeypatch):
    from flex.modules.code import scip

    repo = _repo(tmp_path / "shop", a="def one():\n    pass\n\ndef two():\n    pass\n\nif x:\n    def go():\n        one()\nelse:\n    def go():\n        two()\n")
    a = (repo / "a.py").as_posix()
    monkeypatch.setattr(scip, "read", lambda root, paths: ({(a, 9, 8): (a, 1, 4), (a, 12, 8): (a, 4, 4)}, {a}, ""))
    output = tmp_path / "flex-code.db"
    unified.build_unified(None, output, plan=unified.source_plan(None, (str(repo),)))
    with sqlite3.connect(output) as db:
        assert set(db.execute("SELECT o.start_line, r.target_name FROM code_relations r JOIN code_exact_objects o "
                              "ON o.object_id = r.source_object_id")) == {(8, "one"), (11, "two")}


def test_the_watch_list_follows_the_repositories(tmp_path):
    places, first, second = tmp_path / "places", _repo(tmp_path / "one"), _repo(tmp_path / "two")
    _declare(places, "one", [str(first)])
    output = tmp_path / "flex-code.db"
    unified.build_unified(places, output)
    _declare(places, "two", [str(second)])
    assert refresh.refresh(str(output))["changed"]
    with sqlite3.connect(output) as db:
        assert set(json.loads(db.execute("SELECT value FROM _meta WHERE key='selections'").fetchone()[0])) == {
            str(places), str(first), str(second)}


def _scip(documents) -> bytes:
    """A SCIP index, written by hand: {path: [(line, column, symbol, is it the definition)]}."""
    def field(number, value):
        body = bytes([value]) if isinstance(value, int) else bytes([len(value) & 127 | 128, len(value) >> 7]) + value
        return bytes([number << 3 | (0 if isinstance(value, int) else 2)]) + body
    return b"".join(field(2, field(1, path.encode()) + b"".join(field(2, field(1, bytes([line - 1, column, column + 1]))
                    + field(2, symbol.encode()) + field(3, int(defined))) for line, column, symbol, defined in held))
                    for path, held in documents.items())


def test_node_is_found_again_without_the_persons_path(tmp_path, monkeypatch):
    """The worker links in the background, where the PATH leads neither to nvm's folder nor to Homebrew's."""
    from flex.modules.code import scip

    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex"))
    node = tmp_path / "nvm" / "bin" / "node"
    node.parent.mkdir(parents=True)
    node.write_text("")
    terminal = tmp_path / "fnm_multishells" / "1"           # fnm leads to it by a path that ends with the terminal
    terminal.parent.mkdir()
    terminal.symlink_to(node.parent)
    where = {"with": str(terminal / "node")}
    monkeypatch.setattr(scip.shutil, "which", lambda name, path=None: where.get("with") if name == "node" else None)
    assert INSTALL() == "Node.js is not on this computer"          # no npm: only the place is kept
    where.clear()
    assert scip._node() == str(terminal / "node")
    terminal.unlink()
    assert scip._node() == str(node)
    node.unlink()
    assert scip._node() is None


def test_the_indexers_are_started_by_their_full_paths_and_a_folder_is_no_option(tmp_path, monkeypatch):
    """npm's launchers look for node by name, and Windows looks in the current folder first: the repository's own."""
    from flex.modules.code import scip

    monkeypatch.undo()
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex"))
    for command, main in scip.MAIN.items():
        place = tmp_path / "flex" / "scip" / "node_modules" / "@sourcegraph" / command / main
        place.parent.mkdir(parents=True)
        place.write_text("")
    monkeypatch.setattr(scip, "_node", lambda: str(tmp_path / "bin" / "node"))
    ran = []
    monkeypatch.setattr(scip.subprocess, "run", lambda words, **more: ran.append(words) or subprocess.CompletedProcess(words, 1, "", "no"))
    repo = tmp_path / "shop"
    (repo / "--yarn-workspaces").mkdir(parents=True)
    (repo / "--yarn-workspaces" / "tsconfig.json").write_text("{}")
    (repo / "--yarn-workspaces" / "a.ts").write_text("export const a = 1\n")
    (repo / "b.py").write_text("b = 1\n")
    scip.read(repo, [repo / "--yarn-workspaces" / "a.ts", repo / "b.py"])
    assert ran and all(Path(words[0]).is_absolute() and Path(words[1]).is_absolute() for words in ran)
    assert any("./--yarn-workspaces" in words for words in ran) and not any("--yarn-workspaces" in words for words in ran)


def test_a_scip_index_is_read(monkeypatch):
    from flex.modules.code import scip

    index = _scip({"a.ts": [(1, 15, "npm x 1 a.ts/Row#", True), (2, 5, "local 1", True)],
                   "b.ts": [(3, 30, "npm x 1 a.ts/Row#", False), (5, 9, "npm x 1 a.ts/Row#`<constructor>`().", False), (3, 5, "npm y 1 z.ts/out().", False), (4, 1, "local 1", False)]})
    assert scip.references(index, "/r") == (
        {("/r/b.ts", 3, 30): ("/r/a.ts", 1, 15), ("/r/b.ts", 5, 9): ("/r/a.ts", 1, 15), ("/r/b.ts", 3, 5): None, ("/r/b.ts", 4, 1): None}, {"/r/a.ts", "/r/b.ts"})


def test_the_real_indexers_link_and_write_nothing_into_the_repository(tmp_path, monkeypatch):
    """Runs where flex's own copies of them are installed (flex init --module flex-code)."""
    monkeypatch.undo()
    from flex.modules.code import scip

    if not (scip._program("scip-python") and scip._program("scip-typescript")):
        pytest.skip("the SCIP indexers are not here")
    repo = tmp_path / "shop"
    files = {"src/shop/__init__.py": "", "src/shop/store.py": "class Store:\n    def save(self):\n        pass\n",
             "tests/test_store.py": "from shop.store import Store as S\n\ndef test_save():\n    s = S()\n    s.save()\n",
             "web/a.ts": "export class Row { open() {} }\n", "web/b.js": "import { Row } from './a';\nconst r = new Row();\nr.open();\n"}
    for name, text in files.items():
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(text)
    output = tmp_path / "flex-code.db"
    unified.build_unified(None, output, plan=unified.source_plan(None, (str(repo),)))
    assert {(a, b) for a, b, how in _edges(output) if how == "scip"} == {
        ("test_save", "Store"), ("test_save", "save"), ("(module)", "Row"), ("(module)", "open")}
    assert {p.relative_to(repo).as_posix() for p in repo.rglob("*") if p.is_file()} == set(files)


def test_the_libraries_of_an_active_environment_are_not_read(tmp_path, monkeypatch):
    """scip-python follows an import into every library it can find, and some keep it for hours."""
    from flex.modules.code import scip

    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex"))
    monkeypatch.setenv("VIRTUAL_ENV", str(tmp_path / "active"))
    (tmp_path / "shop").mkdir()
    (tmp_path / "shop" / "a.py").write_text("import networkx\n")
    seen = {}

    def run(copy, command, *arguments):
        seen.update(json.loads((copy / "pyrightconfig.json").read_text()))
        seen["packages"] = json.loads(Path(arguments[arguments.index("--environment") + 1]).read_text())
        return {}, set()

    monkeypatch.setattr(scip, "_run", run)
    scip._python(tmp_path / "shop", [tmp_path / "shop" / "a.py"])
    environment = Path(seen["venvPath"]) / seen["venv"]
    assert environment == tmp_path / "flex" / "scip" / "python" and (environment / "pyvenv.cfg").is_file()
    assert [p for folder in environment.rglob("site-packages") for p in folder.iterdir()] == [] and seen["packages"] == []
    assert not any("active" in str(value) for value in seen.values())
