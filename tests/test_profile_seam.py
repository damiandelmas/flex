"""Parity test for docpac ingest through its profile.

Classification is deterministic and embed-light, so the typed surface is an
exact regression lock. This builds the fixture corpus, runs docpac ingest and
asserts the typed rows match the recorded baseline.

Marked `pipeline` because it runs the real init (embeds 9 tiny chunks);
excluded from a `not pipeline` run.
"""
import sqlite3
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = [pytest.mark.docpac]

# 9 markdown files covering every classify path + a skip + a sidecar override.
FIXTURE = {
    "current/architecture.md": "# Architecture\n\nThe system.\n",
    "changes/code/260101_a-change.md": "# A change\n\nShipped.\n",
    "changes/design/some-design.md": "# Some design\n\n## Decisions\n\nChose X.\n",
    "intended/design/a-spec.md": "# A spec\n\nFuture design.\n",
    "plans/a-plan.md": "# A plan\n\nThe plan.\n",
    "plans/p1/slots/a-slot.md": "# A slot\n\nslot body.\n",
    "onboard/intro.md": "# Intro\n\nonboarding.\n",
    "fm-doc.md": "---\ndoc_type: vision\n---\n# FM doc\n\nfrontmatter override.\n",
    "buffer/skip.md": "# Skip\n\nshould be skipped.\n",
}

# Sidecar: path-keyed override → a-spec.md becomes change.testing / conf 0.7.
SIDECAR = (
    '{"intended/design/a-spec.md": '
    '{"doc_type": "change.testing", "confidence": 0.7, "summary": "sidecar wins"}}'
)

# Baseline: (rel_path, temporal, doc_type, round(confidence,3), summary).
# Deterministic columns only — file_date for non-filename-dated files is
# git/mtime-derived (environment-specific) and asserted separately.
EXPECTED_SOURCES = {
    ("changes/code/260101_a-change.md", "past", "change.code", 1.0, None),
    ("changes/design/some-design.md", "past", "change.design", 1.0, None),
    ("current/architecture.md", "present", "current.architecture", 1.0, None),
    ("fm-doc.md", None, "vision", 1.0, None),         # flat frontmatter override
    ("intended/design/a-spec.md", "past", "change.testing", 0.7, "sidecar wins"),
    ("onboard/intro.md", "exogenous", "external.onboard", 1.0, None),
    ("plans/a-plan.md", "future", "intended.plan", 1.0, None),
    ("plans/p1/slots/a-slot.md", None, "slot", 1.0, None),  # plan ref: category=None
}


def _build_fixture(root: Path) -> None:
    for rel, body in FIXTURE.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(body)
    (root / "_flex_types.json").write_text(SIDECAR)


def _run_ingest(corpus: Path, cell: Path) -> None:
    flex_home = cell.parent / "flexhome"
    flex_home.mkdir(exist_ok=True)
    # Reuse installed immutable model assets; all registry/data writes stay
    # in the test home. An isolated registry must not require a model copy.
    models = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex")) / "models"
    if models.exists() and not (flex_home / "models").exists():
        (flex_home / "models").symlink_to(models.resolve(), target_is_directory=True)
    r = subprocess.run(
        [sys.executable, "-m", "flex.modules.docpac.compile.init",
         str(corpus), "--cell", str(cell), "--file-identity", "deterministic"],
        capture_output=True, text=True,
        env=dict(os.environ, FLEX_HOME=str(flex_home)),
    )
    assert r.returncode == 0, f"ingest failed:\n{r.stdout}\n{r.stderr}"


def _sources(cell: Path):
    c = sqlite3.connect(cell)
    rows = c.execute(
        "SELECT source_path, temporal, doc_type, ROUND(confidence, 3), summary, file_date "
        "FROM _raw_sources"
    ).fetchall()
    c.close()
    return rows


def _rel(path: str, corpus: Path) -> str:
    return str(Path(path).relative_to(corpus))


@pytest.mark.pipeline
def test_parity(tmp_path):
    corpus = tmp_path / "corpus"
    cell = tmp_path / "cell.db"
    _build_fixture(corpus)
    _run_ingest(corpus, cell)

    rows = _sources(cell)
    got = {(_rel(r[0], corpus), r[1], r[2], r[3], r[4]) for r in rows}

    assert got == EXPECTED_SOURCES, (
        "typed surface drift:\n"
        f"  missing: {EXPECTED_SOURCES - got}\n"
        f"  extra:   {got - EXPECTED_SOURCES}"
    )
    # skip: buffer/ absent → 8 sources, not 9
    assert len(rows) == 8
    # filename date is the one stable file_date
    by_path = {_rel(r[0], corpus): r[5] for r in rows}
    assert by_path["changes/code/260101_a-change.md"] == "260101"


@pytest.mark.pipeline
def test_docpac_profile_classify(tmp_path):
    """docpac_profile().classify_source/classify_chunk reproduce the
    _raw_sources + _types_docpac rows init writes, row-for-row."""
    from flex.modules.markdown.compile.profile import docpac_profile
    from flex.modules.docpac.compile.docpac import parse_docpac
    from flex.modules.docpac.compile.classify import load_sidecar, apply_sidecar_overrides
    from flex.modules.docpac.compile.init import _make_file_uuid_resolver, make_source_id, make_chunk_id
    from flex.compile.markdown import normalize_headers, extract_frontmatter, split_sections

    corpus = tmp_path / "corpus"
    cell = tmp_path / "cell.db"
    _build_fixture(corpus)
    _run_ingest(corpus, cell)  # authoritative DB

    prof = docpac_profile()
    assert prof.types_table == "_types_docpac"
    assert prof.split_level == 1

    # Independently drive the profile over the same fixture.
    entries = parse_docpac(str(corpus))
    uuid_keyed, path_keyed = load_sidecar(str(corpus))
    get_uuid, _ = _make_file_uuid_resolver("deterministic", needs_soma_identity=False)
    apply_sidecar_overrides(entries, str(corpus), get_uuid, uuid_keyed, path_keyed)

    c = sqlite3.connect(cell)
    # file_date excluded: backfill is a downstream pipeline step (init 5b),
    # not a classify_source output. classify yields filename-date-or-None;
    # the full file_date contract is asserted in test_parity.
    db_src = {
        r[0]: r[1:] for r in c.execute(
            "SELECT source_id, temporal, doc_type, ROUND(confidence,3), summary, "
            "file_uuid, type, status, keywords FROM _raw_sources")
    }
    db_typ = {
        r[0]: r[1:] for r in c.execute(
            "SELECT chunk_id, temporal, doc_type, facet, section_title, "
            "yaml_type, yaml_status FROM _types_docpac")
    }
    c.close()

    src_checked = typ_checked = 0
    for entry in entries:
        if entry.skip:
            continue
        body_text = Path(entry.path).read_text(encoding="utf-8")
        fm, body = extract_frontmatter(body_text)
        sid = make_source_id(entry.path)

        src = prof.classify_source(entry, fm)  # mutates entry (frontmatter) first
        got = (src["temporal"], src["doc_type"],
               round(src["confidence"], 3), src["summary"],
               src["file_uuid"], src["type"], src["status"],
               src["keywords"])
        assert got == db_src[sid], f"source drift {sid}: {got} != {db_src[sid]}"
        # file_date: classify yields filename-date-or-None (backfill is downstream)
        assert src["file_date"] == entry.file_date
        src_checked += 1

        sections = split_sections(normalize_headers(body), level=prof.split_level,
                                  return_depth=True)
        if not sections:
            sections = [("", body.strip(), 0, 0)]
        for sec in sections:
            row = prof.classify_chunk(entry, fm, sec[:3])
            cid = make_chunk_id(sid, sec[2])
            got_t = (row["temporal"], row["doc_type"], row["facet"],
                     row["section_title"], row["yaml_type"], row["yaml_status"])
            assert got_t == db_typ[cid], f"typed drift {cid}: {got_t} != {db_typ[cid]}"
            typ_checked += 1

    assert src_checked == 8 and typ_checked == 9


@pytest.mark.pipeline
def test_typed_chunks(tmp_path):
    """One typed _types_docpac row per chunk, temporal/doc_type carried through."""
    corpus = tmp_path / "corpus"
    cell = tmp_path / "cell.db"
    _build_fixture(corpus)
    _run_ingest(corpus, cell)

    c = sqlite3.connect(cell)
    n_chunks = c.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
    n_typed = c.execute("SELECT COUNT(*) FROM _types_docpac").fetchone()[0]
    # a-spec.md typed row inherits the sidecar override
    spec = c.execute(
        "SELECT t.temporal, t.doc_type FROM _types_docpac t "
        "JOIN _edges_source e ON t.chunk_id = e.chunk_id "
        "JOIN _raw_sources s ON e.source_id = s.source_id "
        "WHERE s.source_path LIKE '%a-spec.md'"
    ).fetchone()
    # Curated views and the database query catalog survive the profile path.
    views = {r[0] for r in c.execute("SELECT name FROM _views")}
    from flex.retrieve.presets import PresetLoader
    presets = set(PresetLoader(c, cell_name="docpac").list_presets())
    legacy_count = c.execute("SELECT COUNT(*) FROM _presets").fetchone()[0]
    c.close()

    assert n_typed == n_chunks == 9
    assert spec == ("past", "change.testing")
    assert {"sections", "documents"} <= views, f"missing curated views: {views}"
    assert "orient" in presets, f"missing orient preset: {presets}"
    assert legacy_count > 0


# ── context.json self-declaration + docpac-v1 grammar (fast, no model) ──

def test_docpac_v1_mirrors_constants(tmp_path):
    """docpac-v1.json reproduces the live docpac.py constants EXACTLY — the
    decisive mirror check (no cell re-type, no parity drift)."""
    from flex.modules.docpac.compile.context_config import load_context_config
    from flex.modules.docpac.compile import docpac as D

    cfg = load_context_config(tmp_path)  # empty dir → docpac-v1 verbatim
    assert cfg["folder_map"] == D.FOLDER_MAP
    assert cfg["plan_subfolder_map"] == D.PLAN_SUBFOLDER_MAP
    assert cfg["skip_folders"] == set(D.SKIP_FOLDERS)
    assert cfg["indicators"] == set(D.DOCPAC_INDICATORS)
    assert cfg["split_level"] == 1
    assert cfg["type_table"] == "_types_docpac"


def test_context_json_inherit_default(tmp_path):
    """A .context with no context.json inherits docpac-v1."""
    import json
    from flex.modules.docpac.compile.context_config import load_context_config
    from flex.modules.docpac.compile import docpac as D
    # explicit inherit form resolves identically to no-file
    (tmp_path / "context.json").write_text(json.dumps({"schema": {"inherit": "docpac-v1"}}))
    cfg = load_context_config(tmp_path)
    assert cfg["folder_map"] == D.FOLDER_MAP


def test_context_json_override_reprojects(tmp_path):
    """A custom map re-projects a folder onto the canonical (category, subtype)."""
    import json
    from flex.modules.docpac.compile.context_config import load_context_config
    (tmp_path / "context.json").write_text(json.dumps({
        "schema": {"map": {"notes": ["current", "reference"]}}
    }))
    cfg = load_context_config(tmp_path)
    assert cfg["folder_map"]["notes"] == ("current", "reference")
    # canonical spine still intact
    assert cfg["folder_map"]["changes/code"] == ("change", "code")


def test_context_json_rejects_noncanonical(tmp_path):
    """An override introducing a non-canonical category/subtype is rejected."""
    import json
    from flex.modules.docpac.compile.context_config import load_context_config
    # valid category, invalid subtype
    (tmp_path / "context.json").write_text(json.dumps({
        "schema": {"map": {"weird": ["change", "brandnewtype"]}}
    }))
    with pytest.raises(ValueError):
        load_context_config(tmp_path)
    # invalid category, valid subtype
    (tmp_path / "context.json").write_text(json.dumps({
        "schema": {"map": {"weird": ["someposture", "plan"]}}
    }))
    with pytest.raises(ValueError):
        load_context_config(tmp_path)


@pytest.mark.pipeline
def test_worker_matches_batch(tmp_path):
    """The incremental worker types identically to batch: the frontmatter doc_type
    override and the sidecar both flow through the shared docpac profile. The load-bearing upsert still
    preserves confidence/summary (sidecar-owned columns)."""
    from flex.modules.docpac.compile.worker import index_file
    from flex.onnx.embed import ONNXEmbedder

    corpus = tmp_path / "corpus"
    cell = tmp_path / "cell.db"
    _build_fixture(corpus)
    _run_ingest(corpus, cell)  # batch build (writes confidence/summary)

    emb = ONNXEmbedder()
    conn = sqlite3.connect(cell)
    conn.execute("PRAGMA busy_timeout=30000")
    for rel in FIXTURE:
        if rel.startswith("buffer/"):
            continue
        index_file(conn, str(corpus / rel), emb.encode, corpus_root=corpus)
    conn.commit()
    rows = conn.execute(
        "SELECT source_path, temporal, doc_type, ROUND(confidence,3), summary "
        "FROM _raw_sources").fetchall()
    conn.close()

    got = {(_rel(r[0], corpus), r[1], r[2], r[3], r[4]) for r in rows}
    assert got == EXPECTED_SOURCES, (
        "worker typing diverges from batch:\n"
        f"  missing: {EXPECTED_SOURCES - got}\n  extra: {got - EXPECTED_SOURCES}")


@pytest.mark.pipeline
def test_self_register_context_dir(tmp_path):
    """Dropping a context.json into a .context dir self-registers a watch/
    unlisted docpac cell (schema + curated views + presets), idempotently.
    Run in a subprocess with FLEX_HOME=<tmp> so the LIVE registry is untouched."""
    import json, os
    flex_home = tmp_path / "flexhome"
    flex_home.mkdir()
    proj = tmp_path / "myproj"
    ctx = proj / ".context"
    (ctx / "current").mkdir(parents=True)
    (ctx / "context.json").write_text(json.dumps({"schema": {"inherit": "docpac-v1"}}))
    (ctx / "current" / "arch.md").write_text("# Arch\n\nbody\n")

    code = (
        "import sqlite3\n"
        "from pathlib import Path\n"
        "from flex.modules.docpac.compile.worker import discover_self_declared_context\n"
        "from flex.registry import list_cells\n"
        "from flex.retrieve.presets import PresetLoader\n"
        f"new = discover_self_declared_context([{str(proj)!r}])\n"
        "assert new == ['myproj-context'], new\n"
        f"row = [c for c in list_cells() if c.get('corpus_path') and Path(c['corpus_path']).resolve()==Path({str(ctx)!r}).resolve()]\n"
        "assert row, 'no registry row'\n"
        "r = row[0]\n"
        "assert r['cell_type']=='docpac' and r['lifecycle']=='watch' and r.get('unlisted'), r\n"
        "conn = sqlite3.connect(r['path'])\n"
        "views = {x[0] for x in conn.execute('SELECT name FROM _views')}\n"
        "presets = set(PresetLoader(conn, cell_name='myproj-context').list_presets())\n"
        "legacy_count = conn.execute('SELECT COUNT(*) FROM _presets').fetchone()[0]\n"
        "conn.close()\n"
        "assert {'sections','documents'} <= views, views\n"
        "assert 'orient' in presets, presets\n"
        "assert legacy_count > 0, legacy_count\n"
        f"assert discover_self_declared_context([{str(proj)!r}]) == [], 'not idempotent'\n"
        "print('SELFREG_OK')\n"
    )
    env = dict(os.environ, FLEX_HOME=str(flex_home),
               PYTHONPATH=str(Path(__file__).resolve().parents[1]))
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env)
    assert "SELFREG_OK" in r.stdout, f"stdout:\n{r.stdout}\nstderr:\n{r.stderr}"
