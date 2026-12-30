"""Coding-agent orientation stays faithful without running live audits."""

import hashlib
from pathlib import Path
import sqlite3

from flex.retrieve.presets import parse_preset


ROOT = Path(__file__).resolve().parents[1]
PRESETS = ROOT / "flex" / "modules" / "claude_code" / "stock" / "presets"


def _load(name: str) -> dict:
    return parse_preset((PRESETS / f"{name}.sql").read_text(), name)


def test_orient_keeps_full_docs_and_samples_but_excludes_live_audits():
    orient = _load("orient")
    queries = {item["name"]: item["sql"] for item in orient["queries"]}

    assert "shape" not in queries
    assert "coverage" not in queries
    # Instructions live in skills, not in orient.
    assert "cell_docs" not in queries
    assert {"hubs", "communities", "sample"} <= queries.keys()
    assert "substr(content, 1, 180)" in queries["sample"]


def test_exact_shape_and_coverage_remain_available_explicitly():
    stats = _load("stats")
    coverage = _load("coverage")

    assert [item["name"] for item in stats["queries"]] == ["shape"]
    assert "COUNT(*)" in stats["queries"][0]["sql"]
    assert [item["name"] for item in coverage["queries"]] == ["coverage"]
    assert "COUNT(DISTINCT fi.chunk_id)" in coverage["queries"][0]["sql"]


def test_hubs_read_materialized_graph_without_expanding_sessions_view():
    orient_sql = (PRESETS / "orient.sql").read_text()

    assert "FROM sessions" not in orient_sql
    assert "FROM _enrich_source_graph g" in orient_sql
    assert "JOIN _raw_sources src ON src.source_id = g.source_id" in orient_sql


def test_known_legacy_stock_orient_upgrades_without_overwriting_custom_sql(
    monkeypatch,
):
    from flex.manage import install_presets

    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE _presets(name TEXT PRIMARY KEY,description TEXT,"
        "params TEXT,sql TEXT,source TEXT)"
    )
    legacy = "-- @name: orient\nSELECT 'legacy';"
    current = "-- @name: orient\n-- @description: current\nSELECT 'current';"
    db.execute(
        "INSERT INTO _presets(name,description,params,sql) VALUES('orient','','',?)",
        (legacy,),
    )
    monkeypatch.setattr(
        install_presets, "_expected_presets", lambda _cell_type: {"orient": current},
    )
    monkeypatch.setattr(
        install_presets, "_packaged_variants", lambda _cell_type: {"orient": {current}},
    )
    monkeypatch.setattr(
        install_presets,
        "LEGACY_STOCK_SHA256",
        {"orient": {hashlib.sha256(legacy.encode()).hexdigest()}},
    )

    assert install_presets.ensure_cell_presets(db, "codex") is True
    assert db.execute(
        "SELECT sql FROM _presets WHERE name='orient'"
    ).fetchone()[0] == current

    custom = "-- @name: orient\nSELECT 'mine';"
    db.execute("UPDATE _presets SET sql=? WHERE name='orient'", (custom,))
    db.commit()
    assert install_presets.ensure_cell_presets(db, "codex") is False
    assert db.execute(
        "SELECT sql FROM _presets WHERE name='orient'"
    ).fetchone()[0] == custom
