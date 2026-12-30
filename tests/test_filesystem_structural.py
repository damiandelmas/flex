from __future__ import annotations

from pathlib import Path

import pytest


def _cell(tmp_path: Path):
    from flex.modules.fs.compile.schema import FILESYSTEM_SCHEMA_DDL
    from flex.sdk import create

    return create(
        "structural", "structural", cell_type="filesystem",
        schema=FILESYSTEM_SCHEMA_DDL, db_path=tmp_path / "structural.db",
    )


def test_structural_profile_indexes_a_multi_root_union_without_collisions(tmp_path):
    from flex.modules.fs.compile.structural import install_recipe, reconcile_structural_cell

    left = tmp_path / "left"
    right = tmp_path / "right"
    left.mkdir()
    right.mkdir()
    (left / "same.txt").write_text("left source")
    (right / "same.txt").write_text("right source")
    db = _cell(tmp_path)

    install_recipe(db, [left, right])
    assert reconcile_structural_cell(db)["indexed"] == 2
    sources = [row[0] for row in db.execute(
        "SELECT source_id FROM _raw_sources ORDER BY source_id"
    )]
    assert len(sources) == 2
    assert all(source.endswith("/same.txt") for source in sources)
    assert db.execute("SELECT value FROM _meta WHERE key='embed'").fetchone()[0] == "false"
    assert db.execute("SELECT value FROM _meta WHERE key='profile'").fetchone()[0] == "filesystem-structural"

    (left / "same.txt").unlink()
    assert reconcile_structural_cell(db)["deleted"] == 1
    assert db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0] == 1
    db.close()


def test_structural_profile_fails_closed_without_a_complete_recipe(tmp_path):
    from flex.modules.fs.compile.structural import StructuralRecipeError, reconcile_structural_cell

    db = _cell(tmp_path)
    with pytest.raises(StructuralRecipeError, match="no selections recipe"):
        reconcile_structural_cell(db)
    db.close()


def test_structural_profile_installs_its_own_query_contract(tmp_path):
    from flex.modules.fs.compile.structural import install_recipe, install_structural_presets

    root = tmp_path / "root"
    root.mkdir()
    db = _cell(tmp_path)
    install_recipe(db, [root])
    install_structural_presets(db)
    description, sql = db.execute(
        "SELECT description,sql FROM _presets WHERE name='orient'"
    ).fetchone()
    assert "structural database" in description.lower()
    assert "filesystem-structural" in sql
    assert "flex:instant" not in sql
    db.close()
