import sqlite3

import pytest

from flex.core import validate_tree_projection
from flex.sdk import create, link
from flex.views import regenerate_views


def _tree_db():
    db = sqlite3.connect(":memory:")
    db.execute("""
        CREATE TABLE _edges_tree (
            id TEXT NOT NULL,
            parent_id TEXT,
            branch_at TEXT,
            relation TEXT NOT NULL,
            depth INTEGER,
            position INTEGER
        )
    """)
    return db


def test_sdk_tree_is_ordered_and_alias_based_across_edge_relations(tmp_path):
    db = create("tree-test", "tree test", db_path=tmp_path / "tree.db")
    link(db, "file", "repository", relation="contains", depth=1, position=0)
    link(db, "symbol", "file", relation="defines", depth=2, position=0)
    link(db, "domain", "repository", relation="contains", depth=1, position=1)
    link(db, "symbol-alias", "domain", relation="member", depth=2, position=0)

    validate_tree_projection(
        db, known_nodes={"repository", "file", "symbol", "domain", "symbol-alias"},
        validate_depth=True, validate_order=True,
    )
    assert [tuple(row) for row in db.execute(
        "SELECT id,parent_id,relation,position FROM _edges_tree ORDER BY depth,position,id"
    )] == [
        ("file", "repository", "contains", 0),
        ("domain", "repository", "contains", 1),
        ("symbol", "file", "defines", 0),
        ("symbol-alias", "domain", "member", 0),
    ]
    with pytest.raises(ValueError, match="already has a structural edge"):
        link(db, "symbol", "domain", relation="member")


def test_position_is_additive_for_legacy_cells():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY,content TEXT);
        CREATE TABLE _raw_sources(source_id TEXT PRIMARY KEY,title TEXT);
        CREATE TABLE _edges_source(chunk_id TEXT PRIMARY KEY,source_id TEXT);
        CREATE TABLE _edges_tree(
          id TEXT,parent_id TEXT,branch_at TEXT,relation TEXT,depth INTEGER,
          PRIMARY KEY(id,parent_id)
        );
    """)
    regenerate_views(db)
    columns = [row[1] for row in db.execute("PRAGMA table_info(_edges_tree)")]
    assert columns[-1] == "position"
    assert db.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'idx_tree_parent_order'"
    ).fetchone() is None


@pytest.mark.parametrize(
    "rows,match",
    [
        ([
            ("root", None, "tree", 0, 0),
            ("child", "missing", "tree", 1, 0),
        ], "missing parent"),
        ([
            ("a", "b", "tree", 1, 0),
            ("b", "a", "tree", 2, 0),
        ], "cycle"),
        ([
            ("root", None, "tree", 0, 0),
            ("child", "root", "tree", 4, 0),
        ], "invalid depth"),
        ([
            ("root", None, "tree", 0, 0),
            ("a", "root", "tree", 1, 0),
            ("b", "root", "tree", 1, 0),
        ], "duplicate sibling position"),
        ([
            ("root", None, "tree", 0, 0),
            ("root", None, "tree", 0, 1),
        ], "duplicate occurrence"),
    ],
)
def test_tree_validator_rejects_invalid_projection(rows, match):
    db = _tree_db()
    db.executemany(
        "INSERT INTO _edges_tree(id,parent_id,relation,depth,position) VALUES (?,?,?,?,?)",
        rows,
    )
    with pytest.raises(ValueError, match=match):
        validate_tree_projection(
            db, relations={"tree"},
            known_nodes={value for row in rows for value in row[:2] if value != "missing"},
            validate_depth=True, validate_order=True,
        )


def test_tree_validator_rejects_same_occurrence_across_relations():
    db = _tree_db()
    db.executemany(
        "INSERT INTO _edges_tree(id,parent_id,relation,depth,position) VALUES (?,?,?,?,?)",
        (
            ("root", None, "source", 0, 0),
            ("same", "root", "source", 1, 0),
            ("root", None, "workflow", 0, 0),
            ("same", "root", "workflow", 1, 0),
        ),
    )
    with pytest.raises(ValueError, match="duplicate occurrence same"):
        validate_tree_projection(db)


def test_legacy_projection_can_declare_implicit_provider_root():
    db = _tree_db()
    db.execute(
        "INSERT INTO _edges_tree(id,parent_id,relation,depth,position) "
        "VALUES ('child','provider-root','subsection',0,NULL)"
    )
    validate_tree_projection(db, relations={"subsection"})
    validate_tree_projection(db, known_nodes={"provider-root", "child"})
