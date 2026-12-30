import sqlite3

import pytest

from flex.relationships import (
    install_relationships,
    relationship_id,
    validate_relationships,
)


def test_relationship_profile_is_small_idempotent_and_lossless():
    db = sqlite3.connect(":memory:")
    install_relationships(db)
    install_relationships(db)
    edge_id = relationship_id("demo", "occurrence-1")
    db.execute(
        "INSERT INTO _edges_relationships VALUES (?,?,?,?,?,?,?)",
        (edge_id, "source-cell", "source-object", "contains",
         "target-cell", "target-object", 2),
    )
    validate_relationships(db)
    assert db.execute(
        "SELECT * FROM _edges_relationships"
    ).fetchone() == (
        edge_id, "source-cell", "source-object", "contains",
        "target-cell", "target-object", 2,
    )


def test_relationship_profile_preserves_occurrence_multiplicity():
    db = sqlite3.connect(":memory:")
    install_relationships(db)
    endpoints = (
        "source-cell", "source-object", "references",
        "target-cell", "target-object", None,
    )
    db.execute(
        "INSERT INTO _edges_relationships VALUES (?,?,?,?,?,?,?)",
        (relationship_id("one", "occurrence"), *endpoints),
    )
    db.execute(
        "INSERT INTO _edges_relationships VALUES (?,?,?,?,?,?,?)",
        (relationship_id("two", "occurrence"), *endpoints),
    )
    assert db.execute(
        "SELECT count(*) FROM _edges_relationships"
    ).fetchone() == (2,)


@pytest.mark.parametrize("column,value", [
    ("source_cell_id", ""),
    ("source_object_id", ""),
    ("relation", ""),
    ("target_cell_id", ""),
    ("target_object_id", ""),
    ("ordinal", -1),
])
def test_relationship_profile_rejects_invalid_mechanical_rows(column, value):
    db = sqlite3.connect(":memory:")
    install_relationships(db)
    row = {
        "edge_id": relationship_id("demo", column),
        "source_cell_id": "source-cell",
        "source_object_id": "source-object",
        "relation": "relates",
        "target_cell_id": "target-cell",
        "target_object_id": "target-object",
        "ordinal": 0,
    }
    row[column] = value
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO _edges_relationships VALUES (?,?,?,?,?,?,?)",
            tuple(row.values()),
        )
