from pathlib import Path
import sqlite3

import pytest

from flex import meta


def _cell(path: Path, label: str, *, fts: str | None = None) -> Path:
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE items (label TEXT)")
    db.execute("INSERT INTO items VALUES (?)", (label,))
    if fts is not None:
        db.execute("CREATE VIRTUAL TABLE chunks_fts USING fts5(content)")
        db.execute("INSERT INTO chunks_fts VALUES (?)", (fts,))
    db.commit()
    db.close()
    return path


def _registry(monkeypatch, cells: dict[str, tuple[Path | None, dict]]) -> None:
    monkeypatch.setattr(
        meta.registry,
        "get_cell_metadata",
        lambda name: cells.get(name, (None, None))[1],
    )
    monkeypatch.setattr(
        meta.registry,
        "resolve_cell",
        lambda name: cells.get(name, (None, None))[0],
    )


def _main() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    return db


def _retrieval_cell(path: Path, rows: tuple[tuple[str, str], ...]) -> Path:
    db = sqlite3.connect(path)
    db.executescript(
        """
        CREATE TABLE _raw_sources(source_id TEXT PRIMARY KEY,title TEXT);
        CREATE TABLE _raw_chunks(
          id TEXT PRIMARY KEY,content TEXT,embedding BLOB,timestamp INTEGER
        );
        CREATE VIRTUAL TABLE chunks_fts USING fts5(
          content,content='_raw_chunks',content_rowid='rowid'
        );
        """
    )
    for id_, content in rows:
        db.execute("INSERT INTO _raw_chunks(id,content) VALUES(?,?)", (id_, content))
    db.execute("INSERT INTO chunks_fts(chunks_fts) VALUES('rebuild')")
    db.commit()
    db.close()
    return path


def _aliases(db: sqlite3.Connection) -> set[str]:
    return {row[1] for row in db.execute("PRAGMA database_list")}


def test_attaches_one_registered_cell_readonly(monkeypatch, tmp_path):
    cell = _cell(tmp_path / "one.db", "one")
    _registry(monkeypatch, {"one": (cell, {"active": 1})})
    db = _main()

    remaining, error = meta.attach_registered_cells(
        db, "ATTACH 'one' AS one; SELECT label FROM one.items"
    )

    assert error is None
    assert remaining == "SELECT label FROM one.items"
    assert db.execute(remaining).fetchone()[0] == "one"
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        db.execute("INSERT INTO one.items VALUES ('mutated')")


def test_attaches_multiple_cells_and_qualified_fts(monkeypatch, tmp_path):
    one = _cell(tmp_path / "one.db", "one", fts="alpha needle")
    two = _cell(tmp_path / "two.db", "two")
    _registry(monkeypatch, {
        "one": (one, {"active": 1}),
        "two": (two, {"active": 1}),
    })
    db = _main()

    remaining, error = meta.attach_registered_cells(
        db,
        "ATTACH DATABASE 'one' AS first; "
        "ATTACH 'two' AS second; "
        "SELECT first.items.label, second.items.label "
        "FROM first.items CROSS JOIN second.items",
    )

    assert error is None
    assert tuple(db.execute(remaining).fetchone()) == ("one", "two")
    assert db.execute(
        "SELECT content FROM first.chunks_fts "
        "WHERE chunks_fts MATCH 'needle'"
    ).fetchone()[0] == "alpha needle"


def test_world_id_namespace_and_byte_framing_are_stable():
    assert meta.flex_world_id(
        "11111111-1111-4111-8111-111111111111",
        "docs/example.md",
    ) == "f5abdbe6-2ede-5554-b72c-e3d918847dec"


def test_attachment_exposes_structural_generation_with_embedding_debt(
    monkeypatch, tmp_path,
):
    from flex.envelope import install_envelope

    cell = tmp_path / "pending.db"
    with sqlite3.connect(cell) as source:
        install_envelope(source)
        source.execute(
            "INSERT INTO _raw_sources(source_id,title) VALUES ('s','source')"
        )
        source.execute(
            "INSERT INTO _raw_chunks(id,content) VALUES ('c','queryable before vectors')"
        )
        source.execute("INSERT INTO _edges_source VALUES ('c','s')")
        source.commit()
    _registry(monkeypatch, {"pending": (cell, {"active": 1})})
    db = _main()

    remaining, error = meta.attach_registered_cells(
        db,
        "ATTACH 'pending' AS pending; "
        "SELECT content,embedding FROM pending._raw_chunks",
    )

    assert error is None
    assert tuple(db.execute(remaining).fetchone()) == (
        "queryable before vectors", None,
    )
    assert tuple(db.execute(
        "SELECT content FROM pending.chunks_fts "
        "WHERE chunks_fts MATCH 'queryable'"
    ).fetchone()) == ("queryable before vectors",)


def test_active_unlisted_cell_is_addressable_by_exact_name(monkeypatch, tmp_path):
    hidden = _cell(tmp_path / "hidden.db", "hidden")
    _registry(monkeypatch, {
        "hidden": (hidden, {"active": 1, "unlisted": 1}),
    })
    db = _main()

    remaining, error = meta.attach_registered_cells(
        db, "ATTACH 'hidden' AS hidden; SELECT * FROM hidden.items"
    )

    assert error is None
    assert db.execute(remaining).fetchone()[0] == "hidden"


def test_explicit_server_restriction_is_preserved(monkeypatch, tmp_path):
    allowed = _cell(tmp_path / "allowed.db", "allowed")
    hidden = _cell(tmp_path / "hidden.db", "hidden")
    _registry(monkeypatch, {
        "allowed": (allowed, {"active": 1}),
        "hidden": (hidden, {"active": 1, "unlisted": 1}),
    })
    db = _main()

    _, error = meta.attach_registered_cells(
        db,
        "ATTACH 'hidden' AS hidden; SELECT 1",
        explicit_cells={"allowed"},
        available_cells={"allowed"},
    )

    assert error == "Database not allowed by --database: 'hidden'. Allowed: ['allowed']"
    assert _aliases(db) == {"main"}


@pytest.mark.parametrize(
    ("cell_name", "path", "metadata", "error_text"),
    [
        ("unknown", None, None, "Unknown or inactive database"),
        ("inactive", Path("unused"), {"active": 0}, "Unknown or inactive database"),
        ("unresolved", None, {"active": 1}, "Unknown database"),
    ],
)
def test_unknown_inactive_and_unresolved_cells_are_rejected(
    monkeypatch, cell_name, path, metadata, error_text
):
    _registry(monkeypatch, {cell_name: (path, metadata)})
    db = _main()

    _, error = meta.attach_registered_cells(
        db, f"ATTACH '{cell_name}' AS target; SELECT 1"
    )

    assert error_text in error
    assert _aliases(db) == {"main"}


def test_missing_cell_path_is_rejected(monkeypatch, tmp_path):
    missing = tmp_path / "missing.db"
    _registry(monkeypatch, {"missing": (missing, {"active": 1})})
    db = _main()

    _, error = meta.attach_registered_cells(
        db, "ATTACH 'missing' AS missing; SELECT 1"
    )

    assert error == f"Database path not found on disk: {missing}"
    assert _aliases(db) == {"main"}


def test_filesystem_path_is_not_an_attachment_authority(monkeypatch, tmp_path):
    cell = _cell(tmp_path / "real.db", "real")
    _registry(monkeypatch, {"real": (cell, {"active": 1})})
    db = _main()

    _, error = meta.attach_registered_cells(
        db, f"ATTACH '{cell}' AS escaped; SELECT 1"
    )

    assert "Unknown or inactive database" in error
    assert _aliases(db) == {"main"}


@pytest.mark.parametrize("alias", ["main", "MAIN", "temp", "TEMP"])
def test_reserved_aliases_are_rejected_case_insensitively(
    monkeypatch, tmp_path, alias
):
    cell = _cell(tmp_path / "one.db", "one")
    _registry(monkeypatch, {"one": (cell, {"active": 1})})
    db = _main()

    _, error = meta.attach_registered_cells(
        db, f"ATTACH 'one' AS {alias}; SELECT 1"
    )

    assert error == f"Duplicate or reserved ATTACH alias: '{alias}'"
    assert _aliases(db) == {"main"}


def test_duplicate_aliases_are_rejected_case_insensitively(monkeypatch, tmp_path):
    one = _cell(tmp_path / "one.db", "one")
    two = _cell(tmp_path / "two.db", "two")
    _registry(monkeypatch, {
        "one": (one, {"active": 1}),
        "two": (two, {"active": 1}),
    })
    db = _main()

    _, error = meta.attach_registered_cells(
        db,
        "ATTACH 'one' AS Shared; ATTACH 'two' AS shared; SELECT 1",
    )

    assert error == "Duplicate or reserved ATTACH alias: 'shared'"
    assert _aliases(db) == {"main"}


@pytest.mark.parametrize(
    "sql",
    [
        "ATTACH 'one' AS 1bad; SELECT 1",
        "ATTACH 'one' AS bad-alias; SELECT 1",
        "ATTACH one AS target; SELECT 1",
        "ATTACH 'one' target; SELECT 1",
    ],
)
def test_malformed_leading_attach_is_rejected_before_composition(
    monkeypatch, tmp_path, sql
):
    cell = _cell(tmp_path / "one.db", "one")
    _registry(monkeypatch, {"one": (cell, {"active": 1})})
    db = _main()

    remaining, error = meta.attach_registered_cells(db, sql)

    assert remaining == sql
    assert error.startswith("Invalid ATTACH prelude:")
    assert _aliases(db) == {"main"}


def test_statement_after_attach_is_not_limited_to_a_keyword_list(
    monkeypatch, tmp_path
):
    """What follows the alias is the executor's to read, not the prelude's."""
    cell = _cell(tmp_path / "one.db", "one")
    _registry(monkeypatch, {"one": (cell, {"active": 1})})
    db = _main()

    remaining, error = meta.attach_registered_cells(
        db, "ATTACH 'one' AS target VALUES (1), (2)"
    )

    assert error is None
    assert remaining == "VALUES (1), (2)"
    assert "target" in _aliases(db)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 'ATTACH ''one'' AS injected' AS content",
        "-- ATTACH 'one' AS injected\nSELECT 1",
        "/* ATTACH 'one' AS injected */ SELECT 1",
    ],
)
def test_attach_text_in_strings_and_comments_is_untouched(monkeypatch, sql):
    _registry(monkeypatch, {})
    db = _main()

    remaining, error = meta.attach_registered_cells(db, sql)

    assert error is None
    assert remaining == sql
    assert _aliases(db) == {"main"}


def test_validation_failure_leaves_no_partial_attachment(monkeypatch, tmp_path):
    one = _cell(tmp_path / "one.db", "one")
    _registry(monkeypatch, {"one": (one, {"active": 1})})
    db = _main()

    _, error = meta.attach_registered_cells(
        db,
        "ATTACH 'one' AS one; ATTACH 'missing' AS missing; SELECT 1",
    )

    assert "Unknown or inactive database" in error
    assert _aliases(db) == {"main"}


def test_sqlite_attach_failure_rolls_back_prior_attachments(monkeypatch, tmp_path):
    one = _cell(tmp_path / "one.db", "one")
    broken = tmp_path / "broken.db"
    broken.write_text("not a sqlite database")
    _registry(monkeypatch, {
        "one": (one, {"active": 1}),
        "broken": (broken, {"active": 1}),
    })
    db = _main()

    _, error = meta.attach_registered_cells(
        db,
        "ATTACH 'one' AS one; ATTACH 'broken' AS broken; SELECT 1",
    )

    assert error.startswith("ATTACH failed for 'broken':")
    assert _aliases(db) == {"main"}


def test_composition_is_connection_scoped(monkeypatch, tmp_path):
    one = _cell(tmp_path / "one.db", "one")
    primary = tmp_path / "primary.db"
    sqlite3.connect(primary).close()
    _registry(monkeypatch, {"one": (one, {"active": 1})})

    first = sqlite3.connect(primary)
    _, error = meta.attach_registered_cells(
        first, "ATTACH 'one' AS one; SELECT 1"
    )
    assert error is None
    assert "one" in _aliases(first)
    first.close()

    second = sqlite3.connect(primary)
    assert _aliases(second) == {"main"}
    second.close()


