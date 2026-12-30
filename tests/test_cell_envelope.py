import sqlite3

import numpy as np
import pytest

from flex import mcp_core
from flex.envelope import (
    ensure_metadata_surface,
    ensure_tree,
    inspect_envelope,
    install_cell_core,
    install_envelope,
    install_retrieval,
    install_source_provenance,
    regenerate_envelope_views,
    validate_cell_core,
    validate_envelope,
)


def _db():
    connection = sqlite3.connect(":memory:")
    install_cell_core(connection)
    install_retrieval(connection)
    install_source_provenance(connection)
    ensure_tree(connection)
    return connection


def test_legacy_sdk_bundle_does_not_eagerly_migrate_provider_metadata():
    db = sqlite3.connect(":memory:")
    install_envelope(db)
    assert db.execute(
        "SELECT name,type FROM sqlite_master WHERE name='_meta'"
    ).fetchone() == ("_meta", "table")
    assert db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='_metadata'"
    ).fetchone() is None


def test_fresh_and_repeated_install_preserve_provider_tables_and_metadata_writes():
    db = _db()
    db.execute("CREATE TABLE provider_truth(id TEXT PRIMARY KEY, value TEXT)")
    db.execute("INSERT INTO provider_truth VALUES ('p1','truth')")
    db.execute("INSERT INTO _metadata VALUES ('cell_type','demo')")

    install_envelope(db)
    db.execute(
        "INSERT INTO _metadata(key,value) VALUES('cell_type','changed') "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
    )
    db.execute("UPDATE _meta SET value='final' WHERE key='cell_type'")
    db.execute("DELETE FROM _meta WHERE key='missing'")

    assert db.execute("SELECT * FROM provider_truth").fetchone() == ("p1", "truth")
    assert db.execute("SELECT value FROM _metadata WHERE key='cell_type'").fetchone() == (
        "final",
    )


def test_legacy_metadata_migrates_to_one_authority_with_read_write_compatibility():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY,value TEXT)")
    db.execute("INSERT INTO _meta VALUES('description','legacy')")

    ensure_metadata_surface(db)

    assert db.execute(
        "SELECT type FROM sqlite_master WHERE name='_metadata'"
    ).fetchone() == ("table",)
    assert db.execute(
        "SELECT type FROM sqlite_master WHERE name='_meta'"
    ).fetchone() == ("view",)
    assert db.execute("SELECT * FROM _metadata").fetchall() == [
        ("description", "legacy")
    ]
    db.execute("INSERT OR REPLACE INTO _meta VALUES('description','compat')")
    db.execute("INSERT INTO _meta VALUES('cell_type','demo')")
    db.execute("UPDATE _meta SET value='index' WHERE key='cell_type'")
    db.execute("DELETE FROM _meta WHERE key='description'")
    assert db.execute("SELECT * FROM _metadata ORDER BY key").fetchall() == [
        ("cell_type", "index")
    ]


def test_legacy_view_regeneration_preserves_metadata_compatibility_alias():
    from flex.views import regenerate_views

    db = _db()
    db.execute("INSERT INTO _metadata VALUES('cell_type','filesystem')")
    regenerate_envelope_views(db)

    regenerate_views(db)

    assert db.execute(
        "SELECT name,type FROM sqlite_master WHERE name='_meta'"
    ).fetchone() == ("_meta", "view")
    assert db.execute("SELECT value FROM _meta WHERE key='cell_type'").fetchone() == (
        "filesystem",
    )
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embed','true')")
    assert db.execute("SELECT value FROM _metadata WHERE key='embed'").fetchone() == (
        "true",
    )


def test_conflicting_dual_metadata_tables_are_refused():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE _metadata(key TEXT PRIMARY KEY,value TEXT);
        CREATE TABLE _meta(key TEXT PRIMARY KEY,value TEXT);
        INSERT INTO _metadata VALUES('state','new');
        INSERT INTO _meta VALUES('state','old');
    """)
    with pytest.raises(ValueError, match="conflicting physical"):
        ensure_metadata_surface(db)


def test_provider_owned_meta_name_is_not_reinterpreted_or_modified():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _meta(provider_id TEXT PRIMARY KEY,state TEXT)")
    db.execute("INSERT INTO _meta VALUES('native','ready')")

    with pytest.raises(ValueError, match="not legacy key/value"):
        ensure_metadata_surface(db)
    with pytest.raises(ValueError, match="non-key/value provider shape"):
        install_envelope(db)

    assert db.execute("SELECT * FROM _meta").fetchall() == [("native", "ready")]
    assert db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='_metadata'"
    ).fetchone() is None


def test_equivalent_dual_metadata_tables_converge_without_duplicate_authority():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE _metadata(key TEXT PRIMARY KEY,value TEXT);
        CREATE TABLE _meta(key TEXT PRIMARY KEY,value TEXT);
        INSERT INTO _metadata VALUES('state','same');
        INSERT INTO _meta VALUES('state','same');
    """)
    ensure_metadata_surface(db)
    assert db.execute(
        "SELECT name,type FROM sqlite_master "
        "WHERE name IN ('_metadata','_meta') ORDER BY name"
    ).fetchall() == [("_meta", "view"), ("_metadata", "table")]


def test_fts_tracks_insert_delete_and_content_only_updates():
    db = _db()
    db.execute("INSERT INTO _raw_sources(source_id,title) VALUES ('s','source')")
    db.execute("INSERT INTO _raw_chunks(id,content) VALUES ('c','alpha')")
    db.execute("INSERT INTO _edges_source VALUES ('c','s')")
    assert db.execute(
        "SELECT content FROM chunks_fts WHERE chunks_fts MATCH 'alpha'"
    ).fetchone() == ("alpha",)

    db.execute("UPDATE _raw_chunks SET embedding=? WHERE id='c'", (b"1234",))
    # The vector generation receipt advances, but FTS does not delete/reinsert
    # content for an embedding-only update.
    assert db.execute(
        "SELECT generation FROM _vector_generations WHERE relation='_raw_chunks'"
    ).fetchone() == (1,)
    assert db.execute(
        "SELECT content FROM chunks_fts WHERE chunks_fts MATCH 'alpha'"
    ).fetchall() == [("alpha",)]

    db.execute("UPDATE _raw_chunks SET content='beta' WHERE id='c'")
    assert db.execute(
        "SELECT content FROM chunks_fts WHERE chunks_fts MATCH 'beta'"
    ).fetchone() == ("beta",)
    assert db.execute(
        "SELECT count(*) FROM chunks_fts WHERE chunks_fts MATCH 'alpha'"
    ).fetchone() == (0,)
    db.execute("DELETE FROM _raw_chunks WHERE id='c'")
    assert db.execute("SELECT count(*) FROM chunks_fts").fetchone() == (0,)


def test_first_envelope_install_backfills_existing_raw_objects():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE _raw_chunks(
          id TEXT PRIMARY KEY,content TEXT NOT NULL,embedding BLOB,
          timestamp INTEGER,created_at INTEGER
        );
        INSERT INTO _raw_chunks(id,content) VALUES ('legacy','existing knowledge');
    """)

    install_envelope(db)

    assert db.execute(
        "SELECT content FROM chunks_fts WHERE chunks_fts MATCH 'existing'"
    ).fetchone() == ("existing knowledge",)


def test_generated_views_keep_one_row_per_object_and_source():
    db = _db()
    db.execute("INSERT INTO _raw_sources(source_id,title) VALUES ('s','source')")
    db.execute("INSERT INTO _raw_chunks(id,content) VALUES ('c','content')")
    db.execute("INSERT INTO _edges_source VALUES ('c','s')")
    regenerate_envelope_views(db)

    assert db.execute("SELECT id,content FROM chunks").fetchone() == (
        "c", "content",
    )
    assert db.execute("SELECT source_id,chunk_count FROM sources").fetchone() == (
        "s", 1,
    )
    assert validate_envelope(db).fts_rows == 1


def test_empty_relational_cell_is_honest_and_tree_is_optional():
    db = sqlite3.connect(":memory:")
    install_cell_core(db)
    install_retrieval(db)
    validate_cell_core(db)
    assert db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='_edges_tree'"
    ).fetchone() is None
    regenerate_envelope_views(db)
    assert db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='_edges_tree'"
    ).fetchone() is None
    state = validate_envelope(db)
    assert state.chunks == 0
    assert state.semantic_ready is True

    ensure_tree(db)
    ensure_tree(db)
    assert "position" in {
        row[1] for row in db.execute("PRAGMA table_info(_edges_tree)")
    }


def test_embedding_contract_distinguishes_storage_and_serving_dimensions():
    db = _db()
    db.execute("INSERT INTO _raw_sources(source_id,title) VALUES ('s','source')")
    vector = np.zeros(768, dtype=np.float32).tobytes()
    db.execute(
        "INSERT INTO _raw_chunks(id,content,embedding) VALUES ('c','semantic',?)",
        (vector,),
    )
    db.execute("INSERT INTO _edges_source VALUES ('c','s')")
    db.executemany("INSERT INTO _metadata(key,value) VALUES (?,?)", (
        ("embedding_model", "nomic-embed-text-v1.5-fp32"),
        ("embedding_dim", "768"),
        ("vec:model", "nomic-v1.5-fp32"),
        ("vec:serve_dim", "256"),
    ))
    state = validate_envelope(db, require_embeddings=True)
    assert inspect_envelope(db) == state
    assert state.embedding_storage_dimension == 768
    assert state.embedding_serve_dimension == 256


def test_embedding_validation_fails_closed_for_missing_or_wrong_vectors():
    db = _db()
    db.execute("INSERT INTO _raw_sources(source_id,title) VALUES ('s','source')")
    db.execute("INSERT INTO _raw_chunks(id,content) VALUES ('c','semantic')")
    db.execute("INSERT INTO _edges_source VALUES ('c','s')")
    with pytest.raises(ValueError, match="semantic retrieval is incomplete"):
        validate_envelope(db, require_embeddings=True)

    db.execute("UPDATE _raw_chunks SET embedding=?", (b"bad",))
    db.executemany("INSERT INTO _metadata(key,value) VALUES (?,?)", (
        ("embedding_model", "nomic-embed-text-v1.5-fp32"),
        ("embedding_dim", "768"),
    ))
    with pytest.raises(ValueError, match="incompatible embeddings"):
        validate_envelope(db, require_embeddings=True)


def test_structural_readiness_is_independent_from_embedding_convergence():
    db = _db()
    db.execute("INSERT INTO _raw_sources(source_id,title) VALUES ('s','source')")
    db.execute("INSERT INTO _raw_chunks(id,content) VALUES ('c','available now')")
    db.execute("INSERT INTO _edges_source VALUES ('c','s')")

    state = validate_envelope(db)

    assert state.structural_ready is True
    assert state.semantic_ready is False
    assert state.embedding_debt == 1
    assert db.execute(
        "SELECT content FROM chunks_fts WHERE chunks_fts MATCH 'available'"
    ).fetchone() == ("available now",)
