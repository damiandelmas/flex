from pathlib import Path
import sqlite3

import numpy as np
import pytest

from flex import registry
from flex.compile.projection import (
    ProjectionError,
    ProjectionSpec,
    compile_projection,
    converge_projection_embeddings,
    derived_object_id,
)
from flex.retrieve.presets import PresetLoader

from tests.through_flexsql import run_preset


def _fixture_embed(db):
    vector = np.arange(768, dtype=np.float32).tobytes()
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE embedding IS NULL", (vector,))
    db.executemany(
        "INSERT INTO _metadata(key,value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (
            ("vec:model", "nomic-v1.5-fp32"),
            ("vec:serve_dim", "256"),
            ("embedding_model", "nomic-embed-text-v1.5-fp32"),
            ("embedding_dim", "768"),
        ),
    )
    db.commit()
    return db.execute("SELECT count(*) FROM _raw_chunks").fetchone()[0]


def _candidate(path: Path):
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE provider_items(
          object_key TEXT PRIMARY KEY, content TEXT, kind TEXT,
          parent_key TEXT, position INTEGER
        );
        INSERT INTO provider_items VALUES
          ('root','Root navigation card','root',NULL,0),
          ('one','First navigation card','leaf','root',0),
          ('two','Second navigation card','leaf','root',1);
    """)
    db.commit()
    db.close()


def _spec(**overrides):
    values = dict(
        projection_id="demo-index",
        source_cell_id="demo-cell",
        objects_sql=(
            "SELECT object_key,content,kind object_kind,position source_order "
            "FROM provider_items ORDER BY position,object_key"
        ),
        references_sql=(
            "SELECT object_key,'source-cell' target_cell_id,"
            "'native-'||object_key target_object_id,'document' target_object_type,"
            "'summarizes' relation,position source_order,NULL evidence_basis,"
            "'source://' || object_key target_locator FROM provider_items "
            "WHERE kind='leaf'"
        ),
        tree_sql=(
            "SELECT object_key child_key,parent_key,'summary' relation,position "
            "FROM provider_items WHERE parent_key IS NOT NULL"
        ),
        source_signature="source-v1",
        reference_resolver=lambda _db, row: row["target_object_id"] != "native-two",
    )
    values.update(overrides)
    return ProjectionSpec(**values)


def test_compiles_objects_references_tree_fts_vectors_and_receipt(tmp_path, monkeypatch):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])

    receipt = compile_projection(candidate, _spec(), embedding_runner=_fixture_embed)

    assert receipt.object_count == 3
    assert receipt.reference_count == 2
    assert receipt.unresolved_reference_count == 1
    assert receipt.tree_edge_count == 2
    assert receipt.fts_count == receipt.embedded_count == 3
    assert receipt.semantic_ready is True
    assert receipt.embedding_debt == 0
    assert receipt.embedding_error is None
    assert receipt.embedding_storage_dimension == 768
    assert receipt.embedding_serve_dimension == 256
    with sqlite3.connect(candidate) as db:
        assert db.execute("SELECT count(*) FROM provider_items").fetchone() == (3,)
        assert db.execute(
            "SELECT count(*) FROM sqlite_master "
            "WHERE name IN ('_raw_sources','_edges_source')"
        ).fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM chunks").fetchone() == (3,)
        assert db.execute(
            "SELECT content FROM chunks_fts WHERE chunks_fts MATCH 'First'"
        ).fetchone() == ("First navigation card",)
        assert {row[0] for row in db.execute(
            "SELECT resolution_state FROM _edges_reference"
        )} == {"resolved", "unresolved"}
        assert db.execute(
            "SELECT type FROM sqlite_master WHERE name='_edges_relationships'"
        ).fetchone() == ("table",)
        assert db.execute(
            "SELECT type FROM sqlite_master WHERE name='_edges_tree'"
        ).fetchone() == ("view",)
        assert db.execute(
            "SELECT type FROM sqlite_master WHERE name='_edges_reference'"
        ).fetchone() == ("view",)
        assert db.execute(
            "SELECT count(*) FROM _edges_relationships"
        ).fetchone() == (4,)
        with pytest.raises(sqlite3.OperationalError, match="view"):
            db.execute(
                "INSERT INTO _edges_tree(id,parent_id,relation,depth,position) "
                "VALUES ('x','y','summary',1,0)"
            )
        with pytest.raises(sqlite3.OperationalError, match="view"):
            db.execute(
                "DELETE FROM _edges_reference WHERE source_chunk_id='x'"
            )


def test_identity_survives_content_change_and_stale_objects_disappear(tmp_path, monkeypatch):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    first = compile_projection(candidate, _spec(), embedding_runner=_fixture_embed)
    one_id = derived_object_id("demo-index", "one")
    with sqlite3.connect(candidate) as db:
        db.execute("UPDATE provider_items SET content='Changed card' WHERE object_key='one'")
        db.execute("DELETE FROM provider_items WHERE object_key='two'")
    second = compile_projection(
        candidate, _spec(source_signature="source-v2"), embedding_runner=_fixture_embed
    )

    assert first.content_signature != second.content_signature
    with sqlite3.connect(candidate) as db:
        assert db.execute(
            "SELECT content FROM _raw_chunks WHERE id=?", (one_id,)
        ).fetchone() == ("Changed card",)
        assert db.execute(
            "SELECT count(*) FROM _types_projection WHERE object_key='two'"
        ).fetchone() == (0,)
        assert db.execute(
            "SELECT count(*) FROM sqlite_master "
            "WHERE name IN ('_raw_sources','_edges_source')"
        ).fetchone() == (0,)


def test_unchanged_projection_objects_reuse_vectors_and_only_changes_reembed(
    tmp_path, monkeypatch,
):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    embedded_batches = []

    def recording_embed(db):
        embedded_batches.append(db.execute(
            "SELECT count(*) FROM _raw_chunks WHERE embedding IS NULL"
        ).fetchone()[0])
        return _fixture_embed(db)

    compile_projection(candidate, _spec(), embedding_runner=recording_embed)
    compile_projection(candidate, _spec(), embedding_runner=recording_embed)
    with sqlite3.connect(candidate) as db:
        db.execute(
            "UPDATE provider_items SET content='Changed card' WHERE object_key='one'"
        )
    compile_projection(candidate, _spec(), embedding_runner=recording_embed)

    assert embedded_batches == [3, 1]


def test_projection_reembeds_when_vector_space_metadata_is_missing(
    tmp_path, monkeypatch,
):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    embedded_batches = []

    def recording_embed(db):
        embedded_batches.append(db.execute(
            "SELECT count(*) FROM _raw_chunks WHERE embedding IS NULL"
        ).fetchone()[0])
        return _fixture_embed(db)

    compile_projection(candidate, _spec(), embedding_runner=recording_embed)
    with sqlite3.connect(candidate) as db:
        db.execute(
            "DELETE FROM _metadata WHERE key IN "
            "('vec:model','vec:serve_dim','embedding_model','embedding_dim')"
        )
        db.commit()

    receipt = compile_projection(
        candidate, _spec(source_signature="source-v2"),
        embedding_runner=recording_embed,
    )

    assert embedded_batches == [3, 3]
    assert receipt.semantic_ready is True
    assert receipt.embedding_storage_dimension == 768


def test_projection_scoped_replacement_preserves_unrelated_envelope_rows(tmp_path, monkeypatch):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    compile_projection(candidate, _spec(), embedding_runner=_fixture_embed)
    with sqlite3.connect(candidate) as db:
        db.execute("INSERT INTO _raw_chunks(id,content) VALUES ('other-c','Other knowledge')")
    compile_projection(candidate, _spec(), embedding_runner=_fixture_embed)
    with sqlite3.connect(candidate) as db:
        assert db.execute(
            "SELECT content FROM _raw_chunks WHERE id='other-c'"
        ).fetchone() == ("Other knowledge",)
        assert db.execute("SELECT count(*) FROM chunks").fetchone() == (4,)


def test_multiple_references_do_not_multiply_chunks_view(tmp_path, monkeypatch):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    refs = (
        "SELECT 'one' object_key,'source-cell' target_cell_id,'a' target_object_id,"
        "'document' target_object_type,'summarizes' relation,0 source_order,NULL evidence_basis,NULL target_locator "
        "UNION ALL SELECT 'one','source-cell','b','document','depends_on',1,NULL,NULL"
    )
    compile_projection(
        candidate,
        _spec(references_sql=refs, reference_resolver=lambda *_: True),
        embedding_runner=_fixture_embed,
    )
    with sqlite3.connect(candidate) as db:
        assert db.execute("SELECT count(*) FROM _edges_reference").fetchone() == (2,)
        assert db.execute("SELECT count(*) FROM chunks").fetchone() == (3,)


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"objects_sql": "SELECT 'x' object_key"}, "missing column"),
        ({"objects_sql": "SELECT 'x' object_key,'body' content,'kind' object_kind UNION ALL SELECT 'x','other','kind'"}, "duplicate object_key"),
        ({"tree_sql": "SELECT 'one' child_key,'two' parent_key,'summary' relation,0 position UNION ALL SELECT 'two','one','summary',0"}, "cycle"),
    ],
)
def test_structural_failures_happen_before_embedding_and_preserve_prior_projection(
    tmp_path, monkeypatch, override, message
):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    compile_projection(candidate, _spec(), embedding_runner=_fixture_embed)
    before = candidate.read_bytes()
    calls = []
    with pytest.raises(ProjectionError, match=message):
        compile_projection(
            candidate, _spec(**override),
            embedding_runner=lambda db: calls.append(db) or 0,
        )
    assert calls == []
    assert candidate.read_bytes() == before


def test_embedding_failure_preserves_structural_projection_for_later_convergence(
    tmp_path, monkeypatch,
):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])

    receipt = compile_projection(
        candidate, _spec(),
        embedding_runner=lambda _db: (_ for _ in ()).throw(RuntimeError("down")),
    )

    assert receipt.object_count == receipt.fts_count == 3
    assert receipt.embedded_count == 0
    assert receipt.semantic_ready is False
    assert receipt.embedding_debt == 3
    assert receipt.embedding_error == "down"
    with sqlite3.connect(candidate) as db:
        assert db.execute(
            "SELECT content FROM chunks_fts WHERE chunks_fts MATCH 'navigation'"
        ).fetchall()
        assert db.execute(
            "SELECT value FROM _metadata WHERE key='meta:semantic_status'"
        ).fetchone() == ("pending",)

    state = converge_projection_embeddings(
        candidate, embedding_runner=_fixture_embed,
    )
    assert state.semantic_ready is True
    assert state.embedding_debt == 0
    with sqlite3.connect(candidate) as db:
        assert db.execute(
            "SELECT value FROM _metadata WHERE key='meta:semantic_status'"
        ).fetchone() == ("ready",)
        assert db.execute(
            "SELECT value FROM _metadata WHERE key='meta:semantic_error'"
        ).fetchone() is None


def test_provider_validation_still_fails_structural_compilation(tmp_path, monkeypatch):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    with pytest.raises(ProjectionError, match="provider validation failed"):
        compile_projection(
            candidate,
            _spec(provider_validate=lambda _db: (_ for _ in ()).throw(ValueError("bad"))),
            embedding_runner=_fixture_embed,
        )


def test_registered_live_candidate_path_is_refused(tmp_path, monkeypatch):
    candidate = tmp_path / "live.db"
    _candidate(candidate)
    monkeypatch.setattr(
        registry, "list_cells",
        lambda: [{"name": "live", "path": str(candidate), "active": 1}],
    )
    with pytest.raises(ProjectionError, match="already registered"):
        compile_projection(candidate, _spec(), embedding_runner=_fixture_embed)


def test_attached_registered_cell_can_feed_projection(tmp_path, monkeypatch):
    source = tmp_path / "source.db"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE native(id TEXT PRIMARY KEY, body TEXT)")
        db.execute("INSERT INTO native VALUES ('remote','Remote card')")
        db.executescript("""
            CREATE TABLE _raw_chunks(id TEXT PRIMARY KEY, content TEXT);
            CREATE TRIGGER raw_chunks_ai AFTER INSERT ON _raw_chunks BEGIN
              SELECT 1;
            END;
            CREATE VIEW chunks AS SELECT * FROM _raw_chunks;
        """)
    candidate = tmp_path / "candidate.db"
    monkeypatch.setattr(
        registry, "list_cells", lambda: []
    )
    monkeypatch.setattr(
        registry, "get_cell_metadata",
        lambda name: {"active": 1} if name == "source" else None,
    )
    monkeypatch.setattr(
        registry, "resolve_cell", lambda name: source if name == "source" else None,
    )
    receipt = compile_projection(
        candidate,
        ProjectionSpec(
            projection_id="remote",
            attachments=(("source", "src"),),
            objects_sql=(
                "SELECT id object_key,body content,'remote' object_kind FROM src.native"
            ),
            source_signature="remote-v1",
        ),
        embedding_runner=_fixture_embed,
    )
    assert receipt.object_count == 1
    with sqlite3.connect(candidate) as db:
        assert db.execute(
            "SELECT type FROM sqlite_master WHERE name='_metadata'"
        ).fetchone() == ("table",)
        assert db.execute(
            "SELECT type FROM sqlite_master WHERE name='_meta'"
        ).fetchone() == ("view",)
        assert db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='_edges_tree'"
        ).fetchone() is None
        assert db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='_raw_sources'"
        ).fetchone() is None


def test_provider_views_are_installed_before_provider_validation(tmp_path, monkeypatch):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    views = tmp_path / "views"
    views.mkdir()
    (views / "cards.sql").write_text(
        "-- @name: cards\n"
        "-- @description: Provider card projection.\n"
        "CREATE VIEW cards AS "
        "SELECT c.id,p.object_key,c.content FROM _raw_chunks c "
        "JOIN _types_projection p ON p.chunk_id=c.id "
        "WHERE p.projection_id='demo-index';\n"
    )

    compile_projection(
        candidate,
        _spec(
            view_directories=(views,),
            provider_validate=lambda db: (
                None if db.execute("SELECT count(*) FROM cards").fetchone()[0] == 3
                else (_ for _ in ()).throw(RuntimeError("bad provider cardinality"))
            ),
        ),
        embedding_runner=_fixture_embed,
    )

    with sqlite3.connect(candidate) as db:
        assert db.execute("SELECT count(*) FROM cards").fetchone() == (3,)
        assert db.execute(
            "SELECT count(*) FROM _views WHERE name='cards'"
        ).fetchone() == (1,)
        assert db.execute(
            "SELECT count(*) FROM sqlite_master WHERE name='_ops'"
        ).fetchone() == (0,)


def test_projection_compiles_query_programs_into_the_cell(tmp_path, monkeypatch):
    candidate = tmp_path / "candidate.db"
    _candidate(candidate)
    monkeypatch.setattr(registry, "list_cells", lambda: [])
    presets = tmp_path / "presets"
    presets.mkdir()
    source = presets / "card-source.sql"
    source.write_text(
        "-- @name: card-source\n"
        "-- @description: Prove projection preset source authority.\n\n"
        "SELECT 'file' AS source\n",
        encoding="utf-8",
    )

    compile_projection(
        candidate,
        _spec(preset_directories=(presets,)),
        embedding_runner=_fixture_embed,
    )

    with sqlite3.connect(candidate) as db:
        db.row_factory = sqlite3.Row
        assert db.execute("SELECT count(*) FROM _presets").fetchone()[0] == 1
        loader = PresetLoader(db)
        assert run_preset(db, "card-source") == [{"source": "file"}]
