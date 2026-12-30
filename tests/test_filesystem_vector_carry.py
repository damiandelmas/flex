"""A chunk's vector survives re-extraction while its file and text are unchanged."""
from pathlib import Path

import numpy as np
import pytest

from flex.modules.fs.compile.extract import extract_file
from flex.modules.fs.compile.index import PublicationConflict, apply_result, index_file
from flex.modules.fs.compile.walker import entry_for_path

LONG = "Useful prose about filesystem compilation and retrieval. " * 20


class Counter:
    def __init__(self):
        self.texts = []

    def __call__(self, texts, batch_size=64):
        self.texts.extend(texts)
        rows = []
        for text in texts:
            seed = float((sum(text.encode()) % 97) + 1)
            vec = np.array([seed, 2.0, 3.0, 4.0], dtype=np.float32)
            rows.append(vec / np.linalg.norm(vec))
        return np.vstack(rows)


def _cell(tmp_path, dim="4"):
    from flex.sdk import create
    from flex.modules.fs.compile.schema import FILESYSTEM_SCHEMA_DDL
    db = create("carry_test", "carry test", cell_type="filesystem",
                schema=FILESYSTEM_SCHEMA_DDL, db_path=tmp_path / "cell.db")
    db.execute("INSERT OR REPLACE INTO _meta VALUES('embed','true')")
    db.execute("INSERT OR REPLACE INTO _meta VALUES('vec:model','nomic-v1.5-fp32')")
    if dim is not None:
        db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_dim', ?)", (dim,))
    db.commit()
    return db


def _doc(root, text):
    root.mkdir(exist_ok=True)
    path = root / "doc.md"
    path.write_text(text)
    return path


def _three_sections(extra=""):
    return ("# Doc\n\n" + extra + "## One\n\n" + LONG + "one\n\n## Two\n\n" + LONG
            + "two\n\n## Three\n\n" + LONG + "three\n")


def _vectors(db):
    return dict(db.execute(
        "SELECT t.content_hash, c.embedding FROM _raw_chunks c "
        "JOIN _types_filesystem t ON t.chunk_id = c.id"))


def _force_rewrite(db):
    db.execute("UPDATE _filesystem_source_state SET profile_version = 1")
    db.commit()


def _setup(tmp_path, text=None, dim="4"):
    db = _cell(tmp_path, dim)
    root = tmp_path / "root"
    path = _doc(root, text or _three_sections())
    first = Counter()
    index_file(db, entry_for_path(root, path), embed_fn=first)
    return db, root, path, first


def test_unchanged_reextraction_embeds_nothing(tmp_path):
    db, root, path, first = _setup(tmp_path)
    assert first.texts
    before = _vectors(db)
    _force_rewrite(db)
    again = Counter()
    assert index_file(db, entry_for_path(root, path), embed_fn=again).status == "indexed"
    assert again.texts == []
    assert _vectors(db) == before
    assert db.execute("SELECT count(*) FROM _raw_sources WHERE embedding IS NULL").fetchone()[0] == 0


def test_one_edited_section_embeds_one_chunk(tmp_path):
    db, root, path, _ = _setup(tmp_path)
    path.write_text(_three_sections().replace("two\n", "two, edited\n"))
    again = Counter()
    index_file(db, entry_for_path(root, path), embed_fn=again)
    assert len(again.texts) == 1 and "edited" in again.texts[0]
    assert db.execute("SELECT count(*) FROM _raw_chunks WHERE embedding IS NULL").fetchone()[0] == 0


def test_position_shift_keeps_vectors_windows_and_tree(tmp_path):
    db, root, path, _ = _setup(tmp_path)
    from flex.compile.windows import ensure_window_table
    ensure_window_table(db)
    two = db.execute("SELECT c.id FROM _raw_chunks c WHERE c.content LIKE '%two%'").fetchone()[0]
    db.executemany("INSERT INTO _raw_chunk_windows VALUES(?,?,?)",
                   [(two, i, np.ones(4, np.float32).tobytes()) for i in range(2)])
    db.commit()
    path.write_text(_three_sections(extra="## Zero\n\n" + LONG + "zero\n\n"))
    again = Counter()
    index_file(db, entry_for_path(root, path), embed_fn=again)
    assert len(again.texts) == 1 and "zero" in again.texts[0]
    new_two = db.execute("SELECT c.id FROM _raw_chunks c WHERE c.content LIKE '%two%'").fetchone()[0]
    assert new_two != two
    assert db.execute("SELECT count(*) FROM _raw_chunk_windows WHERE chunk_id=?", (new_two,)).fetchone()[0] == 2
    assert db.execute("SELECT count(*) FROM _raw_chunk_windows WHERE chunk_id=?", (two,)).fetchone()[0] == 0
    assert db.execute("SELECT count(*) FROM _edges_tree t WHERE NOT EXISTS "
                      "(SELECT 1 FROM _raw_chunks c WHERE c.id = t.id)").fetchone()[0] == 0


def test_removed_chunks_and_files_leave_no_windows(tmp_path):
    db, root, path, _ = _setup(tmp_path)
    from flex.compile.windows import ensure_window_table
    from flex.modules.fs.compile.index import delete_source
    ensure_window_table(db)
    ids = [r[0] for r in db.execute("SELECT id FROM _raw_chunks")]
    db.executemany("INSERT INTO _raw_chunk_windows VALUES(?,?,?)",
                   [(cid, i, np.ones(4, np.float32).tobytes()) for cid in ids for i in range(2)])
    db.commit()
    path.write_text(_three_sections().replace("## Three\n\n" + LONG + "three\n", ""))
    index_file(db, entry_for_path(root, path), embed_fn=Counter())
    assert db.execute("SELECT count(*) FROM _raw_chunk_windows w WHERE NOT EXISTS "
                      "(SELECT 1 FROM _raw_chunks c WHERE c.id = w.chunk_id)").fetchone()[0] == 0
    delete_source(db, "doc.md")
    assert db.execute("SELECT count(*) FROM _raw_chunk_windows").fetchone()[0] == 0


def test_a_changed_vector_width_embeds_everything(tmp_path):
    db, root, path, first = _setup(tmp_path)
    db.execute("UPDATE _meta SET value='8' WHERE key='embedding_dim'")
    _force_rewrite(db)
    again = Counter()
    index_file(db, entry_for_path(root, path), embed_fn=again)
    assert len(again.texts) == len(first.texts)


def test_lifecycle_path_without_embedding_keeps_vectors(tmp_path):
    db, root, path, _ = _setup(tmp_path)
    before = _vectors(db)
    _force_rewrite(db)
    index_file(db, entry_for_path(root, path), embed_enabled=False)
    assert _vectors(db) == before
    assert db.execute("SELECT count(*) FROM _raw_sources WHERE embedding IS NULL").fetchone()[0] == 0


def test_cell_with_no_vector_contract_reuses_nothing(tmp_path):
    db = _cell(tmp_path, dim=None)
    root = tmp_path / "root"
    path = _doc(root, _three_sections())
    index_file(db, entry_for_path(root, path), embed_enabled=False)
    _force_rewrite(db)
    assert index_file(db, entry_for_path(root, path), embed_enabled=False).status == "indexed"
    assert db.execute("SELECT count(*) FROM _raw_chunks WHERE embedding IS NOT NULL").fetchone()[0] == 0


def test_a_lost_generation_race_reuses_nothing(tmp_path):
    db, root, path, _ = _setup(tmp_path)
    before = _vectors(db)
    result = extract_file(entry_for_path(root, path))
    with pytest.raises(PublicationConflict):
        apply_result(db, result, chunk_embeddings=[None] * len(result.chunks),
                     expected_generation=0)
    assert _vectors(db) == before


def test_a_vector_replaced_before_the_write_is_the_one_kept(tmp_path):
    db, root, path, _ = _setup(tmp_path)
    newer = (np.array([9.0, 1.0, 1.0, 1.0], np.float32) / np.linalg.norm([9.0, 1.0, 1.0, 1.0])).astype(np.float32).tobytes()
    db.execute("UPDATE _raw_chunks SET embedding=? WHERE content LIKE '%two%'", (newer,))
    db.commit()
    generation = db.execute("SELECT accepted_generation FROM _filesystem_source_state").fetchone()[0]
    result = extract_file(entry_for_path(root, path))
    apply_result(db, result, chunk_embeddings=[None] * len(result.chunks),
                 expected_generation=generation)
    assert db.execute("SELECT embedding FROM _raw_chunks WHERE content LIKE '%two%'").fetchone()[0] == newer
