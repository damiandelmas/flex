"""Rebuilding a database's views touches the ones flex generated. One that somebody wrote stays, with its triggers."""
import sqlite3

from flex.views import regenerate_views


def held(db):
    return {(r[0], r[1]): r[2] for r in db.execute("SELECT type, name, sql FROM sqlite_master WHERE type IN ('view', 'trigger')")}


def test_flex_sync_leaves_the_ledger_writable(tmp_path):
    from flex.modules.extension.ledger import install
    db = sqlite3.connect(tmp_path / "ledger.db")
    db.executescript(install.schema_migration_sql(db))
    before = held(db)
    assert ("trigger", "annotations_insert") in before
    regenerate_views(db)        # what flex sync does with every database
    assert {k: v for k, v in held(db).items() if k in before} == before
    install.schema_migration_sql(db)       # raises where the Ledger is not whole


def test_a_generated_view_is_brought_up_to_date_and_a_written_one_is_not(tmp_path):
    db = sqlite3.connect(tmp_path / "x.db")
    db.executescript("""CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
        CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, title TEXT, timestamp INTEGER);
        CREATE TABLE _edges_source (chunk_id TEXT, source_id TEXT, position INTEGER);
        CREATE VIEW mine AS SELECT id, upper(content) AS loud FROM _raw_chunks;""")
    regenerate_views(db, views={"messages": "chunk"})
    db.execute("CREATE TABLE _types_message (chunk_id TEXT PRIMARY KEY, mood TEXT)")
    regenerate_views(db)
    assert "mood" in {r[1] for r in db.execute("PRAGMA table_info(messages)")}
    assert [r[1] for r in db.execute("PRAGMA table_info(mine)")] == ["id", "loud"]
