from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MANAGE_DIR = ROOT / "flex" / "modules" / "claude_code" / "manage"


def test_backfill_raw_content_and_file_body_writes_use_explicit_columns():
    file_bodies = (MANAGE_DIR / "backfill_file_bodies.py").read_text()
    snapshots = (MANAGE_DIR / "backfill_snapshots.py").read_text()

    assert "INSERT OR IGNORE INTO _raw_content VALUES" not in file_bodies
    assert "INSERT OR IGNORE INTO _types_file_body VALUES" not in file_bodies
    assert "INSERT OR REPLACE INTO _file_body_index VALUES" not in file_bodies
    assert "INSERT OR IGNORE INTO _raw_content VALUES" not in snapshots

    assert "INSERT OR IGNORE INTO _raw_content " in file_bodies
    assert "(hash, content, tool_name, byte_length, first_seen) VALUES" in file_bodies
    assert "INSERT OR IGNORE INTO _types_file_body " in file_bodies
    assert "(chunk_id, target_file, title, position) VALUES" in file_bodies
    assert "INSERT OR REPLACE INTO _file_body_index " in file_bodies
    assert "(target_file, content_hash, parent_chunk_id, chunk_count, updated_at) " in file_bodies
    assert "(hash, content, tool_name, byte_length, first_seen) " in snapshots
