"""Identity rules for FileIdentity: copies are new entities, moves keep theirs,
ephemeral paths are never minted.

These pin two rules:
  - a cp -a / shutil.copy2 copy carries the original's xattr but must not inherit its uuid;
  - /dev/null and /tmp files are not minted: IDENTITY_APPLICABILITY excludes them.
"""

import os
import shutil
import tempfile

import pytest

from flex.modules.soma.lib.identity.file_identity.identity import FileIdentity, is_ephemeral


@pytest.fixture
def fi(tmp_path, monkeypatch):
    # pytest's tmp_path is under /tmp, which the ephemeral rule excludes. The
    # rule itself is tested separately below with the override removed.
    monkeypatch.setenv("SOMA_ALLOW_EPHEMERAL", "1")
    f = FileIdentity(db_path=tmp_path / "id.db")
    f.repo_id = None  # keep the test off the shared git registry
    return f


def _write(p, data=b"hello"):
    p.write_bytes(data)
    return str(p)


def test_copy2_is_a_new_entity(fi, tmp_path):
    a = _write(tmp_path / "a.md")
    ua = fi.assign(a)
    b = str(tmp_path / "b.md")
    shutil.copy2(a, b)  # copies xattrs on Linux
    assert fi.assign(b) != ua
    assert fi.db.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 2


def test_plain_copy_is_a_new_entity(fi, tmp_path):
    a = _write(tmp_path / "a.md")
    ua = fi.assign(a)
    b = str(tmp_path / "b.md")
    shutil.copyfile(a, b)
    assert fi.assign(b) != ua


def test_rename_keeps_entity(fi, tmp_path):
    a = _write(tmp_path / "a.md")
    ua = fi.assign(a)
    (tmp_path / "sub").mkdir()
    b = str(tmp_path / "sub" / "b.md")
    os.rename(a, b)
    assert fi.assign(b) == ua
    assert [h[0] for h in fi.history(ua)] == [a, b]


def test_cross_filesystem_move_keeps_entity(fi, tmp_path):
    """Simulated: copy then delete the original, as mv does across devices.
    The inode differs, the old locator is gone, the bytes match."""
    a = _write(tmp_path / "a.md", b"same bytes")
    ua = fi.assign(a)
    b = str(tmp_path / "moved.md")
    shutil.copy2(a, b)
    os.remove(a)
    assert fi.assign(b) == ua


def test_edit_keeps_entity(fi, tmp_path):
    a = _write(tmp_path / "a.md", b"v1")
    ua = fi.assign(a)
    _write(tmp_path / "a.md", b"v2 longer")
    assert fi.assign(a) == ua


def test_batch_copy_is_a_new_entity(fi, tmp_path):
    a = _write(tmp_path / "a.md")
    ua = fi.assign_batch([a])[a]
    b = str(tmp_path / "b.md")
    shutil.copy2(a, b)
    assert fi.assign_batch([b])[b] != ua


@pytest.mark.parametrize("path", ["/dev/null", "/tmp/x", "/var/tmp/x"])
def test_ephemeral_paths_flagged(path, monkeypatch):
    monkeypatch.delenv("SOMA_ALLOW_EPHEMERAL", raising=False)
    assert is_ephemeral(path)


def test_ephemeral_paths_not_minted(fi, monkeypatch):
    monkeypatch.delenv("SOMA_ALLOW_EPHEMERAL", raising=False)
    assert fi.assign("/dev/null") is None
    with tempfile.NamedTemporaryFile(dir="/tmp", delete=False) as t:
        t.write(b"x")
    try:
        assert fi.assign(t.name) is None
        assert fi.assign_batch([t.name]) == {}
    finally:
        os.remove(t.name)
    assert fi.db.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 0


def test_legacy_rows_without_inode_still_trust_xattr(fi, tmp_path):
    """A store migrated from before the inode columns keeps the old behaviour
    for its existing rows: nothing to contradict the xattr, so reuse it."""
    a = _write(tmp_path / "a.md")
    ua = fi.assign(a)
    fi.db.execute("UPDATE files SET dev = NULL, ino = NULL WHERE uuid = ?", (ua,))
    fi.db.commit()
    b = str(tmp_path / "b.md")
    shutil.copy2(a, b)
    assert fi.assign(b) == ua


def test_heal_refreshes_inode_so_save_via_rename_then_mv_keeps_entity(fi, tmp_path):
    """Editors save by writing a temp file and renaming it over the original,
    which replaces the inode at the same path. heal() must refresh (dev, ino)
    or a later mv of that file looks like a copy and mints a new uuid."""
    a = tmp_path / "a.md"
    a.write_bytes(b"v1")
    ua = fi.assign(str(a))
    tmp = tmp_path / ".a.md.swp"
    tmp.write_bytes(b"v2 saved via rename")
    os.replace(tmp, a)  # new inode at the same path
    fi.heal()
    row = fi.db.execute("SELECT ino FROM files WHERE uuid = ?", (ua,)).fetchone()
    assert row["ino"] == a.stat().st_ino
    moved = tmp_path / "moved.md"
    os.rename(a, moved)
    assert fi.assign(str(moved)) == ua


def test_migration_tolerates_duplicate_column_race(tmp_path, monkeypatch):
    """A second opener that loses the ALTER TABLE race must still construct.
    Simulated for real: another connection adds the columns between this
    opener's PRAGMA check and its ALTER."""
    import sqlite3 as _sq
    from flex.modules.soma.lib.identity.file_identity import identity as mod

    monkeypatch.setenv("SOMA_ALLOW_EPHEMERAL", "1")
    db_path = tmp_path / "id.db"
    legacy = _sq.connect(db_path)  # a pre-migration store, no dev/ino
    legacy.executescript(open(mod.SCHEMA_PATH).read())
    legacy.commit()

    raced = {"done": False}

    class RacingConnection(_sq.Connection):
        def execute(self, sql, *a):
            if sql.startswith("PRAGMA table_info(files)") and not raced["done"]:
                raced["done"] = True
                legacy.execute("ALTER TABLE files ADD COLUMN dev INTEGER")
                legacy.execute("ALTER TABLE files ADD COLUMN ino INTEGER")
                legacy.commit()
            return super().execute(sql, *a)

    real_connect = _sq.connect
    monkeypatch.setattr(mod.sqlite3, "connect",
                        lambda *a, **k: real_connect(*a, factory=RacingConnection, **k))
    loser = mod.FileIdentity(db_path=db_path)
    assert raced["done"]
    cols = {r[1] for r in loser.db.execute("PRAGMA table_info(files)")}
    assert {"dev", "ino"} <= cols
