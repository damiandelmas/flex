"""Regression tests for file-identity heal isolation + collision handling.

Covers:
  - heal() must not let one bad row's rollback discard prior files' committed
    updates (per-file commit isolation).
  - locate() must honor _update_path()'s collision-skip return instead of
    silently misattributing another uuid's path.
"""

import hashlib
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.usefixtures("_allow_ephemeral")


@pytest.fixture
def _allow_ephemeral(monkeypatch):
    # fixtures live under pytest's /tmp tmp_path, which the ephemeral rule excludes
    monkeypatch.setenv("SOMA_ALLOW_EPHEMERAL", "1")

from flex.modules.soma.lib.identity.file_identity.identity import FileIdentity


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def test_heal_bad_file_rollback_preserves_prior_good_updates(tmp_path):
    """A file processed OK (with a committed content-hash update) must survive a
    later file that errors and rolls back — the loop is one transaction, so
    without per-file commits the good update would be lost."""
    fi = FileIdentity(db_path=tmp_path / "id.db")

    a = tmp_path / "a.txt"
    a.write_text("v1")
    uuid_a = fi.assign(str(a))

    b = tmp_path / "b.txt"
    b.write_text("x")
    fi.assign(str(b))

    # Change A on disk so heal detects a hash diff and issues an UPDATE.
    a.write_text("v2-changed")

    # Force B to raise mid-heal so its branch hits rollback.
    orig_hash = fi._content_hash

    def boom(path):
        if Path(path).resolve() == b.resolve():
            raise RuntimeError("boom")
        return orig_hash(path)

    fi._content_hash = boom

    stats = fi.heal()
    assert stats["error"] >= 1

    row = fi.db.execute(
        "SELECT content_hash FROM files WHERE uuid = ?", (uuid_a,)
    ).fetchone()
    assert row["content_hash"] == _sha("v2-changed")


def test_locate_returns_none_on_path_collision(tmp_path):
    """When the resolved moved-path is already claimed by another uuid,
    _update_path is a no-op — locate() must not return that path as this uuid's,
    which would be silent misattribution."""
    fi = FileIdentity(db_path=tmp_path / "id.db")

    shared = tmp_path / "shared.txt"
    shared.write_text("shared")
    uuid_a = fi.assign(str(shared))

    gone = tmp_path / "gone.txt"
    gone.write_text("g")
    uuid_b = fi.assign(str(gone))
    gone.unlink()  # so locate() falls through to _find_moved_file

    # Pretend B's file moved to shared's path — which A already holds.
    fi._find_moved_file = lambda *a, **k: str(shared.resolve())

    assert fi.locate(uuid_b) is None

    # Incumbent A untouched; B's DB path not rewritten to the contested path.
    assert (
        fi.db.execute("SELECT path FROM files WHERE uuid = ?", (uuid_a,)).fetchone()["path"]
        == str(shared.resolve())
    )
    assert (
        fi.db.execute("SELECT path FROM files WHERE uuid = ?", (uuid_b,)).fetchone()["path"]
        == str(gone.resolve())
    )


def test_file_identity_falls_back_to_sqlite_when_xattrs_are_unavailable(tmp_path, monkeypatch):
    """Platforms without os.{get,set}xattr still retain SQLite identity."""
    monkeypatch.delattr(os, "getxattr", raising=False)
    monkeypatch.delattr(os, "setxattr", raising=False)

    path = tmp_path / "plain.txt"
    path.write_text("contents")
    fi = FileIdentity(db_path=tmp_path / "id.db")

    file_uuid = fi.assign(str(path))
    assert file_uuid
    assert fi.resolve(str(path)) == file_uuid
    assert fi._get_xattr(str(path)) is None
    assert fi._set_xattr(str(path), file_uuid) is False
