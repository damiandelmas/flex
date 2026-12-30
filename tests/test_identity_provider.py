"""The identity provider selector: SOMA by default, sd-store bound from the cell's own roots."""
import os, sqlite3, json
import pytest
from flex.modules import identity


@pytest.mark.skipif(identity._default_provider() != "sd-store", reason="the optional helper sd-seam is not here")
def test_default_is_sdstore(monkeypatch, tmp_path):
    monkeypatch.delenv("FLEX_IDENTITY", raising=False)
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(identity, "_sd", None)
    from flex.modules.identity.sdstore import SdStore
    assert isinstance(identity.get_instance(), SdStore)


def test_soma_remains_selectable(monkeypatch):
    monkeypatch.setenv("FLEX_IDENTITY", "soma")
    from flex.modules.soma.lib.identity.file_identity.identity import FileIdentity
    assert isinstance(identity.get_instance(), FileIdentity)


def test_sdstore_binds_roots_from_cell_meta(tmp_path, monkeypatch):
    monkeypatch.setenv("FLEX_IDENTITY", "sd-store")
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(identity, "_sd", None)
    root = tmp_path / "corpus"; root.mkdir()
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE _meta (key TEXT, value TEXT)")
    conn.executemany("INSERT INTO _meta VALUES (?, ?)",
                     [("cell_id", "cell-xyz"), ("selections", json.dumps([str(root)]))])
    prov = identity.get_instance(conn)
    assert prov.cell_id == "cell-xyz"
    assert str(root.resolve()) in prov.roots
    assert identity.get_instance(conn) is prov  # same cell, same provider


def test_cell_can_pin_soma_in_meta(monkeypatch):
    import sqlite3
    monkeypatch.delenv("FLEX_IDENTITY", raising=False)
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE _meta(key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO _meta VALUES('identity','soma')")
    from flex.modules.soma.lib.identity.file_identity.identity import FileIdentity
    assert isinstance(identity.get_instance(conn), FileIdentity)
