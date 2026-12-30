"""flex compile writes only into a database that was made from the same folder."""
import argparse
import sqlite3

import pytest

from flex import registry, sdk


@pytest.fixture
def compile_folder(tmp_path, monkeypatch):
    home = tmp_path / ".flex"
    for module in (registry, sdk):
        monkeypatch.setattr(module, "CELLS_DIR", home / "cells")
    monkeypatch.setattr(registry, "FLEX_HOME", home)
    monkeypatch.setattr(registry, "REGISTRY_DB", home / "registry.db")
    parser = argparse.ArgumentParser()
    sdk._register_extra_commands(parser.add_subparsers())

    def run(folder, *more):
        args = parser.parse_args(["compile", str(folder), *more])
        args.func(args)
    return run


def folder(place, kind, text):
    place.mkdir(parents=True)
    (place / f"a.{kind}").write_text(text)
    return place


@pytest.mark.parametrize("kind", ["txt", "md"])
def test_another_folder_of_the_same_name_is_refused(compile_folder, tmp_path, kind, capsys):
    mine, other = folder(tmp_path / "one" / "notes", kind, "# mine\n\nfirst words here"), folder(tmp_path / "two" / "notes", kind, "# other\n\nother words here")
    compile_folder(mine)
    held = registry.resolve_cell("notes")
    was = held.read_bytes()
    with pytest.raises(SystemExit):
        compile_folder(other)
    assert "nothing was changed" in capsys.readouterr().err and held.read_bytes() == was
    compile_folder(other, "--name", "others")
    compile_folder(mine)            # the same folder again is what compiling again is for
    with sqlite3.connect(registry.resolve_cell("notes")) as db:
        assert not db.execute("SELECT 1 FROM _raw_chunks WHERE content LIKE '%other words%'").fetchone()


def test_the_ledger_is_not_written_into(compile_folder, tmp_path):
    from flex.modules.extension.ledger.install import open_ledger
    open_ledger().close()
    was = registry.resolve_cell("ledger").read_bytes()
    with pytest.raises(SystemExit):
        compile_folder(folder(tmp_path / "x", "txt", "words"), "--name", "ledger")
    assert registry.resolve_cell("ledger").read_bytes() == was
