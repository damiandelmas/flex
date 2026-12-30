from __future__ import annotations

import argparse
import json
import sqlite3

import numpy as np


def _embed(texts, batch_size=64):
    del batch_size
    return np.tile(
        np.ones((1, 768), dtype=np.float32) / np.sqrt(768),
        (len(texts), 1),
    )


def _isolate(monkeypatch, tmp_path):
    flex_home = tmp_path / "flex-home"
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("FLEX_HOME", str(flex_home))
    monkeypatch.setenv("HOME", str(home))

    import flex.cli as cli
    import flex.registry as registry
    import flex.sdk as sdk
    from flex.modules import specs
    import flex.modules.fs.compile.index as fs_index
    import flex.modules.fs.install as fs_install

    monkeypatch.setattr(registry, "FLEX_HOME", flex_home)
    monkeypatch.setattr(registry, "CELLS_DIR", flex_home / "cells")
    monkeypatch.setattr(registry, "REGISTRY_DB", flex_home / "registry.db")
    monkeypatch.setattr(sdk, "CELLS_DIR", flex_home / "cells")
    monkeypatch.setattr(cli, "FLEX_HOME", flex_home)
    monkeypatch.setattr(cli, "CLAUDE_DIR", home / ".claude")
    monkeypatch.setattr(cli, "CLAUDE_JSON", home / ".claude.json")
    monkeypatch.setattr(cli, "SYSTEMD_DIR", home / ".config" / "systemd" / "user")
    monkeypatch.setattr(cli, "LAUNCHD_DIR", home / "Library" / "LaunchAgents")
    monkeypatch.setattr(cli, "_kill_pid_services", lambda: None)
    monkeypatch.setattr(cli, "_install_systemd", lambda: False)
    monkeypatch.setattr(cli, "_install_launchd", lambda: False)
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "_start_services_direct", lambda: None)
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: True)
    monkeypatch.setattr(fs_index, "_resolve_embedder", lambda _db: _embed)
    monkeypatch.setattr(fs_install.time, "sleep", lambda _seconds: None)
    import flex.onnx.fetch as fetch
    monkeypatch.setattr(fetch, "model_ready", lambda: True)
    specs.discover_module_specs.cache_clear()
    return flex_home


def _args(root, name, **overrides):
    values = dict(
        module="filesystem", path=str(root), vault=None, name=name, description=None,
        embed=False, no_embed=False, obsidian=False, exclude=[], no_watch=True,
        regen=None, remove=None,
    )
    values.update(overrides)
    return argparse.Namespace(**values)


def test_filesystem_install_uses_caller_path_and_defaults_to_nomic(monkeypatch, tmp_path):
    flex_home = _isolate(monkeypatch, tmp_path)
    root = tmp_path / "chosen"
    root.mkdir()
    (root / "note.md").write_text("# Note\n\nSemantic filesystem content.\n")
    (root / "app.py").write_text("def run():\n    return 1\n")
    other = tmp_path / "other-vault"
    (other / ".obsidian").mkdir(parents=True)
    (other / "wrong.md").write_text("wrong root")

    import flex.cli as cli
    from flex.registry import resolve_cell
    service_stops = []
    monkeypatch.setattr(cli, "_kill_pid_services", lambda: service_stops.append(True))
    cli.cmd_init(_args(root, "mixed_install"))

    cell_path = resolve_cell("mixed_install")
    assert cell_path is not None and str(cell_path).startswith(str(flex_home))
    db = sqlite3.connect(cell_path)
    assert dict(db.execute(
        "SELECT key,value FROM _meta WHERE key IN "
        "('source_path','embed','vec:model','vec:serve_dim','embedding_dim','lifecycle',"
        "'vec:dtype','vec:normalization','vec:score')"
    )) == {
        "source_path": str(root.resolve()), "embed": "true",
        "vec:model": "nomic-v1.5-fp32", "vec:serve_dim": "256", "embedding_dim": "768",
        "vec:dtype": "float32", "vec:normalization": "l2", "vec:score": "cosine",
        "lifecycle": "static",
    }
    assert {row[0] for row in db.execute("SELECT source_id FROM _raw_sources")} == {
        "note.md", "app.py"
    }
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL").fetchone()[0] == 0
    assert set(db.execute(
        "SELECT length(embedding) FROM _raw_chunks"
    )) == {(768 * 4,)}
    assert "wrong.md" not in {row[0] for row in db.execute("SELECT source_id FROM _raw_sources")}
    assert service_stops == [True]
    db.close()


def test_orient_exposes_configuration_and_durable_freshness():
    from pathlib import Path
    from flex.modules.fs import install

    orient = Path(install.__file__).parent / "stock" / "presets" / "orient.sql"
    sql = orient.read_text()

    assert "-- @query: configuration" in sql
    assert "-- @query: freshness" in sql
    assert "key='lifecycle'" in sql
    assert "key='obsidian'" in sql
    assert "_filesystem_source_state" in sql


def test_no_embed_keeps_same_structure_and_null_vectors(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    root = tmp_path / "plain"
    root.mkdir()
    (root / "readme.txt").write_text("structural content")

    import flex.cli as cli
    from flex.registry import resolve_cell
    cli.cmd_init(_args(root, "plain_install", no_embed=True))

    db = sqlite3.connect(resolve_cell("plain_install"))
    assert db.execute("SELECT value FROM _meta WHERE key='embed'").fetchone()[0] == "false"
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL").fetchone()[0] == 1
    assert db.execute("SELECT value FROM _meta WHERE key='vec:model'").fetchone() is None
    db.close()


def test_no_embed_does_not_probe_or_download_the_embedding_model(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    root = tmp_path / "plain-offline"
    root.mkdir()
    (root / "readme.txt").write_text("structural content")

    import flex.cli as cli
    import flex.onnx.fetch as fetch

    monkeypatch.setattr(
        fetch, "model_ready",
        lambda: (_ for _ in ()).throw(AssertionError("model probe should be skipped")),
    )
    monkeypatch.setattr(
        fetch, "download_model",
        lambda: (_ for _ in ()).throw(AssertionError("model download should be skipped")),
    )

    cli.cmd_init(_args(root, "plain_offline", no_embed=True))


def test_filesystem_install_no_mcp_leaves_claude_configuration_alone(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    root = tmp_path / "plain"
    root.mkdir()
    (root / "readme.txt").write_text("structural content")

    import flex.cli as cli

    configured = []
    monkeypatch.setattr(cli, "_install_claude_assets", lambda *_args: configured.append("assets"))
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: configured.append("config"))

    cli.cmd_init(_args(root, "plain_no_mcp", no_embed=True, no_mcp=True))

    assert configured == []


def test_structural_install_uses_the_normal_runtime_wiring(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    root = tmp_path / "structural"
    root.mkdir()
    (root / "readme.txt").write_text("structural content")

    import flex.cli as cli

    events = []
    monkeypatch.setattr(cli, "_install_claude_assets", lambda *_args: events.append("assets"))
    monkeypatch.setattr(cli, "_install_systemd", lambda: events.append("service") or True)
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: events.append("config") or True)

    cli.cmd_init(_args(
        root,
        "structural_runtime",
        structural=True,
        selection=[],
        no_watch=False,
    ))

    assert events == ["assets", "service", "config"]


def test_explicit_obsidian_is_additive_without_narrowing_mixed_corpus(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    root = tmp_path / "vault"
    root.mkdir()
    (root / "Home.md").write_text("---\naliases: [Start]\n---\n# Home\nSee [[Other]].\n")
    (root / "Other.md").write_text("# Other\nDestination.\n")
    (root / "tool.py").write_text("def tool():\n    return 1\n")

    import flex.cli as cli
    from flex.registry import resolve_cell
    cli.cmd_init(_args(root, "vault_install", obsidian=True))

    db = sqlite3.connect(resolve_cell("vault_install"))
    assert {row[0] for row in db.execute("SELECT source_id FROM _raw_sources")} == {
        "Home.md", "Other.md", "tool.py"
    }
    assert db.execute("SELECT COUNT(*) FROM _edges_wikilink").fetchone()[0] == 1
    assert db.execute(
        "SELECT COUNT(*) FROM _fields_inline WHERE field_key='alias'"
    ).fetchone()[0] == 1
    db.close()
