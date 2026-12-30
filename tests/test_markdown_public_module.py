import argparse
import json

import numpy as np


def _isolate_flex(monkeypatch, tmp_path):
    flex_home = tmp_path / "flex-home"
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("FLEX_HOME", str(flex_home))
    monkeypatch.setenv("HOME", str(home))

    import flex.registry as registry
    import flex.cli as cli
    import flex.sdk as sdk
    from flex.modules import specs

    monkeypatch.setattr(registry, "FLEX_HOME", flex_home)
    monkeypatch.setattr(registry, "CELLS_DIR", flex_home / "cells")
    monkeypatch.setattr(registry, "REGISTRY_DB", flex_home / "registry.db")
    monkeypatch.setattr(sdk, "CELLS_DIR", flex_home / "cells")
    monkeypatch.setattr(cli, "FLEX_HOME", flex_home)
    monkeypatch.setattr(cli, "CLAUDE_DIR", home / ".claude")
    monkeypatch.setattr(cli, "CLAUDE_JSON", home / ".claude.json")
    monkeypatch.setattr(cli, "SYSTEMD_DIR", home / ".config" / "systemd" / "user")
    monkeypatch.setattr(cli, "LAUNCHD_DIR", home / "Library" / "LaunchAgents")
    specs.discover_module_specs.cache_clear()
    return flex_home


def test_obsidian_init_compiles_tiny_vault_and_orients(monkeypatch, tmp_path):
    flex_home = _isolate_flex(monkeypatch, tmp_path)

    vault = tmp_path / "Tiny Vault"
    (vault / ".obsidian").mkdir(parents=True)
    (vault / "Home.md").write_text(
        "\n".join(
            [
                "---",
                "tags: [Project]",
                "aliases: [Start Here]",
                "---",
                "# Home",
                "Status:: active",
                "This note links to [[Project]] and describes planning context.",
                "## Details",
                "Architecture decisions and project planning notes live here.",
            ]
        )
    )
    (vault / "Project.md").write_text(
        "# Project\n\nThis project note receives a wikilink from Home.\n"
    )

    import flex.cli as cli
    import flex.onnx.fetch as fetch
    import flex.modules.fs.compile.index as fs_index
    from flex.core import open_cell_readonly
    from flex.mcp_server import _execute_cell_query
    from flex.registry import resolve_cell

    monkeypatch.setattr(fetch, "model_ready", lambda: True)
    monkeypatch.setattr(cli, "_kill_pid_services", lambda: None)
    monkeypatch.setattr(cli, "_install_systemd", lambda: False)
    monkeypatch.setattr(cli, "_install_launchd", lambda: False)
    monkeypatch.setattr(cli, "_verify_services", lambda: (True, True))
    monkeypatch.setattr(cli, "_start_services_direct", lambda: None)
    monkeypatch.setattr(cli, "_patch_claude_json", lambda: True)
    monkeypatch.setattr(
        fs_index, "_resolve_embedder",
        lambda _db: lambda texts, batch_size=64: np.tile(
            np.ones((1, 768), dtype=np.float32) / np.sqrt(768),
            (len(texts), 1),
        ),
    )

    cli.cmd_init(
        argparse.Namespace(
            module="obsidian",
            vault=str(vault),
            name="tiny_obsidian",
        )
    )

    cell_path = resolve_cell("tiny_obsidian")
    assert cell_path is not None
    assert str(cell_path).startswith(str(flex_home))

    db = open_cell_readonly(cell_path)
    try:
        orient = _execute_cell_query("tiny_obsidian", "@orient")
        orient_blocks = json.loads(orient)
        assert not any("error" in block for block in orient_blocks)
        assert "filesystem" in orient.lower()
        assert "file_kinds" in orient
        assert "wikilinks" in orient
        assert "nomic-v1.5-fp32" in orient

        backlink_count = db.execute(
            "SELECT COUNT(*) FROM _edges_wikilink WHERE to_path = 'Project.md'"
        ).fetchone()[0]
        fields_count = db.execute(
            "SELECT COUNT(*) FROM _fields_inline WHERE field_key = 'status'"
        ).fetchone()[0]
    finally:
        db.close()

    assert backlink_count == 1
    assert fields_count == 1


def test_chunk_markdown_deep_headings_no_loss():
    """A heading deeper than H6 (chunker.py heading_slots) must not IndexError
    and drop the file."""
    from flex.modules.markdown.compile.chunker import chunk_markdown
    body = "# Top\n\n" + ("lorem ipsum dolor sit amet " * 40) + "\n\n"
    body += "######### Deep H9\n\n" + ("deep content section text " * 40) + "\n\n"
    body += "## Second\n\n" + ("second section body text " * 40) + "\n\n"
    body += "############### H15\n\n" + ("depth fifteen verbatim " * 40) + "\n"
    chunks = chunk_markdown(body, "deep-note")   # an IndexError here loses the file
    assert len(chunks) > 1
    assert any(
        any('Deep' in str(h) or 'H15' in str(h) for h in (getattr(c, 'heading_chain', None) or []))
        for c in chunks
    ), "deep (>H6) heading must appear in a chunk's heading_chain, not crash"
