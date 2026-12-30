"""External module discovery and query hook tests."""

import sys
import json


def test_external_install_module_discovery(tmp_path, monkeypatch):
    from flex.modules import specs
    from flex.cli import _discover_install_modules

    modules_root = tmp_path / "modules"
    toy = modules_root / "toy_module"
    (toy / "stock" / "views").mkdir(parents=True)
    (toy / "stock" / "presets").mkdir(parents=True)
    (toy / "stock" / "views" / "toy.sql").write_text("CREATE VIEW toy_view AS SELECT 1 AS value;\n")
    (toy / "stock" / "presets" / "toy.sql").write_text("-- @name: toy\nSELECT 1;\n")
    (toy / "helper.py").write_text('SUMMARY = "external toy module"\n')
    (toy / "install.py").write_text(
        "\n".join(
            [
                "from .helper import SUMMARY",
                'CLI_NAME = "toy"',
                "MODULE_SUMMARY = SUMMARY",
                'MODULE = {',
                '    "cell_type": "toy",',
                '    "views_from": ("toy",),',
                '    "presets_from": ("toy",),',
                '}',
                "def run(args, console):",
                "    return None",
                "",
            ]
        )
    )

    monkeypatch.setenv("FLEX_MODULE_PATH", str(modules_root))
    specs.discover_module_specs.cache_clear()

    modules = _discover_install_modules()
    assert modules["toy"]["source"] == "external"
    assert modules["toy"]["root"] == toy

    spec = specs.module_spec_for("toy")
    assert spec is not None
    assert spec["_module_root"] == toy
    assert spec["_module_source"] == "external"
    assert specs.stock_subdirs("toy", "views_from", "views") == [toy / "stock" / "views"]
    assert specs.stock_subdirs("toy", "presets_from", "presets") == [toy / "stock" / "presets"]


def test_packaged_module_wins_over_external_name_collision(tmp_path, monkeypatch):
    from flex.modules import specs

    flex_home = tmp_path / ".flex"
    external = flex_home / "modules" / "codex"
    external.mkdir(parents=True)
    (external / "install.py").write_text(
        "\n".join(
            [
                'CLI_NAME = "codex"',
                'MODULE_SUMMARY = "external codex shadow"',
                'MODULE = {"cell_type": "codex", "description": "external"}',
                "def run(args, console):",
                "    return None",
                "",
            ]
        )
    )

    monkeypatch.setenv("FLEX_HOME", str(flex_home))
    specs.discover_module_specs.cache_clear()

    modules = specs.discover_install_modules()
    assert modules["codex"]["source"] == "packaged"
    spec = specs.module_spec_for("codex")
    assert spec["_module_source"] == "packaged"
    assert spec["description"] != "external"


def test_query_token_hook(tmp_path, monkeypatch):
    import flex.registry as registry
    from flex.modules.query import registered_token_names, resolve_token

    package = tmp_path / "flex_labs_toy"
    package.mkdir()
    (package / "__init__.py").write_text("")
    (package / "token.py").write_text(
        "\n".join(
            [
                "def compute_on_candidates(cand_ids, cand_vecs, modifiers=None):",
                "    return {0: {'_toy_score': 1.0}}",
                "",
            ]
        )
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(registry, "_hooks", {})
    monkeypatch.setattr(registry, "_plugins_loaded", True)

    def register_query_tokens():
        return {"toy_token": "flex_labs_toy.token"}

    registry.register_hook("register_query_tokens", register_query_tokens)

    assert "toy_token" in registered_token_names()
    assert resolve_token("toy_token", ["a"], None) == {0: {"_toy_score": 1.0}}

    sys.modules.pop("flex_labs_toy.token", None)
    sys.modules.pop("flex_labs_toy", None)


def test_external_plugin_py_registers_query_hooks(tmp_path, monkeypatch):
    from flex.modules import specs
    from flex.modules.query import registered_token_names, resolve_token

    modules_root = tmp_path / "modules"
    toy = modules_root / "toy_module"
    toy.mkdir(parents=True)
    (toy / "token.py").write_text(
        "\n".join(
            [
                "def compute_on_candidates(cand_ids, cand_vecs, modifiers=None):",
                "    return {0: {'_plugin_score': 2.0}}",
                "",
            ]
        )
    )
    (toy / "plugin.py").write_text(
        "\n".join(
            [
                "def register_query_tokens():",
                "    return {'plugin_token': '_flex_external_modules.toy_module.token'}",
                "",
            ]
        )
    )

    monkeypatch.setenv("FLEX_MODULE_PATH", str(modules_root))
    specs.discover_module_specs.cache_clear()

    assert "plugin_token" in registered_token_names()
    assert resolve_token("plugin_token", ["a"], None) == {0: {"_plugin_score": 2.0}}


def test_module_install_list_remove_copy_snapshot(tmp_path, monkeypatch, capsys):
    from flex import cli
    from flex.modules import specs

    flex_home = tmp_path / ".flex"
    source = tmp_path / "source_module"
    source.mkdir()
    (source / "install.py").write_text(
        "\n".join(
            [
                'CLI_NAME = "source-module"',
                'MODULE_SUMMARY = "source module"',
                "def run(args, console):",
                "    return None",
                "",
            ]
        )
    )

    monkeypatch.setenv("FLEX_HOME", str(flex_home))
    specs.discover_module_specs.cache_clear()

    cli.cmd_module_install(type("Args", (), {
        "path": str(source),
        "name": "source-module",
        "copy": False,
        "editable": False,
        "force": False,
    })())
    installed = flex_home / "modules" / "source-module"
    assert installed.is_dir()
    assert not installed.is_symlink()
    assert (installed / "install.py").exists()
    meta = json.loads((installed / ".flex-module.json").read_text())
    assert meta["schema"] == "flex.module.install.v1"
    assert meta["name"] == "source-module"
    assert meta["install_mode"] == "copied"
    assert meta["source_path"] == str(source)
    assert meta["installed_path"] == str(installed)

    modules = specs.discover_install_modules()
    assert modules["source-module"]["source"] == "external"

    cli.cmd_module_list(type("Args", (), {})())
    assert "source-module" in capsys.readouterr().out
    cli.cmd_module_list(type("Args", (), {"verbose": True})())
    verbose = capsys.readouterr().out
    assert "source-module  copied" in verbose
    assert str(installed) in verbose

    cli.cmd_module_remove(type("Args", (), {"name": "source-module"})())
    assert not installed.exists()


def test_module_install_editable_links_source(tmp_path, monkeypatch):
    from flex import cli

    flex_home = tmp_path / ".flex"
    source = tmp_path / "source_module"
    source.mkdir()
    (source / "install.py").write_text(
        "\n".join(
            [
                'CLI_NAME = "source-module"',
                'MODULE_SUMMARY = "source module"',
                "def run(args, console):",
                "    return None",
                "",
            ]
        )
    )

    monkeypatch.setenv("FLEX_HOME", str(flex_home))

    cli.cmd_module_install(type("Args", (), {
        "path": str(source),
        "name": "source-module",
        "copy": False,
        "editable": True,
        "force": False,
    })())
    installed = flex_home / "modules" / "source-module"
    assert installed.is_symlink()
    assert installed.resolve() == source
    assert not (source / ".flex-module.json").exists()


def test_module_provenance_filters_unrelated_monorepo_tags(tmp_path, monkeypatch):
    from flex import cli

    repo = tmp_path / "repo"
    source = repo / "modules" / "agents" / "codex"
    installed = tmp_path / "installed" / "codex"
    source.mkdir(parents=True)
    installed.mkdir(parents=True)

    def fake_git_value(args, cwd):
        if args == ["rev-parse", "--show-toplevel"]:
            return str(repo)
        if args == ["rev-parse", "HEAD"]:
            return "abc123def456"
        if args == ["tag", "--points-at", "HEAD"]:
            return "aider-agent-v0.1.0\nopencode-agent-v0.1.0"
        if args == ["status", "--short"]:
            return None
        raise AssertionError(args)

    monkeypatch.setattr(cli, "_git_value", fake_git_value)

    provenance = cli._module_provenance(source, installed, "codex", "copied")

    assert provenance["source_subdir"] == "modules/agents/codex"
    assert provenance["git_head"] == "abc123def456"
    assert provenance["git_tags"] == ["aider-agent-v0.1.0", "opencode-agent-v0.1.0"]
    assert provenance["git_ref"] is None


def test_module_provenance_selects_matching_module_tag(tmp_path, monkeypatch):
    from flex import cli

    repo = tmp_path / "repo"
    source = repo / "modules" / "agents" / "aider"
    installed = tmp_path / "installed" / "aider"
    source.mkdir(parents=True)
    installed.mkdir(parents=True)

    def fake_git_value(args, cwd):
        if args == ["rev-parse", "--show-toplevel"]:
            return str(repo)
        if args == ["rev-parse", "HEAD"]:
            return "abc123def456"
        if args == ["tag", "--points-at", "HEAD"]:
            return "aider-agent-v0.1.0\nopencode-agent-v0.1.0"
        if args == ["status", "--short"]:
            return None
        raise AssertionError(args)

    monkeypatch.setattr(cli, "_git_value", fake_git_value)

    provenance = cli._module_provenance(source, installed, "aider", "copied")

    assert provenance["git_ref"] == "aider-agent-v0.1.0"


def test_a_copy_set_aside_is_not_a_module(tmp_path, monkeypatch):
    from flex.modules import specs

    ran = tmp_path / "ran"
    for folder in ("thing", "thing.bak-1", "thing.backup"):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / "plugin.py").write_text(f"open({str(ran)!r}, 'a').write('p ')\n")
        (tmp_path / folder / "install.py").write_text(f"open({str(ran)!r}, 'a').write('i ')\nCLI_NAME = {folder!r}\ndef run(*a): pass\n")
    monkeypatch.setattr(specs, "external_module_roots", lambda: [tmp_path])
    assert len(specs.discover_plugin_modules()) == 1
    assert {n for n in specs.discover_install_modules() if n.startswith("thing")} == {"thing"}
    assert ran.read_text().split() == ["p", "i"]
