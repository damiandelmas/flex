from types import SimpleNamespace

from flex.cli import _resolve_module_surface


def _args(**values):
    defaults = dict(embed=False, no_embed=False, regen=None, remove=None)
    defaults.update(values)
    return SimpleNamespace(**defaults)


def test_filesystem_routes_to_the_real_mixed_engine():
    assert _resolve_module_surface("filesystem", _args()) == ("filesystem", {})
    assert _resolve_module_surface("filesystem", _args(embed=True)) == ("filesystem", {})


def test_legacy_aliases_are_explicit_capability_filters():
    assert _resolve_module_surface("markdown", _args()) == (
        "filesystem", {"obsidian": False, "_filesystem_file_kinds": ("markdown",)},
    )
    assert _resolve_module_surface("obsidian", _args()) == (
        "filesystem", {"obsidian": True, "_filesystem_file_kinds": ("markdown",)},
    )
    assert _resolve_module_surface("codegraph", _args()) == (
        "filesystem", {"no_embed": True, "_filesystem_file_kinds": ("code",)},
    )
    assert _resolve_module_surface("code", _args()) == _resolve_module_surface(
        "codegraph", _args()
    )
