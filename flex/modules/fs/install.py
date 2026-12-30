"""Install hook for the unified mixed-filesystem compiler."""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path


CLI_NAME = "filesystem"
MODULE_SUMMARY = "compile a mixed folder into one embedded, watched filesystem database"
MODULE = {
    "cell_type": "filesystem",
    "maturity": "stable",
    "auth": "none",
    "description": "Mixed Markdown, code, and text filesystem compiler",
    "views_from": ("filesystem",),
    "presets_from": ("filesystem",),
    "instructions_from": ("filesystem",),
}


def _add_arg(parser, *flags, **kwargs) -> None:
    existing = {option for action in parser._actions for option in action.option_strings}
    if not any(flag in existing for flag in flags):
        parser.add_argument(*flags, **kwargs)


def register_args(parser) -> None:
    _add_arg(parser, "--path", default=None, help="Folder to compile")
    _add_arg(parser, "--name", default=None, help="Database name (default: folder name)")
    _add_arg(parser, "--description", default=None, help="Database description")
    _add_arg(parser, "--obsidian", action="store_true",
             help="flex-wiki: read the folder as an Obsidian vault (known by itself where .obsidian is)")
    _add_arg(parser, "--minimal-presets", action="store_true",
             help="Keep only @orient; use SQL and retrieval primitives for the rest")
    _add_arg(parser, "--exclude", action="append", default=[],
             help="Exclude a path or filename pattern (repeatable)")
    _add_arg(parser, "--no-watch", action="store_true",
             help="Build a static database instead of keeping it current")
    _add_arg(parser, "--no-mcp", action="store_true",
             help="Do not install Claude MCP configuration or Flex skills")
    _add_arg(parser, "--structural", action="store_true",
             help=argparse.SUPPRESS)      # --module filesystem: several folders, no vectors
    _add_arg(parser, "--selection", action="append", default=[], metavar="PATH",
             help=argparse.SUPPRESS)


def _slug(value: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_-]+", "-", value).strip("-").lower() or "filesystem"


def _resolve_root(args) -> Path:
    path_value = getattr(args, "path", None)
    vault_value = getattr(args, "vault", None)
    if path_value and vault_value:
        if Path(path_value).expanduser().resolve() != Path(vault_value).expanduser().resolve():
            raise SystemExit("filesystem: --path and --vault identify different roots")
    value = path_value or vault_value
    if not value:
        raise SystemExit("filesystem: --path is required")
    root = Path(value).expanduser().resolve()
    if not root.is_dir():
        raise SystemExit(f"filesystem: not a readable directory: {root}")
    return root


def configure_runtime(cell_name: str, args, console, skills=("flex",)) -> None:
    """Start what keeps a new database current and lets an agent ask it."""
    from flex.cli import (
        _install_claude_assets, _install_launchd, _install_systemd,
        _patch_claude_json, _runtime_setup_enabled,
        _start_services_direct, _verify_services,
    )

    install_mcp = not getattr(args, "no_mcp", False)
    if not _runtime_setup_enabled():
        console.print("  runtime             [dim]externally managed[/dim]")
        console.print(
            f"  Query               [bold]flex search --database {cell_name} \"@orient\"[/bold]"
        )
        return
    if install_mcp:
        _install_claude_assets(skills)
    if sys.platform != "win32":
        _install_systemd() or _install_launchd()
        time.sleep(1)
        worker_ok, mcp_ok = _verify_services()
        if not worker_ok or not mcp_ok:
            _start_services_direct()
    if install_mcp:
        _patch_claude_json()
    else:
        console.print("  MCP                 [yellow]not configured (--no-mcp)[/yellow]")
    console.print(
        f"  Query               [bold]flex search --database {cell_name} \"@orient\"[/bold]"
    )


def run(args, console) -> None:
    """Create, populate, register, and teach one mixed filesystem cell."""
    from flex.modules.fs.compile.schema import (
        FILESYSTEM_SCHEMA_DDL, ensure_document_vector_contract,
        validate_document_profile,
    )
    from flex.modules.fs.compile.worker import reconcile_cell
    from flex.registry import resolve_cell
    from flex.retrieve.embeddings import set_active_model
    from flex.sdk import create, register

    root = _resolve_root(args)
    wiki = getattr(args, "_profile", None) == "wiki"
    label = "flex-wiki" if wiki else "filesystem"
    structural = bool(getattr(args, "structural", False))
    if structural:
        from flex.modules.fs.compile.structural import install_cell

        selections = [root, *[Path(value).expanduser().resolve()
                              for value in getattr(args, "selection", ())]]
        name = getattr(args, "name", None) or _slug(root.name)
        if resolve_cell(name) is not None:
            raise SystemExit(
                f"filesystem: database {name!r} already exists; choose --name for a new database"
            )
        lifecycle = "static" if getattr(args, "no_watch", False) else "watch"
        description = (getattr(args, "description", None)
                       or f"{name} — structural filesystem union of {len(selections)} root(s)")
        indexed, _deleted = install_cell(
            name, description, selections, lifecycle=lifecycle,
            exclude=list(getattr(args, "exclude", None) or ()),
        )
        console.print(f"  filesystem structural  [green]{indexed} files[/green]")
        console.print("  embeddings              [yellow]off[/yellow]")
        configure_runtime(name, args, console)
        return
    if getattr(args, "embed", False) and getattr(args, "no_embed", False):
        raise SystemExit(f"{label}: --embed and --no-embed conflict")
    embed_enabled = not bool(getattr(args, "no_embed", False))
    if embed_enabled and not getattr(args, "_model_ok", True):
        raise SystemExit(
            f"{label}: the Nomic model is unavailable; rerun `flex init` online "
            "or choose --no-embed"
        )
    name = getattr(args, "name", None) or _slug(root.name)
    if resolve_cell(name) is not None:
        raise SystemExit(
            f"{label}: database {name!r} already exists; choose --name for a new database"
        )
    description = getattr(args, "description", None) or (
        f"{name} — Markdown at {root}" if wiki else f"{name} — filesystem at {root}")
    obsidian = bool(getattr(args, "obsidian", False))
    exclude = list(getattr(args, "exclude", None) or [])
    kinds_value = getattr(args, "_filesystem_file_kinds", None)
    file_kinds = tuple(kinds_value) if kinds_value else None
    lifecycle = "static" if getattr(args, "no_watch", False) else "watch"
    minimal_presets = bool(getattr(args, "minimal_presets", False))

    db = create(name, description, cell_type="filesystem", schema=FILESYSTEM_SCHEMA_DDL)
    if wiki:
        from flex.modules.wiki.schema import WIKI_SCHEMA_DDL
        db.executescript(WIKI_SCHEMA_DDL)
    db_path = Path(db.execute("PRAGMA database_list").fetchone()[2])
    try:
        metadata = {
            "profile": "wiki" if wiki else "filesystem",
            "cell_type": "filesystem",
            "source_path": str(root),
            "selections": json.dumps([str(root)]),
            "exclude": json.dumps(exclude),
            "obsidian": "true" if obsidian else "false",
            "embed": "true" if embed_enabled else "false",
            "lifecycle": lifecycle,
        }
        if file_kinds:
            metadata["file_kinds"] = json.dumps(list(file_kinds))
        for key, value in metadata.items():
            db.execute("INSERT OR REPLACE INTO _meta(key,value) VALUES(?,?)", (key, value))
        if embed_enabled:
            set_active_model(db, "nomic-v1.5-fp32", 256)
            db.execute(
                "INSERT OR REPLACE INTO _meta(key,value) VALUES('embedding_model',?)",
                ("nomic-embed-text-v1.5-fp32",),
            )
            db.execute("INSERT OR REPLACE INTO _meta VALUES('embedding_dim','768')")
            ensure_document_vector_contract(db)
        db.commit()

        stats = reconcile_cell(
            db, root, obsidian=obsidian, exclude=exclude, file_kinds=file_kinds,
            process_cache={}, defer_wikilinks=True,
        )
        validate_document_profile(
            db,
            require_embeddings=embed_enabled,
            expected_model="nomic-v1.5-fp32" if embed_enabled else None,
            expected_model_fingerprint=(
                "nomic-embed-text-v1.5-fp32" if embed_enabled else None
            ),
            expected_storage_dim=768 if embed_enabled else None,
            expected_serve_dim=256 if embed_enabled else None,
        )
        sources = db.execute("SELECT COUNT(*) FROM _raw_sources").fetchone()[0]
        chunks = db.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
        presets = Path(__file__).resolve().parent / "stock" / "presets"
        if wiki:
            from flex.modules.wiki.schema import install_views
            presets = Path(__file__).resolve().parents[1] / "wiki" / "stock" / "presets"
            install_views(db)
        register(
            db, name, description, cell_type="filesystem",
            presets_dirs=[presets], lifecycle=lifecycle,
            watch_path=None if lifecycle == "static" else str(root),
            watch_pattern="**/*" if lifecycle == "watch" else None,
        )
        if wiki:
            from flex.manage.install_presets import retire
            retire(db, ("bridges", "genealogy", "health"), "not for a wiki")
        if minimal_presets:
            db.execute("DELETE FROM _presets WHERE name <> 'orient'")
            db.commit()
    except Exception:
        db.close()
        try:
            db_path.unlink()
        except OSError:
            pass
        raise
    db.close()

    console.print(
        f"  flex-wiki           [green]{sources} pages, {chunks} sections[/green]" if wiki else
        f"  filesystem          [green]{sources} files, {chunks} chunks[/green]"
    )
    console.print(
        f"  embeddings          {'[green]Nomic fp32 @ serve-256[/green]' if embed_enabled else '[yellow]off[/yellow]'}"
    )
    if obsidian:
        console.print("  Obsidian            [green]enabled for Markdown files[/green]")
    configure_runtime(name, args, console, ("flex", "flex:wiki") if wiki else ("flex",))
