"""Install Flex Code over the repositories you name."""

from __future__ import annotations

import os
import sqlite3
from contextlib import closing
from pathlib import Path


CLI_NAME = "flex-code"
MODULE_SUMMARY = (
    "compile the repositories you name into one Flex Code database"
)
MODULE = {
    "cell_type": "flex-code",
    "maturity": "beta",
    "license_intent": "MIT",
    "release_posture": "packaged core module",
    "lifecycle": "watch",
    "description": (
        "One SQL-native Flex Code projection over intentional repository roots: "
        "what each definition calls, and what calls it."
    ),
    "auth": "none required",
    "skill": "flex:code",
    "refresh_module": "flex.modules.code.refresh",
    "query_examples": (
        "@orient",
        "@map repo=REPO",
        "@skeleton file=PATH repo=REPO",
        "@callers symbol=NAME repo=REPO",
        "@blast paths='[\"src/app.py\"]' repo=REPO",
        "@graph repo=REPO",
        "SELECT * FROM code_objects LIMIT 20",
        "SELECT * FROM code_relations WHERE relation_type='CALLS'",
    ),
}


def _add_arg(parser, *flags, **kwargs) -> None:
    existing = {item for action in parser._actions for item in action.option_strings}
    if not any(flag in existing for flag in flags):
        parser.add_argument(*flags, **kwargs)


def _default_places_root() -> Path | None:
    configured = os.environ.get("FLEX_CODE_DECLARATIONS")
    return Path(configured).expanduser() if configured else None


def register_args(parser) -> None:
    _add_arg(
        parser,
        "--path",
        default=None,
        help="Repository or folder to compile (flex-code: run it again to add another)",
    )
    _add_arg(
        parser,
        "--declarations",
        default=None,
        help="flex-code: a folder whose .context/about/repo.json files name many repositories "
             "(or FLEX_CODE_DECLARATIONS)",
    )
    _add_arg(parser, "--name", default=None,
             help="Database name (flex-code always has its own)")


def _known(cell: Path | None) -> tuple[str | None, tuple[str, ...]]:
    """What the database already covers: its folder of declarations, and the repositories given by path."""
    from .unified import repository_paths

    if cell is None or not Path(cell).is_file():
        return None, ()
    with closing(sqlite3.connect(f"file:{Path(cell).resolve()}?mode=ro", uri=True)) as db:
        try:
            row = db.execute("SELECT value FROM _meta WHERE key='manifest_root'").fetchone()
        except sqlite3.OperationalError:
            row = None
    return (row[0] or None) if row else None, repository_paths(cell)


def _repository(value: str) -> Path:
    """The repository --path names, or a plain word on why it cannot be read."""
    from .manifest import _git_root, discover
    from .unified import source_files

    path = Path(value).expanduser().resolve()
    if not path.is_dir():
        raise SystemExit(f"flex-code: not a folder: {path}")
    if _git_root(path) != path and discover(path):
        raise SystemExit(
            f"flex-code: {path} holds repo.json files that name repositories; use --declarations for it")
    if not source_files(path):
        raise SystemExit(f"flex-code: no code files that flex-code reads in {path}")
    return path


def _markdown_skipped(path: Path) -> int:
    from flex import skip

    from .unified import without_ignored

    return len(without_ignored(path, (
        Path(folder) / name
        for folder, _folders, names in skip.walk(path, skip.names("code"))
        for name in names if name.lower().endswith((".md", ".markdown", ".mdx")))))


def run(args, console) -> None:
    from flex.modules.fs.install import configure_runtime
    from flex.registry import CELLS_DIR, mark_refresh_committed, register_cell, resolve_cell

    from . import scip
    from .manifest import declarations_root
    from .unified import UNIFIED_CELL_NAME, build_unified, source_plan

    requested_name = getattr(args, "name", None)
    if requested_name and requested_name != UNIFIED_CELL_NAME:
        raise SystemExit(
            f"flex-code: custom database names are disabled; use {UNIFIED_CELL_NAME!r}"
        )

    CELLS_DIR.mkdir(parents=True, exist_ok=True)
    existing = resolve_cell(UNIFIED_CELL_NAME)
    cell = existing or (CELLS_DIR / f"{UNIFIED_CELL_NAME}.db")

    # What is already covered stays covered: --path adds to it.
    known_root, paths = _known(existing)
    path_value = getattr(args, "path", None)
    added = _repository(path_value) if path_value else None
    if added is not None and str(added) not in paths:
        paths = (*paths, str(added))
    places_root = declarations_root(
        getattr(args, "declarations", None) or known_root or _default_places_root())
    if places_root is None and not paths:
        raise SystemExit("flex-code: name a repository with --path")
    if places_root is not None and not places_root.is_dir():
        raise SystemExit(f"flex-code: the folder of declarations does not exist: {places_root}")

    plan = source_plan(places_root, paths)
    if not plan["inventory"].repositories:
        raise SystemExit(
            f"flex-code: no intentional code repository declarations under {places_root}"
        )
    missing = scip.install()
    if missing:
        console.print(f"  links              [yellow]calls are known by name only: {missing}[/yellow]")
    else:
        console.print("  links              reading the code, then linking its calls: this can take minutes")
    stats = build_unified(places_root, cell, plan=plan)

    # Registration is deliberately after the staged publication.  If registry
    # metadata cannot be updated, the previous registered cell remains intact
    # and the newly published path is still recoverable for an operator.
    watched = places_root or Path(paths[0])
    register_cell(
        UNIFIED_CELL_NAME,
        cell,
        cell_type=MODULE["cell_type"],
        description=MODULE["description"],
        corpus_path=watched,
        lifecycle="watch",
        refresh_module=MODULE["refresh_module"],
        watch_path=watched,
        watch_pattern="**/*",
        active=True,
        publish=True,
    )
    mark_refresh_committed(
        UNIFIED_CELL_NAME,
        source_signature=stats["projection_signature"],
    )
    console.print(
        f"  flex-code          [green]{stats['repositories']} repositories, "
        f"{stats['objects']} objects, {stats['relations']} exact relations, watched[/green]"
    )
    skipped = _markdown_skipped(added) if added is not None else 0
    if skipped:
        console.print(f"  skipped            {skipped} Markdown file{'s' if skipped != 1 else ''}: "
                      "use flex-wiki for those")
    configure_runtime(UNIFIED_CELL_NAME, args, console, ("flex", MODULE["skill"]))
