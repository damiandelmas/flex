"""Install flex-wiki: one folder of Markdown as one database."""

from __future__ import annotations

from pathlib import Path

CLI_NAME = "flex-wiki"
MODULE_SUMMARY = "compile a folder of Markdown into its own database: pages, sections, links and tags"
MODULE = {
    "cell_type": "flex-wiki",
    "maturity": "experimental",
    "auth": "none",
    "description": "Folders of Markdown",
    "presets_from": ("wiki",),
    "skill": "flex:wiki",
}


def register_args(parser) -> None:
    from flex.modules.fs.install import register_args as filesystem_args

    filesystem_args(parser)


def run(args, console) -> None:
    from flex.modules.code.unified import source_files
    from flex.modules.fs.compile.walker import walk_files
    from flex.modules.fs.install import run as compile_folder

    from .schema import PROFILE

    value = getattr(args, "path", None)
    if not value:
        raise SystemExit("flex-wiki: name a folder with --path")
    root = Path(value).expanduser().resolve()
    if not root.is_dir():
        raise SystemExit(f"flex-wiki: not a folder: {root}")
    if getattr(args, "structural", False):
        raise SystemExit("flex-wiki: --structural is not for a wiki; use --no-embed")
    exclude = tuple(getattr(args, "exclude", None) or ())
    if next(walk_files(root, exclude=exclude, file_kinds=("markdown",)), None) is None:
        raise SystemExit(f"flex-wiki: no Markdown files in {root}")

    args._profile = PROFILE
    args._filesystem_file_kinds = ("markdown",)
    args.obsidian = bool(getattr(args, "obsidian", False)) or (root / ".obsidian").is_dir()
    compile_folder(args, console)
    skipped = len(source_files(root))
    if skipped:
        console.print(f"  skipped             {skipped} code file{'s' if skipped != 1 else ''}: "
                      "use flex-code for those")
