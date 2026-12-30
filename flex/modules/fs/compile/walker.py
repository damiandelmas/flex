"""Deterministic discovery for mixed filesystem cells.

What is left out by name is one list, in the config (flex/skip.py), and what a
database was made to leave out besides (``--exclude``). Nothing is by size.
"""

from __future__ import annotations

import fnmatch
import os
import unicodedata
from dataclasses import dataclass
from pathlib import Path

from flex import skip
from flex.skip import skipped


MARKDOWN_EXTENSIONS = {".md", ".markdown"}
CODE_EXTENSIONS = {".py", ".js", ".jsx", ".ts", ".tsx", ".mjs", ".cjs"}
# SQL is its own kind so a cell can index saved queries without enabling the
# broad `text` kind (which would also take .env, .json, .yaml, ...).
SQL_EXTENSIONS = {".sql"}
TEXT_EXTENSIONS = {
    ".txt", ".rst", ".mdx", ".json", ".jsonl", ".yaml", ".yml", ".toml",
    ".ini", ".cfg", ".conf", ".csv", ".tsv", ".xml", ".html", ".htm",
    ".css", ".scss", ".sh", ".bash", ".zsh", ".fish",
    ".properties", ".graphql", ".gql", ".proto", ".dockerfile",
}

CONFIG_FILENAMES = {".flexchunk.json", ".flexpresets.json", ".flexrc"}


@dataclass(frozen=True)
class FileEntry:
    root: Path
    path: Path
    rel_path: str
    file_kind: str
    size_bytes: int
    mtime_ns: int

    @property
    def source_id(self) -> str:
        return self.rel_path


def _kind_for(path: Path, size: int) -> str | None:
    if path.name in CONFIG_FILENAMES:
        return None
    suffix = path.suffix.lower()
    if suffix in MARKDOWN_EXTENSIONS:
        return "markdown"
    if suffix in CODE_EXTENSIONS:
        return "code"
    if suffix in SQL_EXTENSIONS:
        return "sql"
    if suffix in TEXT_EXTENSIONS or path.name.lower() in {"dockerfile", "makefile"}:
        return "text"
    try:
        with path.open("rb") as handle:
            sample = handle.read(8192)
    except OSError:
        return None
    if b"\x00" in sample:
        return None
    try:
        sample.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return "text" if sample or size == 0 else None


def _excluded(rel: str, patterns: tuple[str, ...]) -> bool:
    name = rel.rsplit("/", 1)[-1]
    return any(fnmatch.fnmatch(rel, pattern) or fnmatch.fnmatch(name, pattern)
               for pattern in patterns)


def entry_for_path(root: Path, path: Path, *, exclude: tuple[str, ...] = (),
                   skip_names: tuple[str, ...] | None = None) -> FileEntry | None:
    """Validate one path against the same containment and type policy as the walk."""
    root = Path(root).expanduser().resolve()
    candidate = Path(path).expanduser()
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
        stat = resolved.stat()
    except (OSError, ValueError):
        return None
    if not resolved.is_file() or candidate.is_symlink():
        return None
    rel = unicodedata.normalize("NFD", resolved.relative_to(root).as_posix())
    if skipped(rel, skip.names() if skip_names is None else skip_names) or _excluded(rel, tuple(exclude)):
        return None
    kind = _kind_for(resolved, stat.st_size)
    if kind is None:
        return None
    return FileEntry(root, resolved, rel, kind, stat.st_size, stat.st_mtime_ns)


def entries_for_paths(root: Path, paths, *, exclude: tuple[str, ...] = ()) -> tuple[FileEntry, ...]:
    """Resolve an explicit authoritative file set without walking ``root``.

    Unlike :func:`walk_files`, every supplied path is a declaration.  A
    missing, unsupported, excluded, outside-root, or duplicate declaration is
    therefore an error rather than an item to skip.  This is the selection
    seam used by provider-owned cells: neighboring files under
    the same root are never discovered implicitly.
    """
    root = Path(root).expanduser().resolve()
    if not root.is_dir():
        raise ValueError(f"filesystem root is not a readable directory: {root}")

    entries: dict[str, FileEntry] = {}
    failures: list[str] = []
    for raw_path in paths:
        candidate = Path(raw_path).expanduser()
        if not candidate.is_absolute():
            candidate = root / candidate
        entry = entry_for_path(root, candidate, exclude=tuple(exclude))
        if entry is None:
            failures.append(str(raw_path))
            continue
        if entry.source_id in entries:
            failures.append(f"duplicate:{entry.source_id}")
            continue
        entries[entry.source_id] = entry

    if failures:
        raise ValueError(
            "invalid explicit filesystem declaration(s): " + ", ".join(failures)
        )
    return tuple(entries[source_id] for source_id in sorted(entries))


def _extension_rejected(name: str, file_kinds) -> bool:
    """Cheaply reject names whose kind cannot be in ``file_kinds`` (no stat)."""
    suffix = os.path.splitext(name)[1].lower()
    if suffix in MARKDOWN_EXTENSIONS:
        return "markdown" not in file_kinds
    if suffix in CODE_EXTENSIONS:
        return "code" not in file_kinds
    if suffix in SQL_EXTENSIONS:
        return "sql" not in file_kinds
    return "text" not in file_kinds


def walk_files(root: Path, *, exclude: tuple[str, ...] = (),
               file_kinds: tuple[str, ...] | None = None):
    """Yield supported files in stable root-relative order without following links.

    ``file_kinds`` rejects non-matching names by extension before any stat.
    """
    root = Path(root).expanduser().resolve()
    if not root.is_dir():
        raise ValueError(f"filesystem root is not a readable directory: {root}")
    skip_names = skip.names()
    for dirpath, _dirnames, filenames in skip.walk(root, skip_names):
        base = Path(dirpath)
        for name in filenames:
            if file_kinds is not None and _extension_rejected(name, file_kinds):
                continue
            entry = entry_for_path(root, base / name, exclude=tuple(exclude), skip_names=skip_names)
            if entry is not None:
                yield entry
