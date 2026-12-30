"""Discover the intentional repository corpus for canonical Flex Code.

Selection is the union of the repositories given by path and the ``repo.json``
declarations. Filesystem-wide Git discovery is not an ingestion source. Duplicate declarations are retained while repository roots
are indexed once.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
from dataclasses import dataclass
from pathlib import Path


REPO_MANIFEST_RELATIVE = Path(".context/about/repo.json")


@dataclass(frozen=True)
class RepositorySpec:
    """One canonical build root selected from intentional declarations."""

    repo_id: str
    manifest_path: Path
    root_path: Path
    exists: bool


@dataclass(frozen=True)
class RepositoryDeclaration:
    declaration_id: str
    repo_id: str
    source_kind: str
    source_ref: str
    declared_path: str
    root_path: Path
    exists: bool
    resolution_state: str
    admission_state: str
    reason: str


@dataclass(frozen=True)
class RepositoryInventory:
    repositories: tuple[RepositorySpec, ...]
    declarations: tuple[RepositoryDeclaration, ...]


def declarations_root(value: str | Path | None) -> Path | None:
    """The folder of declarations; None when repositories were only given by path."""
    return Path(value).expanduser().resolve() if value and str(value) else None


def _place_id(manifest_path: Path, places_root: Path) -> str:
    try:
        place = manifest_path.parent.parent.parent.relative_to(places_root)
        return place.as_posix()
    except ValueError:
        return manifest_path.parent.parent.parent.name


def _resolve_declared_path(value: object, manifest_path: Path) -> Path | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = Path(value).expanduser()
    if not raw.is_absolute():
        raw = manifest_path.parent.parent.parent / raw
    return raw.resolve()


def _declared_paths(payload: object) -> list[object]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in ("repos", "repositories", "paths", "roots"):
            value = payload.get(key)
            if isinstance(value, list):
                return value
        path = payload.get("path")
        return [path] if path is not None else []
    return []


def discover(places_root: str | Path) -> list[RepositorySpec]:
    """Compatibility surface: every declaration, duplicates included."""
    root = Path(places_root).expanduser().resolve()
    if not root.is_dir():
        return []

    specs: list[RepositorySpec] = []
    for manifest in sorted(root.rglob(REPO_MANIFEST_RELATIVE.name)):
        if manifest.parent.name != "about" or manifest.parent.parent.name != ".context":
            continue
        try:
            payload = json.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
        place_id = _place_id(manifest, root)
        declared_values = _declared_paths(payload)
        for index, value in enumerate(declared_values):
            declared = _resolve_declared_path(value, manifest)
            if declared is None:
                continue
            suffix = "" if len(declared_values) == 1 else f"#{index}"
            repo_id = f"{place_id}{suffix}" if place_id else f"repo{suffix}"
            specs.append(RepositorySpec(repo_id, manifest, declared, declared.is_dir()))
    return specs


def _declaration_id(*parts: object) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(str(part).encode("utf-8", "surrogateescape"))
        digest.update(b"\0")
    return f"decl:{digest.hexdigest()}"


def _git_root(path: Path) -> Path | None:
    if not path.is_dir():
        return None
    try:
        result = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "--show-toplevel"],
            capture_output=True, text=True, check=False, timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode:
        return None
    try:
        return Path(result.stdout.strip()).resolve()
    except OSError:
        return None


def _free_id(name: str, taken: set[str]) -> str:
    """``name``, or ``name-2`` and so on when another repository has it."""
    candidate, number = name, 1
    while candidate in taken:
        number += 1
        candidate = f"{name}-{number}"
    return candidate


def discover_inventory(
    places_root: str | Path | None,
    *,
    paths: tuple[str, ...] = (),
) -> RepositoryInventory:
    """Build the bounded intentional corpus; never recursively discover Git repos."""
    root = declarations_root(places_root)
    manifest_specs = discover(root) if root else []
    declarations_by_root: dict[Path, list[RepositoryDeclaration]] = {}

    # These declarations remain admitted even when missing or non-Git: that is
    # existing Flex Code behavior and an explicit repo.json selection.
    for spec in manifest_specs:
        declared = str(spec.root_path)
        declaration = RepositoryDeclaration(
            declaration_id=_declaration_id("repo.json", spec.repo_id, declared),
            repo_id=spec.repo_id,
            source_kind="repo.json",
            source_ref=f"{spec.manifest_path}#{spec.repo_id}",
            declared_path=declared,
            root_path=spec.root_path,
            exists=spec.exists,
            resolution_state="resolved" if spec.exists else "missing",
            admission_state="admitted",
            reason="declared in a repo.json",
        )
        declarations_by_root.setdefault(spec.root_path, []).append(declaration)

    # Repositories given with --path, in the order they were given, so that a
    # later one never takes the name of an earlier one.
    taken = {spec.repo_id for spec in manifest_specs}
    for raw in paths:
        resolved = Path(raw)
        existing = declarations_by_root.get(resolved, [])
        repo_id = existing[0].repo_id if existing else _free_id(resolved.name or "repo", taken)
        taken.add(repo_id)
        exists = resolved.is_dir()
        declarations_by_root.setdefault(resolved, []).append(RepositoryDeclaration(
            declaration_id=_declaration_id("path", raw),
            repo_id=repo_id,
            source_kind="path",
            source_ref=raw,
            declared_path=raw,
            root_path=resolved,
            exists=exists,
            resolution_state="resolved" if exists else "missing",
            admission_state="admitted",
            reason="given with --path",
        ))

    repositories: list[RepositorySpec] = []
    declarations: list[RepositoryDeclaration] = []
    for repo_root, root_declarations in sorted(
        declarations_by_root.items(), key=lambda item: str(item[0])
    ):
        ordered = sorted(
            root_declarations,
            key=lambda item: (item.source_kind != "repo.json", item.source_ref),
        )
        declarations.extend(ordered)
        admitted = [item for item in ordered if item.admission_state == "admitted"]
        if not admitted:
            continue
        canonical = admitted[0]
        source_path = (canonical.source_ref if canonical.source_kind == "path"
                       else canonical.source_ref.split("#", 1)[0])
        repositories.append(RepositorySpec(
            canonical.repo_id,
            Path(source_path),
            repo_root,
            repo_root.is_dir(),
        ))
    return RepositoryInventory(tuple(repositories), tuple(declarations))


def manifest_signature(places_root: str | Path | None, paths: tuple[str, ...] = ()) -> str:
    """Hash the intentional declaration set."""
    root = declarations_root(places_root)
    digest = hashlib.sha256()
    for raw in paths:
        digest.update(b"path\0" + raw.encode("utf-8", "surrogateescape") + b"\0")
    for manifest in sorted(root.rglob(REPO_MANIFEST_RELATIVE.name)) if root and root.is_dir() else []:
        if manifest.parent.name != "about" or manifest.parent.parent.name != ".context":
            continue
        try:
            digest.update(str(manifest.relative_to(root)).encode())
            digest.update(b"\0")
            digest.update(manifest.read_bytes())
            digest.update(b"\0")
        except OSError:
            continue
    return f"sha256:{digest.hexdigest()}"
