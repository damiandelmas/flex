"""What flex does not read: one list, the setting ``skip`` in the registry.

    {"everywhere": [".git", ...], "code": ["build", ...]}

A name, or a pattern such as ``*.min.js``, leaves out every folder and file so
called. ``everywhere`` holds for all databases; ``code`` adds what is left out of
code databases only. Nothing else in flex skips a file by its name or size.

``DEFAULT`` is the list until another is set; ``setting_names`` shows it. Only
tools write in these folders. A name that is also a word does not belong under
``everywhere``.
"""

from __future__ import annotations

import fnmatch
import os

DEFAULT = {
    "everywhere": [
        ".git", ".hg", ".svn", ".obsidian", ".trash", ".cache", ".idea", ".vscode",
        ".mypy_cache", ".pytest_cache", ".ruff_cache", ".tox", ".next", ".nuxt",
        ".turbo", ".svelte-kit", "__pycache__", "node_modules", "venv", ".venv",
        "site-packages",
        # Where keys and passwords are kept.
        ".env", ".env.*", "*.env", "*.pem", "*.key", "*.p12", "*.pfx", ".ssh", ".aws", ".gnupg", ".netrc", ".npmrc", ".pypirc",
        "id_rsa", "id_ed25519", "credentials.json",
    ],
    "code": [
        ".worktrees", "build", "dist", "out", "target", "coverage", "_next",
        ".output", ".wrangler", "*.min.js", "*.min.css",
    ],
}


def names(kind: str = "") -> tuple[str, ...]:
    """The names and patterns skipped, for all databases or also for one kind."""
    from flex import settings
    lists = settings.get("skip")
    return tuple(dict.fromkeys([*lists.get("everywhere", ()), *(lists.get(kind, ()) if kind else ())]))


def skipped(rel: str, patterns) -> bool:
    """Whether any folder of a relative path, or the file itself, is so called."""
    plain, globs = _sorted(tuple(patterns))
    parts = rel.split("/")
    return not plain.isdisjoint(parts) or any(
        fnmatch.fnmatchcase(part, glob) for glob in globs for part in parts)


def _sorted(patterns, _seen={}):
    if patterns not in _seen:
        globs = tuple(p for p in patterns if any(c in p for c in "*?["))
        _seen[patterns] = (frozenset(patterns) - set(globs), globs)
    return _seen[patterns]


def walk(root, patterns):
    """os.walk without following links, never entering a skipped folder."""
    for folder, folders, files in os.walk(root, followlinks=False):
        folders[:] = sorted(f for f in folders if not skipped(f, patterns))
        yield folder, folders, sorted(f for f in files if not skipped(f, patterns))
