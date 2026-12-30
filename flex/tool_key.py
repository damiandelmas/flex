"""The key a program shows to ask the flex tool, kept in a file that only its owner can read.

The tool listens on this computer alone, but every person signed in to a computer can reach its local addresses. Setup
makes the key and gives it to Claude Code with the tool's address. A flex that has no key file asks for none.
"""
from __future__ import annotations

import hmac
import os
import secrets
from pathlib import Path


def path() -> Path:
    from flex.registry import FLEX_HOME
    return FLEX_HOME / "tool-key"


def read() -> str | None:
    try:
        return path().read_text(encoding="ascii").strip() or None
    except FileNotFoundError:
        return None


def make() -> str:
    """The key, made where there is none."""
    if key := read():
        return key
    path().parent.mkdir(parents=True, exist_ok=True)
    path().unlink(missing_ok=True)      # an empty one
    with os.fdopen(os.open(path(), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="ascii") as file:
        file.write(secrets.token_urlsafe(32) + "\n")
    return read()


def headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"} if (key := read()) else {}


def shown(authorization: bytes | None) -> bool:
    """Whether a request may ask: it shows the key, or there is none to show."""
    key = read()
    return key is None or hmac.compare_digest(authorization or b"", f"Bearer {key}".encode("ascii"))
