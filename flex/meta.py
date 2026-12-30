"""Attach registered cells, read-only, for SQL run while a projection is compiled.

A leading ``ATTACH`` prelude names the cells. Queries go to flexSQL, whose
launcher does the same for them.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import sqlite3
from typing import Iterable
import uuid

from flex import registry


_ALIAS_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_RESERVED_ALIASES = frozenset({"main", "temp"})
_WORLD_OBJECT_NAMESPACE = uuid.UUID("6e8dd3b8-a72f-5e22-92d2-cc11e96ad43f")


@dataclass(frozen=True)
class Attachment:
    cell_name: str
    alias: str
    path: Path


class _MalformedAttach(ValueError):
    pass


def flex_world_id(cell_id: str, native_id: str) -> str:
    """Return the stable world coordinate for one cell-native object."""
    cell_id = str(cell_id or "")
    native_id = str(native_id or "")
    if not cell_id or not native_id:
        raise ValueError("world object identity requires cell_id and native_id")
    return str(uuid.uuid5(_WORLD_OBJECT_NAMESPACE, cell_id + "\0" + native_id))


def _skip_trivia(sql: str, offset: int) -> int:
    """Skip SQL whitespace and comments without interpreting their contents."""
    length = len(sql)
    while offset < length:
        if sql[offset].isspace():
            offset += 1
            continue
        if sql.startswith("--", offset):
            newline = sql.find("\n", offset + 2)
            return length if newline < 0 else _skip_trivia(sql, newline + 1)
        if sql.startswith("/*", offset):
            end = sql.find("*/", offset + 2)
            return length if end < 0 else _skip_trivia(sql, end + 2)
        break
    return offset


def _keyword_at(sql: str, offset: int, keyword: str) -> int | None:
    end = offset + len(keyword)
    if sql[offset:end].upper() != keyword:
        return None
    if end < len(sql) and (sql[end].isalnum() or sql[end] == "_"):
        return None
    return end


def _quoted_value(sql: str, offset: int) -> tuple[str, int]:
    if offset >= len(sql) or sql[offset] not in {"'", '"'}:
        raise _MalformedAttach("expected a quoted registered database name")
    quote = sql[offset]
    offset += 1
    value: list[str] = []
    while offset < len(sql):
        char = sql[offset]
        if char == quote:
            if offset + 1 < len(sql) and sql[offset + 1] == quote:
                value.append(quote)
                offset += 2
                continue
            if not value:
                raise _MalformedAttach("registered database name cannot be empty")
            return "".join(value), offset + 1
        value.append(char)
        offset += 1
    raise _MalformedAttach("unterminated registered database name")


def _parse_attach(sql: str, offset: int) -> tuple[tuple[str, str] | None, int]:
    """Parse one ATTACH statement at *offset* or report that none starts there."""
    after_attach = _keyword_at(sql, offset, "ATTACH")
    if after_attach is None:
        return None, offset

    offset = _skip_trivia(sql, after_attach)
    after_database = _keyword_at(sql, offset, "DATABASE")
    if after_database is not None:
        offset = _skip_trivia(sql, after_database)

    cell_name, offset = _quoted_value(sql, offset)
    offset = _skip_trivia(sql, offset)
    after_as = _keyword_at(sql, offset, "AS")
    if after_as is None:
        raise _MalformedAttach("expected AS after registered database name")

    offset = _skip_trivia(sql, after_as)
    alias_match = re.match(r"[A-Za-z_][A-Za-z0-9_]*", sql[offset:])
    if alias_match is None:
        raise _MalformedAttach("expected an ASCII SQL alias")
    alias = alias_match.group(0)
    offset += len(alias)

    # The alias must end where an identifier ends (``bad-alias`` is not alias
    # ``bad``).  What follows it is the executor's to read: a query form the
    # executor accepts (VALUES, a preset, a bare keyword()) is not refused
    # here, and read-only authority is the attach and the authorizer's.
    if offset < len(sql) and not (
        sql[offset].isspace() or sql[offset] == ";"
        or sql.startswith(("--", "/*"), offset)
    ):
        raise _MalformedAttach("expected ';' or a query after SQL alias")
    after_alias = _skip_trivia(sql, offset)
    if after_alias < len(sql) and sql[after_alias] == ";":
        offset = after_alias + 1
    else:
        offset = after_alias
    return (cell_name, alias), offset


def _parse_prelude(sql: str) -> tuple[list[tuple[str, str]], str, str | None]:
    offset = _skip_trivia(sql, 0)
    parsed: list[tuple[str, str]] = []
    try:
        while offset < len(sql):
            item, next_offset = _parse_attach(sql, offset)
            if item is None:
                break
            parsed.append(item)
            offset = _skip_trivia(sql, next_offset)
    except _MalformedAttach as exc:
        return [], sql, f"Invalid ATTACH prelude: {exc}"

    if not parsed:
        return [], sql, None
    return parsed, sql[offset:].strip(), None


def _resolve_attachments(
    requested: list[tuple[str, str]],
    *,
    explicit_cells: Iterable[str],
    available_cells: Iterable[str],
    existing_aliases: Iterable[str],
) -> tuple[list[Attachment], str | None]:
    allowed = set(explicit_cells)
    available = sorted(set(available_cells))
    used_aliases = {alias.casefold() for alias in existing_aliases}
    used_aliases.update(_RESERVED_ALIASES)
    resolved: list[Attachment] = []

    for cell_name, alias in requested:
        alias_key = alias.casefold()
        if _ALIAS_RE.fullmatch(alias) is None:
            return [], f"Invalid ATTACH alias: '{alias}'"
        if alias_key in used_aliases:
            return [], f"Duplicate or reserved ATTACH alias: '{alias}'"
        used_aliases.add(alias_key)

        if allowed and cell_name not in allowed:
            return [], (
                f"Database not allowed by --database: '{cell_name}'. "
                f"Allowed: {sorted(allowed)}"
            )
        metadata = registry.get_cell_metadata(cell_name)
        if not metadata or not metadata.get("active", 1):
            return [], (
                f"Unknown or inactive database: '{cell_name}'. "
                f"Available: {available}"
            )
        path = registry.resolve_cell(cell_name)
        if path is None:
            return [], f"Unknown database: '{cell_name}'. Available: {available}"
        path = Path(path)
        if not path.exists():
            return [], f"Database path not found on disk: {path}"
        resolved.append(Attachment(cell_name, alias, path))
    return resolved, None


def attach_registered_cells(
    db: sqlite3.Connection,
    sql: str,
    *,
    explicit_cells: Iterable[str] = (),
    available_cells: Iterable[str] = (),
) -> tuple[str, str | None]:
    """Attach a leading registered-cell prelude and return remaining SQL.

    Every request is parsed and resolved before any database is attached.  If
    SQLite rejects an attachment after validation, attachments created by this
    call are detached before the error is returned.
    """
    requested, remaining, error = _parse_prelude(sql)
    if error or not requested:
        return sql if error else remaining, error

    existing_aliases = [row[1] for row in db.execute("PRAGMA database_list")]
    attachments, error = _resolve_attachments(
        requested,
        explicit_cells=explicit_cells,
        available_cells=available_cells,
        existing_aliases=existing_aliases,
    )
    if error:
        return sql, error

    attached: list[str] = []
    try:
        for item in attachments:
            uri = f"{item.path.resolve().as_uri()}?mode=ro"
            db.execute(f'ATTACH DATABASE ? AS "{item.alias}"', (uri,))
            attached.append(item.alias)
    except sqlite3.DatabaseError as exc:
        for alias in reversed(attached):
            try:
                db.execute(f'DETACH DATABASE "{alias}"')
            except sqlite3.DatabaseError:
                pass
        return sql, f"ATTACH failed for '{item.cell_name}': {exc}"

    return remaining, None
