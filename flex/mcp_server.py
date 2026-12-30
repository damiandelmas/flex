#!/usr/bin/env python3
"""
Flex MCP server: one tool, which hands each query to flexSQL.

It says which databases there are, checks that a call may reach the one it names,
and passes the query on with its parameters, its scope and its caller. It holds
no search: the launcher (flexsql/sqlite3) answers every query and decides what it may do; this passes it on.

Usage:
    python -m flex.serve                               # stdio (Claude Code)
    python -m flex.serve --http --port 7134             # streamable HTTP
    python -m flex.serve --database claude_code --database my_data # several
"""

import asyncio
import hashlib
import json
import os
import shutil
import re
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

from mcp.server.lowlevel import Server
import mcp.types as types

from flex import limits, portable
from flex.core import get_meta, open_cell_readonly
from flex.runtime_context import environment_from_request_metadata
from flex import registry as registry_module
from flex.flexsql import LAUNCHER as _FLEXSQL_LAUNCHER, command as _flexsql_command
from flex.registry import (
    resolve_cell as registry_resolve,
    discover_cells as registry_discover,
    get_cell_metadata as registry_cell_metadata,
)

# ============================================================
# Configuration
# ============================================================

def _declared_limit(name: str, cast=float):
    """A limit the operator declared in the environment, else None.

    Every mechanism limit in this server is a declared value on the thing it
    governs and is unlimited unless set.  An unset variable, an empty one, or
    zero all mean "no limit".  A value that cannot be read is an error, never
    a silent fall-back to some other number.
    """
    if name in limits.SETTINGS:
        # Resource values carry a declared default, stated in flex/limits.py
        # and docs/engine-contract.md; the environment overrides it, 0 = none.
        return limits.declared(name)
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    try:
        value = cast(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number, got {raw!r}") from None
    return value if value > 0 else None


# ============================================================
# Cell Management
# ============================================================

# Known cells (just names, for instructions). Populated at startup + lazily.
_known_cells: set[str] = set()
_explicit_cells: set[str] = set()  # cells explicitly requested via --cell

_warmup_lock = threading.Lock()
_warmup_state = {
    'status': 'idle',
    'total': 0,
    'completed': 0,
    'current': None,
    'cells': [],
    'errors': [],
    'started_at': None,
    'completed_at': None,
}


def _set_warmup_state(**updates):
    with _warmup_lock:
        _warmup_state.update(updates)


def get_warmup_state() -> dict:
    """Warm-up status, kept for health reporting: there is nothing to warm."""
    with _warmup_lock:
        state = dict(_warmup_state)
        state['cells'] = list(state.get('cells') or [])
        state['errors'] = list(state.get('errors') or [])
    state['vec_cached_cells'] = []
    state['vec_cached_count'] = 0
    return state


def discover_cells() -> list[str]:
    """Discover current cells, excluding the retired static skill mirror."""
    return [
        name for name in registry_discover()
        if (registry_cell_metadata(name) or {}).get("cell_type") != "instructions"
    ]


_unresolvable_logged: set[str] = set()


def _skip_unavailable_cell(name: str, reason: str) -> None:
    """Drop an unusable cell from discovery and log it once."""
    _known_cells.discard(name)
    if name not in _unresolvable_logged:
        _unresolvable_logged.add(name)
        print(f"[flex-mcp] Skipping database '{name}': {reason}", file=sys.stderr)


def _db_path(name: str) -> Path:
    p = registry_resolve(name)
    if p is None:
        raise FileNotFoundError(f"Database '{name}' not found in registry")
    return p


def _open_query_cell(path: Path) -> sqlite3.Connection:
    """Open a cell for MCP reads, tolerating read-only sandboxes."""
    return open_cell_readonly(path)


@contextmanager
def get_cell(name: str):
    """Open a fresh read-only connection to a cell, to describe it or to check it can be reached.

    Yields None when the cell is unknown, inactive, outside --cell or unusable.
    Queries do not run on it: flexSQL answers them.
    """
    # If cells were explicitly selected, reject requests for other cells
    if _explicit_cells and name not in _explicit_cells:
        yield None
        return

    metadata = registry_cell_metadata(name)
    if not metadata or not metadata.get("active", 1):
        yield None
        return
    if metadata.get("cell_type") == "instructions":
        # Older installations may retain instructions.db on disk.  It is an
        # obsolete copied skill, not a current query cell; preserve the file
        # recoverably but never present it as a second authority.
        yield None
        return

    # An active cell whose path the registry will not resolve (outside
    # FLEX_HOME without allow_external, or missing) is unavailable, not fatal:
    # it must not take down schema generation for every other cell.
    p = registry_resolve(name)
    if p is None:
        _skip_unavailable_cell(name, "path does not resolve to a trusted location")
        yield None
        return
    if not p.exists():
        _known_cells.discard(name)
        yield None
        return

    # A path that resolves but is not a usable SQLite database is equally
    # unavailable. Probe it once, here, so schema generation and other cells'
    # queries never see the failure.
    try:
        db = _open_query_cell(p)
        try:
            db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        except Exception:
            db.close()
            raise
    except Exception as e:
        _skip_unavailable_cell(name, f"cannot open: {e}")
        yield None
        return
    try:
        is_listed = not bool(metadata.get("unlisted", 0))
        is_new = is_listed and name not in _known_cells
        if is_listed:
            _known_cells.add(name)

        # Rebuild instructions when a new cell is discovered lazily
        if is_new:
            try:
                server.instructions = build_instructions()
            except Exception:
                pass  # server may not be initialized yet during startup

        yield db
    finally:
        db.close()


def init(
    cell_names: list[str],
    active_names: list[str] | None = None,
    no_embed: bool = False,
    warm: bool = True,
    restrict_to_cells: bool = False,
):
    """Initialize the server: discover cells, set instructions.

    Called by serve.py (the entrypoint) before transport starts.
    cell_names: default-discoverable cells (appear in tool enum/schema).
    active_names: compatibility name; nothing is pre-warmed. Query availability is read from Registry
                  ``active``; unlisted active cells remain addressable by name.
    restrict_to_cells: True only for explicit --cell startup selection; when
                       False, exact-name active unlisted cells can still query.
    warm: compatibility flag; there is nothing to warm.
    """
    if active_names is None:
        active_names = cell_names  # backward compat: activate everything

    _known_cells.update(cell_names)
    if restrict_to_cells:
        _explicit_cells.update(cell_names)

    if no_embed:
        _set_warmup_state(
            status='skipped',
            total=0,
            completed=0,
            current=None,
            cells=[],
            errors=[],
            started_at=None,
            completed_at=time.time(),
        )
        print("[flex-mcp] Skipping embeddings", file=sys.stderr)
    else:
        _set_warmup_state(status='not-needed', total=0, completed=0, current=None,
                          cells=[], errors=[], started_at=None, completed_at=time.time())

    server.instructions = build_instructions()
    print(f"[flex-mcp] {len(_known_cells)} databases; similarity scored by SQL, nothing to warm", file=sys.stderr)


def get_server() -> Server:
    """Return the MCP Server instance for transport wiring."""
    return server


# ============================================================
# Build Instructions
# ============================================================

def build_instructions() -> str:
    """Build server instructions — identity only.

    Query docs are in the query parameter description, to stay under
    the 2KB server-instructions cap.
    """
    return (
        "Flex indexes the user's conversations and knowledge bases. "
        "Each is a self-describing SQLite database with chunks, embeddings, "
        "and graph intelligence. Use when the user asks to 'flex' or search their "
        "conversations, memories, changes, documentation, or knowledge."
    )


def _build_query_description() -> str:
    """Build the query parameter description for the public MCP surface."""
    parts = [
        "A query on one Flex knowledge database, answered by flexSQL. Always pass both database and query. Use SQL, an @preset, or SQL with keyword()/vec_ops(); plain English alone is not a query.",
        _what_it_may_change(),
        "To read other databases beside this one, begin with ATTACH '<database>' AS <name>;",
        "",
        "DATABASES:",
    ]

    # --- Generated: cells + descriptions ---
    cell_views = {}  # {name: set of view names}
    for name in sorted(_known_cells):
        with get_cell(name) as db:
            if db:
                desc = get_meta(db, 'description') or f"Database: {name}"
                parts.append(f"  {name}: {desc}")
                try:
                    views = {r[0] for r in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='view'"
                    ).fetchall()}
                    cell_views[name] = views
                except Exception:
                    cell_views[name] = set()

    # --- Generated: cell types grouped by view signature ---
    from collections import defaultdict
    sig_to_cells = defaultdict(list)
    for name, views in cell_views.items():
        sig = tuple(sorted(views))
        sig_to_cells[sig].append(name)

    parts.extend(["", "DATABASE TYPES:"])
    for sig, cells in sorted(sig_to_cells.items(), key=lambda x: x[1][0]):
        view_list = ', '.join(sig) if sig else '(no views)'
        cell_list = ', '.join(cells)
        parts.append(f"  {view_list}:  {cell_list}")

    parts.extend([
        "",
        "MCP STARTER:",
        "- Normal path: choose the database that matches the user's task, then call `@orient` in that database.",
        "- `@orient` is the database manual: what it holds, its views and their columns, the searches, and the saved queries.",
        "- Structural question: write SELECTs against the listed tables/views such as chunks, sections, sessions, files, or typed views.",
        "- Exact term, id, path, symbol, or quoted string: use `keyword('literal', 'SELECT id FROM ...')` as a table source.",
        "- Multi-word names/phrases: quote the phrase inside keyword, for example `keyword('\"Northstar Coffee\"')`.",
        "- Semantic question: use `vec_ops('similar:natural language target', 'SELECT id FROM ...')` as a table source.",
        "- Put scope limits in the second argument to `keyword` or `vec_ops`; do not depend on a later WHERE clause to shrink a huge pool.",
        "- Join returned ids back to database views so answers include concrete source, session, file, timestamp, and excerpt evidence.",
        "- Coding-agent databases: `chunks.content` is a search clue and may be clipped. Use `@full id=...` to recover source bodies (in `claude_code` also `tool_uses.tool_result`; elsewhere `messages.file_body`).",
        "- Coding-agent path recovery: use `@observed-file path=...` for Bash/stdout reads and `@file-history path=...` for ordered captures.",
        "- Scores order one query's rows; they are not comparable between searches.",
        "- The Flex skills go deeper: general retrieval (`flex`), Claude Code sessions (`flex:sessions:claudecode`), and Codex sessions (`flex:sessions:codex`).",
        "",
        "STARTER EXAMPLES:",
        "@orient",
        "SELECT name, description, params FROM _presets ORDER BY name",
        "SELECT k.id, k.score AS word_score, k.snippet, c.session_id, c.position FROM keyword('\"release boundary\"') k JOIN chunks c ON c.id = k.id LIMIT 10",
        "SELECT v.id, v.score, c.session_id, c.position, substr(c.content,1,500) AS preview FROM vec_ops('similar:release readiness pool:10') v JOIN chunks c ON c.id = v.id LIMIT 10",
        "@full id=<message_or_chunk_id>",
        "@observed-file path=<path-fragment>",
    ])
    return "\n".join(parts)


# ============================================================
# Tool Description & Schema
# ============================================================

def _build_tool_description() -> str:
    """Build tool description — concise activation guidance for agents."""
    return (
        "Flex indexes the user's conversations and knowledge bases. Each is a "
        "self-describing SQLite database with chunks, embeddings, and graph intelligence; "
        "use Flex to search conversations, memories, changes, docs, coding-agent sessions, "
        "or project knowledge with SQL, @presets, keyword(), or vec_ops(). Choose the "
        "database that matches the task, then call @orient in that database first."
    )


def _what_it_may_change() -> str:
    from flex import settings
    names = settings.get("writable", path=registry_module.REGISTRY_DB) or []
    if "*" in names:
        may = "It can write: an INSERT, UPDATE or DELETE changes the database, and is kept in the `history` database with who made it."
    elif names:
        may = (f"It reads, and changes nothing but {', '.join(f'`{n}`' for n in names)}: what is written there is kept in the "
               "`history` database with who made it.")
    else:
        may = "It reads, and changes nothing."
    return may + " It reads files, and runs no programs and writes no other files."


def _build_tool_schema() -> dict:
    """Build JSON Schema. The query parameter description carries the starter contract."""
    # Describe first: visiting each cell drops unusable ones from _known_cells.
    query_description = _build_query_description()
    cell_list = sorted(_known_cells)
    from flex.registry import FLEX_HOME
    return {
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "description": query_description,
            },
            "database": {
                "type": "string",
                "description": (
                    "Knowledge database to query by exact name. Discoverable databases: "
                    + (", ".join(cell_list) if cell_list else DEFAULT_CELL)
                    + ". Active unlisted databases are accepted by exact name even though hidden from discovery."
                ),
                "default": DEFAULT_CELL,
                "examples": cell_list if cell_list else [DEFAULT_CELL],
            },
            "params": {
                "type": "object",
                "description": "Named parameters for preset queries (e.g. {\"days\": 7} for @digest)",
                "additionalProperties": True,
            },
            **({"language": {
                "type": "string",
                "enum": ["sql", "algebra"],
                "description": "What query is written in. algebra is a program of relations, masks, weights and scores; @orient in either language lists what it offers.",
                "default": "sql",
            }} if (FLEX_HOME / "algebra.path").is_file() else {}),
        },
        "required": ["query"],
    }


# ============================================================
# MCP Server
# ============================================================

server = Server("flex")


def _log_max_bytes() -> int | None:
    """Declared size at which a history file rotates (FLEX_QUERY_LOG_MAX_BYTES)."""
    return _declared_limit("FLEX_QUERY_LOG_MAX_BYTES")


def _log_max_age_days() -> float | None:
    """Declared age at which a history file rotates (FLEX_QUERY_LOG_MAX_AGE_DAYS)."""
    return _declared_limit("FLEX_QUERY_LOG_MAX_AGE_DAYS")


def _drop_old_logs(folder: Path) -> None:
    """Delete the query history logs of a folder that nothing was added to for FLEX_QUERY_LOG_KEEP_DAYS."""
    days = _declared_limit("FLEX_QUERY_LOG_KEEP_DAYS")
    if days is None:
        return
    for log in (*folder.glob("*-history.jsonl"), *folder.glob("*-history.2???????.jsonl")):
        if time.time() - log.stat().st_mtime > days * 86400:
            log.unlink(missing_ok=True)


def _log_query(cell: str, query: str, result_json: str, elapsed_ms: float):
    """Append query to cell's history JSONL, without its rows: what was asked, and how many came back. Fire-and-forget.

    Rotation: if the file exceeds the declared size or its oldest entry the
    declared age (flex/limits.py), rotate to {stem}-history.{date}.jsonl and start fresh.
    """
    try:
        cell_path = _db_path(cell)
        history_path = cell_path.parent / f"{cell_path.stem}-history.jsonl"
        parsed = json.loads(result_json)
        if isinstance(parsed, list):
            result_count = len(parsed)
        elif isinstance(parsed, dict) and 'error' in parsed:
            result_count = -1
        else:
            result_count = 0
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "cell": cell,
            "query": query,
            "result_count": result_count,
            "elapsed_ms": round(elapsed_ms, 1),
            **({"error": parsed["error"]} if result_count == -1 else {}),
        }

        # Rotate if file is too large or too old
        if history_path.exists():
            rotate = False
            max_bytes = _log_max_bytes()
            max_age_days = _log_max_age_days()
            if max_bytes is not None and history_path.stat().st_size > max_bytes:
                rotate = True
            else:
                # Check age of first line
                try:
                    if max_age_days is None:
                        raise StopIteration
                    with open(history_path, 'r') as f:
                        first_line = f.readline()
                    if first_line:
                        first_ts = json.loads(first_line).get("timestamp", "")
                        if first_ts:
                            from datetime import timedelta
                            first_dt = datetime.fromisoformat(first_ts)
                            if datetime.now(timezone.utc) - first_dt > timedelta(days=max_age_days):
                                rotate = True
                except Exception:
                    pass
            if rotate:
                rotated = cell_path.parent / f"{cell_path.stem}-history.{datetime.now().strftime('%Y%m%d')}.jsonl"
                if rotated.exists():  # a second rotation on one day adds to the first
                    with open(rotated, "ab") as whole, open(history_path, "rb") as more:
                        shutil.copyfileobj(more, whole)
                    history_path.unlink()
                else:
                    history_path.rename(rotated)
                _drop_old_logs(cell_path.parent)

        # Write with restrictive permissions
        fd = os.open(str(history_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, 'a') as f:
            f.write(json.dumps(entry, default=str) + '\n')
    except Exception:
        pass  # never break queries for logging


# Claude Code saves a result to a file, in place of handing it to the model, once
# it is longer than the tool declares (50,000 characters when it declares none).
# This is the most Claude Code accepts. It cuts nothing here: a longer result is
# still returned whole, and Claude Code then saves that one to a file.
CLAUDE_CODE_RESULT_CHARS = 500_000


@server.list_tools()
async def handle_list_tools() -> list[types.Tool]:
    """Return the canonical Flex query tool with dynamic description and schema."""
    tools = [
        types.Tool(
            name="flex",
            description=_build_tool_description(),
            inputSchema=_build_tool_schema(),
            _meta={"anthropic/maxResultSizeChars": CLAUDE_CODE_RESULT_CHARS},
        )
    ]
    return tools


# Every limit below is a declared value: a default in flex/limits.py, overridden
# by the environment (0 = none).
# The size of a result that reaches the model is Claude Code's own rule to
# state; this server does not restate it.
#   FLEX_QUERY_TIMEOUT_S     seconds one query may run before it is cancelled
#   FLEX_QUERY_CONCURRENCY   queries in flight before further ones are refused
_QUERY_TIMEOUT_S = _declared_limit("FLEX_QUERY_TIMEOUT_S")
_QUERY_CONCURRENCY = _declared_limit("FLEX_QUERY_CONCURRENCY", int)
_QUERY_SEMAPHORE = (
    asyncio.Semaphore(_QUERY_CONCURRENCY) if _QUERY_CONCURRENCY else None
)

# The cell a call addresses when it names none.  Declared here, shown in the
# tool schema, and used by every entry point.
DEFAULT_CELL = os.environ.get("FLEX_DEFAULT_CELL") or "claude_code"

_CHARS_PER_TOKEN = 3.5


# Who is asking, in the order the launcher itself reads them.
_CALLER_KEYS = (
    "FLEXSQL_ACTOR_SESSION", "PI_SESSION_ID", "CODEX_THREAD_ID",
    "CLAUDE_CODE_SESSION_ID", "CLAUDE_SESSION_ID", "FLEX_RUNTIME_SESSION_ID",
)


def _execute_cell_query(
    cell: str,
    query: str,
    runtime_environ: dict[str, str] | None = None,
    params: dict | None = None,
    notices: list[str] | None = None,
    language: str = "sql",
) -> str:
    """The one path of every query: the MCP tool, the /query address and `flex search` hand it to flexSQL as it was
    given, and hand back what flexSQL answers. What may be asked, changed or returned is decided there, not here.

    FLEXSQL_TOOL says who asks: an agent, for whom flexSQL runs no programs and writes no other files.
    FLEXSQL_DATABASES is the list a server was started with, where it was kept to some."""
    if not _FLEXSQL_LAUNCHER.is_file():
        return json.dumps({"error": f"flexSQL is not installed at {_FLEXSQL_LAUNCHER}, and nothing else answers a query"})
    env = {**os.environ, "FLEXSQL_TOOL": "1", "FLEXSQL_REGISTRY": str(registry_module.REGISTRY_DB)}
    caller = next((runtime_environ[key] for key in _CALLER_KEYS if (runtime_environ or {}).get(key)), None)
    if caller:
        env["FLEXSQL_ACTOR_SESSION"] = caller
    if _explicit_cells:
        env["FLEXSQL_DATABASES"] = ",".join(sorted(_explicit_cells))
    started = time.monotonic()
    try:
        done = portable.run(
            [*_flexsql_command(_FLEXSQL_LAUNCHER), "-request"],
            input=json.dumps({"database": cell, "query": query, "params": params, "language": language}),
            timeout=_QUERY_TIMEOUT_S, env=env)
        result = done.stdout.rstrip("\n") or json.dumps({"error": done.stderr.strip() or f"flexsql ended with {done.returncode}"})
        if notices is not None:
            notices += [line.strip() for line in done.stderr.splitlines() if line.strip()]
    except subprocess.TimeoutExpired:
        result = json.dumps({"error": f"Query timed out after {_QUERY_TIMEOUT_S}s"})
    _log_query(cell, query, result, (time.monotonic() - started) * 1000)
    return result


def _token_header(result_json: str) -> tuple[int, int, str]:
    """Parse result and build token estimate header.

    Returns (row_count, est_tokens, header_line).
    """
    n_chars = len(result_json)
    est_tokens = int(n_chars / _CHARS_PER_TOKEN)

    try:
        parsed = json.loads(result_json)
    except (json.JSONDecodeError, ValueError):
        parsed = None

    if isinstance(parsed, list):
        row_count = len(parsed)
    elif isinstance(parsed, dict) and isinstance(parsed.get("results"), list):
        row_count = len(parsed["results"])
    else:
        row_count = 0

    if est_tokens >= 1000:
        tok_str = f"~{est_tokens / 1000:.1f}K tok"
    else:
        tok_str = f"~{est_tokens} tok"

    header = f"[{row_count} rows, {tok_str}]"
    return row_count, est_tokens, header


@server.call_tool()
async def handle_call_tool(
    name: str, arguments: dict | None
) -> list[types.TextContent]:
    """Handle flex tool calls. Runs DB work in executor to avoid blocking."""
    # ``flex_search`` remains callable for already-installed clients, but is
    # deliberately not advertised: new clients should receive one universal
    # tool named ``flex``.
    if name not in {"flex", "flex_search"}:
        return [types.TextContent(type="text", text=json.dumps({"error": f"Unknown tool: {name}"}))]

    if not arguments or "query" not in arguments:
        return [types.TextContent(type="text", text=json.dumps({"error": "Missing required argument: query"}))]

    query = arguments["query"]
    max_query_bytes = _declared_limit("FLEX_MAX_QUERY_BYTES", int)
    if max_query_bytes is not None and len(query.encode("utf-8")) > max_query_bytes:
        return [types.TextContent(type="text", text=json.dumps({
            "error": "Query too large",
            "limit_bytes": max_query_bytes,
            "declared_by": "FLEX_MAX_QUERY_BYTES",
        }))]
    # A tool list that was read before this version names the parameter cell.
    cell = arguments.get("database") or arguments.get("cell") or DEFAULT_CELL
    try:
        request_meta = server.request_context.meta
        metadata = request_meta.model_dump(exclude_none=True) if request_meta else {}
    except LookupError:
        metadata = {}
    runtime_environ = environment_from_request_metadata(metadata)

    params_arg = arguments.get("params")

    language = arguments.get("language") or "sql"

    # Claude Code names the call and not the session; the call's id leads to its session in claude_code.tool_uses.
    if not runtime_environ and metadata.get("claudecode/toolUseId"):
        runtime_environ = {"FLEXSQL_ACTOR_SESSION": str(metadata["claudecode/toolUseId"])}

    semaphore = _QUERY_SEMAPHORE
    if semaphore is not None and semaphore.locked():
        return [types.TextContent(type="text", text=json.dumps({
            "error": "Flex query concurrency limit reached",
            "limit": _QUERY_CONCURRENCY,
            "declared_by": "FLEX_QUERY_CONCURRENCY",
            "hint": "Retry shortly; MCP handshakes and health checks remain available.",
        }))]

    loop = asyncio.get_running_loop()
    if semaphore is not None:
        await semaphore.acquire()
    try:
        outcome = await loop.run_in_executor(
            None,
            partial(
                _execute_with_notices, cell, query, runtime_environ,
                params_arg or None, language,
            ),
        )
    finally:
        if semaphore is not None:
            semaphore.release()
    result, notices = outcome

    _, _, header = _token_header(result)
    if notices:
        header = header[:-1] + " — " + "; ".join(notices) + "]"
    return [types.TextContent(type="text", text=f"{header}\n{result}")]


def _execute_with_notices(cell, query, runtime_environ, params, language="sql"):
    """Executor entry: the answer, and what flexSQL said beside it."""
    notices: list[str] = []
    return _execute_cell_query(cell, query, runtime_environ, params, notices, language), notices


# ============================================================
# Backward compat: python -m flex.mcp_server still works
# ============================================================

if __name__ == "__main__":
    from flex.serve import main
    main()


# ============================================================
# Transport and lifecycle moved to serve.py
# ============================================================
