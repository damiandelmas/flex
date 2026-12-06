"""
Flex Cell Registry — centralized cell management.

Single source of truth for cell name → path resolution.
All consumers import from here instead of defining paths locally.

Registry location: ~/.flex/registry.db
Cells live at ~/.flex/cells/{uuid}.db
"""

import os
import sqlite3
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

# All cells live under ~/.flex/ (override with FLEX_HOME env var)
FLEX_HOME = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex"))
CELLS_DIR = FLEX_HOME / "cells"
REGISTRY_DB = FLEX_HOME / "registry.db"

def retired_cell_message(name: str) -> str | None:
    """Return optional deployment-specific retirement guidance."""
    try:
        from flex.modules.registry_ext import retired_cell_message as _retired
    except ImportError:
        return None
    return _retired(name)

# ── Hook registry ────────────────────────────────────────
# Extensible hook system for optional modules and plugins.
_hooks: dict[str, object] = {}

def register_hook(name: str, fn) -> None:
    """Register a callable hook by name."""
    _hooks[name] = fn

def get_hook(name: str):
    """Get a registered hook, or None if not installed."""
    return _hooks.get(name)


def query_target_opener(name: str):
    """Return an optional deployment-owned query target opener.

    Named SQLite cells remain the default and public query contract.  A local
    deployment may expose a composed, query-local target through the optional
    registry extension without teaching the core registry its product names or
    source membership.
    """
    try:
        from flex.modules.registry_ext import query_target_opener as _opener
    except ImportError:
        return None
    return _opener(name)


_plugins_loaded = False

# H4 — plugin module names must match ^flex(\.[a-zA-Z0-9_]+)+$.
# Each segment must be a valid Python identifier, preventing consecutive
# dots and arbitrary code execution via a poisoned plugins.txt.
import re as _re
_PLUGIN_NAME_RE = _re.compile(r'^flex(\.[a-zA-Z0-9_]+)+$')


def load_plugins():
    """Load optional plugins listed in ~/.flex/plugins.txt (one module per line).

    Each line must be a ``flex.*`` importable module — anything else is
    rejected with a stderr warning and skipped. Comments (``#``) and blank
    lines are allowed.
    """
    global _plugins_loaded
    if _plugins_loaded:
        return
    _plugins_loaded = True
    import importlib
    plugins_file = FLEX_HOME / "plugins.txt"
    if not plugins_file.exists():
        return
    for line in plugins_file.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if '..' in line or not _PLUGIN_NAME_RE.match(line):
            import sys as _sys
            print(f"[plugins] Invalid module name: {line!r} (must match flex.*)", file=_sys.stderr)
            continue
        try:
            importlib.import_module(line)
        except ImportError:
            pass


_SCHEMA = """\
CREATE TABLE IF NOT EXISTS cells (
    id          TEXT PRIMARY KEY,
    name        TEXT UNIQUE NOT NULL,
    path        TEXT NOT NULL,
    corpus_path TEXT,
    cell_type   TEXT,
    description TEXT,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
"""

# Migration: add columns if upgrading from old schema
_MIGRATIONS = [
    "ALTER TABLE cells ADD COLUMN id TEXT",
    "ALTER TABLE cells ADD COLUMN corpus_path TEXT",
    "ALTER TABLE cells ADD COLUMN unlisted INTEGER DEFAULT 0",
    "ALTER TABLE cells ADD COLUMN source_url TEXT",
    "ALTER TABLE cells ADD COLUMN checksum TEXT",
    # Provenance: which registry this cell was ACTUALLY installed from
    # ('public' | 'private'), stamped from the path that resolved the
    # manifest at pull time. source_url cannot carry this — the manifest
    # composes a public URL even for private cells. NULL = legacy/unknown,
    # which is never treated as a violation.
    "ALTER TABLE cells ADD COLUMN origin TEXT",
    # Lifecycle management (SDK cells can register their refresh)
    "ALTER TABLE cells ADD COLUMN lifecycle TEXT DEFAULT 'static'",
    "ALTER TABLE cells ADD COLUMN refresh_interval INTEGER",
    "ALTER TABLE cells ADD COLUMN refresh_script TEXT",
    "ALTER TABLE cells ADD COLUMN refresh_module TEXT",
    "ALTER TABLE cells ADD COLUMN last_refresh_at TEXT",
    "ALTER TABLE cells ADD COLUMN refresh_status TEXT",
    "ALTER TABLE cells ADD COLUMN refresh_started_at TEXT",
    "ALTER TABLE cells ADD COLUMN refresh_finished_at TEXT",
    "ALTER TABLE cells ADD COLUMN refresh_error TEXT",
    "ALTER TABLE cells ADD COLUMN source_signature TEXT",
    "ALTER TABLE cells ADD COLUMN refresh_generation INTEGER DEFAULT 0",
    "ALTER TABLE cells ADD COLUMN refresh_pending INTEGER DEFAULT 0",
    "ALTER TABLE cells ADD COLUMN source_high_water TEXT",
    "ALTER TABLE cells ADD COLUMN reconciliation_required INTEGER DEFAULT 0",
    "ALTER TABLE cells ADD COLUMN watch_path TEXT",
    "ALTER TABLE cells ADD COLUMN watch_pattern TEXT",
    # Detector is deliberately separate from lifecycle: a cell can be locally
    # watched yet declare active_append, events, or signature reconciliation.
    "ALTER TABLE cells ADD COLUMN detector TEXT",
    "ALTER TABLE cells ADD COLUMN detector_config TEXT",
    # Active/inactive is query and lifecycle availability, not residency policy.
    "ALTER TABLE cells ADD COLUMN active INTEGER DEFAULT 1",
    # Eager cache residency is resource policy, not authorization.
    "ALTER TABLE cells ADD COLUMN prewarm INTEGER DEFAULT 0",
    # Explicit opt-in for a sovereign database whose authoritative location is
    # outside FLEX_HOME. The permission is stored on the exact registry row;
    # ordinary external paths remain rejected.
    "ALTER TABLE cells ADD COLUMN allow_external INTEGER DEFAULT 0",
    # Seconds a running refresh may run before it is reported stale.  Declared
    # per cell (defaults in flex/limits.py: 3600, 14400 for pi, codex and
    # claude_code); a NULL is declared at open, below.
    "ALTER TABLE cells ADD COLUMN refresh_stale_after_s INTEGER",
]


def _lock_wait_s(name: str, default: float) -> float:
    """SQLite lock wait, in seconds: infrastructure, declared in one place.

    The registry and cell probes wait this long for a lock before raising.
    ``FLEX_REGISTRY_LOCK_TIMEOUT_S`` sets the registry wait and
    ``FLEX_CELL_PROBE_TIMEOUT_S`` the wait on a cell database being probed.
    """
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number of seconds, got {raw!r}") from None


def _registry_lock_s() -> float:
    return _lock_wait_s("FLEX_REGISTRY_LOCK_TIMEOUT_S", 5.0)


def _cell_probe_lock_s() -> float:
    return _lock_wait_s("FLEX_CELL_PROBE_TIMEOUT_S", 2.0)


def _open_registry() -> sqlite3.Connection:
    """Open registry.db, creating ~/.flex/ if needed."""
    FLEX_HOME.mkdir(parents=True, exist_ok=True)
    os.chmod(FLEX_HOME, 0o700)
    db = sqlite3.connect(str(REGISTRY_DB), timeout=_registry_lock_s())
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA wal_autocheckpoint=100")

    # Init schema + migrations
    _has_cells = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='cells'"
    ).fetchone()
    if not _has_cells:
        db.executescript(_SCHEMA)

    # Always run migrations — idempotent (duplicate column errors are expected)
    for sql in _MIGRATIONS:
        try:
            db.execute(sql)
        except sqlite3.OperationalError as e:
            if "duplicate column" in str(e).lower() or "already exists" in str(e).lower():
                pass
            else:
                print(f"[registry] migration warning: {e}", file=sys.stderr)

    # Declare the stale-refresh budget on every cell that has none.  A value a
    # cell already carries is never changed.
    try:
        from flex import limits as _limits
        for (_name,) in db.execute(
            "SELECT name FROM cells WHERE refresh_stale_after_s IS NULL"
        ).fetchall():
            db.execute(
                "UPDATE cells SET refresh_stale_after_s = ? WHERE name = ?",
                (_limits.refresh_stale_after_s(_name), _name),
            )
        db.commit()
    except sqlite3.OperationalError as e:
        print(f"[registry] stale-refresh declaration skipped: {e}", file=sys.stderr)

    # Ensure restrictive permissions on registry and WAL files
    for suffix in ('', '-wal', '-shm'):
        p = Path(str(REGISTRY_DB) + suffix)
        if p.exists():
            try:
                os.chmod(p, 0o600)
            except OSError:
                pass

    return db


def _open_registry_readonly() -> sqlite3.Connection:
    """Open registry.db for reads without requiring directory write access.

    MCP clients can run under a filesystem sandbox where ``~/.flex`` is
    readable but not writable. A normal sqlite open still tries to create
    lock/journal side files, so read-only discovery must fall back to an
    immutable URI instead of reporting an empty registry.
    """
    try:
        db = sqlite3.connect(
            f"file:{REGISTRY_DB}?mode=ro", uri=True, timeout=_registry_lock_s()
        )
        db.execute("PRAGMA schema_version").fetchone()
    except sqlite3.OperationalError:
        try:
            db.close()
        except Exception:
            pass
        db = sqlite3.connect(
            f"file:{REGISTRY_DB}?mode=ro&immutable=1",
            uri=True,
            timeout=_registry_lock_s(),
        )
        db.execute("PRAGMA schema_version").fetchone()
    db.row_factory = sqlite3.Row
    return db


# Dict-driven legacy type detection: _types_* table name → cell_type.
# First match wins. Order matters for shared-substrate cells with multiple
# _types_ tables (e.g. claude_code has _types_message, _types_file_body,
# _types_source_warmup). New cells should write _meta.cell_type instead of
# extending this map.
_TYPE_TABLE_MAP = {
    '_types_codex_turn': 'codex',
    '_types_message':   'claude_code',
    '_types_markdown':  'markdown',
}

try:
    from flex.modules.registry_ext import _EXT_TABLES
    _TYPE_TABLE_MAP.update(_EXT_TABLES)
except ImportError:
    pass


_TYPE_TABLE_RE = _re.compile(r'^_types_([a-zA-Z0-9_]+)$')


def _meta_value(cell_db: sqlite3.Connection, key: str) -> str | None:
    row = cell_db.execute(
        "SELECT value FROM _meta WHERE key = ?", (key,)
    ).fetchone()
    return str(row[0]) if row and row[0] is not None else None


def _generic_type_from_tables(tables: set[str]) -> str | None:
    """Infer a cell type only when exactly one unknown _types_* table exists."""
    unknown_types = []
    for table_name in sorted(tables):
        if table_name in _TYPE_TABLE_MAP:
            continue
        match = _TYPE_TABLE_RE.match(table_name)
        if match:
            unknown_types.append(match.group(1))
    return unknown_types[0] if len(unknown_types) == 1 else None


def _auto_detect(path_str: str) -> tuple[str | None, str | None]:
    """Auto-detect cell_type and description from a cell's schema/meta.

    Metadata is the primary extension mechanism. Table sniffing remains only
    for legacy cells and simple ad-hoc cells that have one obvious _types_ table.
    """
    cell_type = None
    description = None
    try:
        with sqlite3.connect(path_str, timeout=_registry_lock_s()) as cell_db:
            tables = {r[0] for r in cell_db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()}

            # Metadata first. This lets new cells become live/queryable without
            # registry.py edits for every new module or runtime.
            if "_meta" in tables:
                description = _meta_value(cell_db, "description")
                cell_type = _meta_value(cell_db, "cell_type")

            # Legacy/shared-substrate fallback — explicit map first.  This is
            # migration data for cells that predate _meta.cell_type; a cell
            # states its own type, and a guess is said out loud.
            for table_name, detected_type in _TYPE_TABLE_MAP.items():
                if cell_type is None and table_name in tables:
                    cell_type = detected_type
                    print(
                        f"[registry] {path_str}: cell_type {detected_type!r} "
                        f"inferred from table {table_name}; the cell should "
                        f"state it in _meta.cell_type",
                        file=sys.stderr,
                    )
                    break
            if cell_type is None:
                cell_type = _generic_type_from_tables(tables)
                if cell_type is None:
                    unknown = sorted(
                        t for t in tables
                        if _TYPE_TABLE_RE.match(t) and t not in _TYPE_TABLE_MAP
                    )
                    if unknown:
                        print(
                            f"[registry] {path_str}: cell_type is ambiguous "
                            f"({', '.join(unknown)}); the cell must state "
                            f"_meta.cell_type",
                            file=sys.stderr,
                        )
                else:
                    print(
                        f"[registry] {path_str}: cell_type {cell_type!r} "
                        f"inferred from its only _types_ table; the cell "
                        f"should state it in _meta.cell_type",
                        file=sys.stderr,
                    )
    except Exception:
        pass
    return cell_type, description


def register_cell(
    name: str,
    path: str | Path,
    cell_type: str | None = None,
    description: str | None = None,
    corpus_path: str | Path | None = None,
    unlisted: bool | int | None = None,
    active: bool | int | None = None,
    prewarm: bool | int | None = None,
    source_url: str | None = None,
    checksum: str | None = None,
    origin: str | None = None,
    lifecycle: str | None = None,
    refresh_interval: int | None = None,
    refresh_script: str | None = None,
    refresh_module: str | None = None,
    watch_path: str | Path | None = None,
    watch_pattern: str | None = None,
    detector: str | None = None,
    detector_config: str | None = None,
    allow_external: bool | int | None = None,
    cell_id: str | None = None,
    publish: bool = True,
    refresh_stale_after_s: int | None = None,
) -> str:
    """Register or update a cell in the registry.

    Visibility is a declared value on the cell.  A new cell is listed (shown
    by the flex tool and other discovery surfaces) unless the registering
    party states otherwise with ``unlisted=True`` or ``publish=False``; an
    explicit ``unlisted`` wins over ``publish``.  Only a new row is affected,
    so re-registering an existing cell never changes a visibility it already
    declared.  A cell that is not self-describing is still held unlisted, with
    the reason on stderr (see ``_publish_refusal``).

    Auto-detects cell_type and description from cell's schema if not provided.
    Lifecycle params control how the daemon keeps the cell fresh:
      lifecycle='static'  — no refresh (default)
      lifecycle='refresh' — re-run refresh_script or refresh_module on interval
      lifecycle='watch'   — daemon monitors watch_path for file changes

    Returns the cell's UUID id.
    """
    db = _open_registry()
    now = datetime.now(timezone.utc).isoformat()
    path_str = str(Path(path).resolve())

    existing = db.execute(
        "SELECT id, COALESCE(allow_external,0) AS allow_external "
        "FROM cells WHERE name = ?", (name,)
    ).fetchone()
    external_allowed = bool(allow_external) or bool(
        existing and existing['allow_external']
    )

    # External authoritative databases require an explicit, durable opt-in.
    if not (_is_safe_cell_path(Path(path_str)) or external_allowed):
        raise ValueError(f"Cell path must be within {FLEX_HOME}: {path_str}")

    corpus_str = str(Path(corpus_path).resolve()) if corpus_path else None
    watch_str = str(Path(watch_path).resolve()) if watch_path else None

    # Auto-detect if not provided
    if cell_type is None or description is None:
        detected_type, detected_desc = _auto_detect(path_str)
        if cell_type is None:
            cell_type = detected_type
        if description is None:
            description = detected_desc

    if existing is None and unlisted is None:
        unlisted = not publish
    # A new row is explicitly active: an unset value would be stored as NULL
    # (the column default does not apply to an explicit NULL). An explicit
    # argument still wins, and an existing row keeps its state.
    if existing is None and active is None:
        active = True

    # Publishing is checked: a cell reaches the flex tool only if it is a
    # self-describing flex cell. A failing cell is still registered (services
    # can resolve it by name) but stays hidden, with the reason on stderr.
    if unlisted is not None and not unlisted:
        reason = _publish_refusal(Path(path_str))
        if reason:
            print(f"[registry] {name}: not published ({reason}); registered unlisted",
                  file=sys.stderr)
            unlisted = True if existing is None else None

    # Check if cell already has an id
    if existing and existing['id']:
        if cell_id is not None and str(existing['id']) != cell_id:
            raise ValueError(
                f"Cell {name!r} is already registered with a different identity"
            )
        cell_id = str(existing['id'])
    else:
        cell_id = cell_id or str(uuid.uuid4())

    db.execute("""
        INSERT INTO cells (id, name, path, corpus_path, cell_type, description,
                           unlisted, active, prewarm, source_url, checksum, origin,
                           lifecycle, refresh_interval, refresh_script, refresh_module,
                           watch_path, watch_pattern, detector, detector_config,
                           allow_external, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(name) DO UPDATE SET
            id = COALESCE(cells.id, excluded.id),
            path = excluded.path,
            corpus_path = COALESCE(excluded.corpus_path, cells.corpus_path),
            cell_type = COALESCE(excluded.cell_type, cells.cell_type),
            description = COALESCE(excluded.description, cells.description),
            unlisted = COALESCE(excluded.unlisted, cells.unlisted),
            active = COALESCE(excluded.active, cells.active),
            prewarm = COALESCE(excluded.prewarm, cells.prewarm),
            source_url = COALESCE(excluded.source_url, cells.source_url),
            checksum = COALESCE(excluded.checksum, cells.checksum),
            origin = COALESCE(excluded.origin, cells.origin),
            lifecycle = COALESCE(excluded.lifecycle, cells.lifecycle),
            refresh_interval = CASE
                WHEN excluded.lifecycle IS NOT NULL AND excluded.lifecycle != 'refresh'
                    THEN excluded.refresh_interval
                ELSE COALESCE(excluded.refresh_interval, cells.refresh_interval)
            END,
            refresh_script = COALESCE(excluded.refresh_script, cells.refresh_script),
            refresh_module = CASE
                WHEN excluded.lifecycle IS NOT NULL THEN excluded.refresh_module
                ELSE COALESCE(excluded.refresh_module, cells.refresh_module)
            END,
            watch_path = COALESCE(excluded.watch_path, cells.watch_path),
            watch_pattern = COALESCE(excluded.watch_pattern, cells.watch_pattern),
            detector = COALESCE(excluded.detector, cells.detector),
            detector_config = COALESCE(excluded.detector_config, cells.detector_config),
            allow_external = COALESCE(excluded.allow_external, cells.allow_external),
            updated_at = excluded.updated_at
    """, (cell_id, name, path_str, corpus_str, cell_type, description,
          None if unlisted is None else int(bool(unlisted)),
          None if active is None else int(bool(active)),
          None if prewarm is None else int(bool(prewarm)),
          source_url, checksum, origin,
          lifecycle, refresh_interval, refresh_script, refresh_module,
          watch_str, watch_pattern, detector, detector_config,
          None if allow_external is None else int(bool(allow_external)),
          now, now))
    if refresh_stale_after_s is not None:
        db.execute(
            "UPDATE cells SET refresh_stale_after_s = ? WHERE name = ?",
            (int(refresh_stale_after_s) or None, name),
        )
    else:
        from flex.limits import refresh_stale_after_s as _declared_stale
        db.execute(
            "UPDATE cells SET refresh_stale_after_s = ? "
            "WHERE name = ? AND refresh_stale_after_s IS NULL",
            (_declared_stale(name), name),
        )
    db.commit()
    db.close()
    return cell_id


def unregister_cell(name: str) -> bool:
    """Remove a cell from the registry. Returns True if it existed."""
    db = _open_registry()
    cursor = db.execute("DELETE FROM cells WHERE name = ?", (name,))
    db.commit()
    deleted = cursor.rowcount > 0
    db.close()
    return deleted


def _publish_refusal(p: Path) -> str | None:
    """Why the cell at ``p`` cannot be published, or None if it can.

    A publishable cell exists, opens read-only and carries ``_meta`` (a table
    or a view), which every self-describing flex cell has. A cell that is only
    busy (locked by a writer) is given the benefit of the doubt.
    """
    if not p.exists():
        return "file not found"
    try:
        db = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=_cell_probe_lock_s())
        try:
            row = db.execute(
                "SELECT 1 FROM sqlite_master "
                "WHERE type IN ('table', 'view') AND name = '_meta'"
            ).fetchone()
        finally:
            db.close()
    except sqlite3.OperationalError as e:
        if "locked" in str(e) or "busy" in str(e):
            return None
        return f"cannot open: {e}"
    except sqlite3.Error as e:
        return f"cannot open: {e}"
    return None if row else "no _meta; not a flex cell"


def _is_safe_cell_path(p: Path) -> bool:
    """Validate that a cell path is within FLEX_HOME or a known safe location."""
    try:
        resolved = p.resolve()
        # Allow paths within FLEX_HOME (standard) or /tmp (testing)
        if str(resolved).startswith(str(FLEX_HOME.resolve())):
            return True
        if str(resolved).startswith("/tmp/"):
            return True
        return False
    except (OSError, ValueError):
        return False


def resolve_cell(name: str) -> Optional[Path]:
    """Resolve cell name to db path. Registry first, filesystem fallback.

    Returns Path to .db file or None if cell doesn't exist anywhere.
    Validates that resolved paths are within FLEX_HOME.
    """
    # 1. Try registry
    try:
        db = _open_registry_readonly()
        row = db.execute(
            "SELECT path, COALESCE(allow_external,0) AS allow_external "
            "FROM cells WHERE name = ?", (name,)
        ).fetchone()
        db.close()
        if row:
            p = Path(row[0])
            if p.exists() and (_is_safe_cell_path(p) or bool(row['allow_external'])):
                return p
    except Exception:
        pass

    return None


def get_cell_metadata(name: str) -> dict | None:
    """Return registry metadata for one cell, or None when unknown.

    This is intentionally separate from ``resolve_cell`` because most
    maintenance commands need to resolve registered cells regardless of
    lifecycle flags, while user-facing query surfaces need to distinguish:
    active=false means unavailable; unlisted=true means hidden from discovery
    but still addressable by exact name.
    """
    try:
        db = _open_registry_readonly()
        columns = {row[1] for row in db.execute("PRAGMA table_info(cells)")}
        prewarm_expr = "COALESCE(prewarm, 0)" if "prewarm" in columns else "0"
        stale_expr = (
            "refresh_stale_after_s" if "refresh_stale_after_s" in columns else "NULL"
        )
        row = db.execute(
            "SELECT id, name, path, corpus_path, cell_type, description, "
            "source_url, checksum, origin, "
            "lifecycle, refresh_interval, refresh_script, refresh_module, "
            "last_refresh_at, refresh_status, refresh_started_at, "
            "refresh_finished_at, refresh_error, source_signature, "
            "COALESCE(refresh_generation,0) AS refresh_generation, "
            "COALESCE(refresh_pending,0) AS refresh_pending, source_high_water, "
            "COALESCE(reconciliation_required,0) AS reconciliation_required, "
            "watch_path, watch_pattern, detector, detector_config, "
            "created_at, updated_at, COALESCE(unlisted, 0) as unlisted, "
            "COALESCE(allow_external,0) AS allow_external, "
            "COALESCE(active, 1) as active, "
            f"{prewarm_expr} as prewarm, "
            f"{stale_expr} as refresh_stale_after_s "
            "FROM cells WHERE name = ?",
            (name,),
        ).fetchone()
        db.close()
        return dict(row) if row else None
    except Exception:
        return None


def resolve_cell_for_path(file_path: str | Path) -> tuple[str, Path] | None:
    """Resolve a file path to its owning cell via longest corpus_path match.

    Used by the worker to determine which cell a file belongs to.
    Returns (cell_name, db_path) or None.
    """
    file_str = str(Path(file_path).resolve())
    try:
        db = _open_registry_readonly()
        row = db.execute("""
            SELECT name, path FROM cells
            WHERE corpus_path IS NOT NULL AND ? LIKE corpus_path || '%'
            ORDER BY LENGTH(corpus_path) DESC
            LIMIT 1
        """, (file_str,)).fetchone()
        db.close()
        if row:
            p = Path(row['path'])
            if p.exists():
                return row['name'], p
    except Exception:
        pass
    return None


def list_cells() -> list[dict]:
    """List all registered cells with metadata."""
    try:
        db = _open_registry_readonly()
        columns = {row[1] for row in db.execute("PRAGMA table_info(cells)")}
        prewarm_expr = "COALESCE(prewarm, 0)" if "prewarm" in columns else "0"
        stale_expr = (
            "refresh_stale_after_s" if "refresh_stale_after_s" in columns else "NULL"
        )
        rows = db.execute(
            "SELECT id, name, path, corpus_path, cell_type, description, "
            "source_url, checksum, "
            "lifecycle, refresh_interval, refresh_script, refresh_module, "
            "last_refresh_at, refresh_status, refresh_started_at, "
            "refresh_finished_at, refresh_error, source_signature, "
            "COALESCE(refresh_generation,0) AS refresh_generation, "
            "COALESCE(refresh_pending,0) AS refresh_pending, source_high_water, "
            "COALESCE(reconciliation_required,0) AS reconciliation_required, "
            "watch_path, watch_pattern, detector, detector_config, "
            "created_at, updated_at, COALESCE(unlisted, 0) as unlisted, "
            "COALESCE(allow_external,0) AS allow_external, "
            "COALESCE(active, 1) as active, "
            f"{prewarm_expr} as prewarm, "
            f"{stale_expr} as refresh_stale_after_s "
            "FROM cells ORDER BY name"
        ).fetchall()
        db.close()
        return [dict(r) for r in rows]
    except Exception:
        return []


def discover_cells() -> list[str]:
    """Discover active listed cells from registry.

    Returns sorted list of cell names for default discovery surfaces. Skips
    unlisted cells and inactive cells. Active unlisted cells remain resolvable
    by exact name through ``resolve_cell`` / ``get_cell_metadata``.
    """
    names = set()

    for cell in list_cells():
        if cell.get('unlisted'):
            continue
        if not cell.get('active', 1):
            continue
        p = Path(cell['path'])
        if p.exists():
            names.add(cell['name'])

    return sorted(names)


def discover_active_cells() -> list[str]:
    """Compatibility alias for callable, discoverable cells.

    Startup resource policy is owned by :func:`discover_prewarm_cells`.
    """
    return discover_cells()


def discover_prewarm_cells() -> list[str]:
    """Return callable cells explicitly selected for eager vector warmup."""
    names = []
    for cell in list_cells():
        if not cell.get('active', 1) or not cell.get('prewarm', 0):
            continue
        if Path(cell['path']).exists():
            names.append(cell['name'])
    return sorted(names)


def set_active(name: str, active: bool) -> bool:
    """Set query/lifecycle availability. Returns True if cell existed."""
    db = _open_registry()
    now = datetime.now(timezone.utc).isoformat()
    cursor = db.execute(
        "UPDATE cells SET active = ?, updated_at = ? WHERE name = ?",
        (1 if active else 0, now, name)
    )
    db.commit()
    updated = cursor.rowcount > 0
    db.close()
    return updated


def set_prewarm(name: str, prewarm: bool) -> bool:
    """Set eager startup cache policy without changing cell availability."""
    db = _open_registry()
    now = datetime.now(timezone.utc).isoformat()
    cursor = db.execute(
        "UPDATE cells SET prewarm = ?, updated_at = ? WHERE name = ?",
        (1 if prewarm else 0, now, name),
    )
    db.commit()
    updated = cursor.rowcount > 0
    db.close()
    return updated


def _parse_registry_ts(value: object) -> datetime | None:
    """Parse registry ISO timestamps, tolerating trailing Z."""
    if not value:
        return None
    try:
        text = str(value)
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except (TypeError, ValueError):
        return None


def classify_refresh_state(cell: dict, now: datetime | None = None) -> dict:
    """Return derived lifecycle status for a registry cell.

    Registry fields store only the last transition. This helper turns those
    raw fields into operational state for status displays and refresh policy:
    due, running age, and stale-running detection.
    """
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    lifecycle = cell.get('lifecycle') or 'static'
    status = cell.get('refresh_status')
    interval = cell.get('refresh_interval') or 0
    try:
        interval_s = int(interval or 0)
    except (TypeError, ValueError):
        interval_s = 0

    last_dt = _parse_registry_ts(
        cell.get('refresh_finished_at') or cell.get('last_refresh_at'))
    started_dt = _parse_registry_ts(cell.get('refresh_started_at'))
    if started_dt is None and status == 'running':
        started_dt = last_dt  # pre-receipt registry compatibility
    age_s = None
    if last_dt:
        age_s = max(0, int((now - last_dt).total_seconds()))

    # A running refresh is stale when it outlives the budget its cell declares
    # (refresh_stale_after_s, declared per cell from flex/limits.py when
    # the cell is registered or the registry opened).  A row read without one
    # (a read-only registry that predates this) is never classed stale.
    declared_stale = cell.get('refresh_stale_after_s')
    try:
        stale_after_s = int(declared_stale) if declared_stale else None
    except (TypeError, ValueError):
        stale_after_s = None
    is_running = status == 'running'
    is_error = (status or '').startswith('error')
    running_age_s = (max(0, int((now - started_dt).total_seconds()))
                     if started_dt else None)
    stale_running = bool(
        is_running and stale_after_s is not None
        and running_age_s is not None and running_age_s > stale_after_s)

    due = False
    if lifecycle == 'refresh':
        if stale_running:
            due = True
        elif is_running:
            due = False
        # A refresh module can commit a bounded slice and report more work.
        # Do not wait an entire interval before the scheduler resumes it.
        elif cell.get('refresh_pending'):
            due = True
        elif not last_dt:
            due = True
        elif interval_s:
            due = age_s is not None and age_s >= interval_s

    overdue = bool(
        lifecycle == 'refresh'
        and due
        and last_dt is not None
        and not is_running
        and not is_error
    )
    never_run = bool(
        lifecycle == 'refresh'
        and due
        and last_dt is None
        and not is_running
        and not is_error
    )

    if stale_running:
        effective_status = 'stale-running'
    elif overdue:
        effective_status = 'overdue'
    elif never_run:
        effective_status = 'never-run'
    else:
        effective_status = status or 'idle'

    if (cell.get('refresh_pending') or cell.get('reconciliation_required')
            or is_running or is_error):
        freshness = 'stale'
    elif last_dt is not None and status == 'ok':
        freshness = 'fresh'
    else:
        freshness = 'unknown'

    return {
        'effective_refresh_status': effective_status,
        'refresh_due': due,
        'refresh_stale': stale_running,
        'refresh_overdue': overdue,
        'refresh_never_run': never_run,
        'refresh_age_s': age_s,
        'refresh_stale_after_s': stale_after_s if is_running else None,
        'refresh_running_for_s': running_age_s if is_running else None,
        'freshness': freshness,
    }


def discover_refreshable() -> list[dict]:
    """Discover cells that need periodic refresh.

    Returns list of dicts with name, path, refresh_script, refresh_module,
    refresh_interval. Used by the daemon to know what to refresh and how.
    """
    results = []
    try:
        db = _open_registry()
        rows = db.execute("""
            SELECT name, path, lifecycle, refresh_script, refresh_module,
                   refresh_interval, last_refresh_at, refresh_status,
                   refresh_started_at, refresh_finished_at,
                   COALESCE(refresh_pending,0) AS refresh_pending,
                   COALESCE(reconciliation_required,0) AS reconciliation_required,
                   COALESCE(unlisted, 0) as unlisted,
                   COALESCE(active, 1) as active,
                   refresh_stale_after_s
            FROM cells
            WHERE lifecycle = 'refresh'
              AND refresh_interval IS NOT NULL
              AND (refresh_script IS NOT NULL OR refresh_module IS NOT NULL)
              AND COALESCE(active, 1) = 1
        """).fetchall()
        db.close()
        for r in rows:
            p = Path(r['path'])
            if p.exists():
                results.append(dict(r))
    except Exception:
        pass
    return results


def discover_watched() -> list[dict]:
    """Discover cells that watch file directories.

    Returns list of dicts with name, path, watch_path, watch_pattern.
    Used by the daemon to know what directories to monitor.
    """
    results = []
    try:
        db = _open_registry()
        rows = db.execute("""
            SELECT name, path, cell_type, refresh_module, refresh_script,
                   watch_path, watch_pattern, detector, detector_config,
                   COALESCE(unlisted, 0) as unlisted,
                   COALESCE(active, 1) as active
            FROM cells
            WHERE lifecycle = 'watch'
              AND watch_path IS NOT NULL
              AND COALESCE(active, 1) = 1
        """).fetchall()
        db.close()
        for r in rows:
            if Path(r['path']).exists() and Path(r['watch_path']).exists():
                results.append(dict(r))
    except Exception:
        pass
    return results


def mark_refresh_started(name: str, *, pending: int | None = None,
                         reconciliation_required: bool | None = None,
                         timestamp: str | None = None) -> None:
    """Record work beginning without advancing the committed freshness receipt."""
    try:
        db = _open_registry()
        ts = timestamp or datetime.now(timezone.utc).isoformat()
        db.execute(
            "UPDATE cells SET refresh_status='running', refresh_started_at=?, "
            "refresh_error=NULL, refresh_pending=COALESCE(?,refresh_pending), "
            "reconciliation_required=COALESCE(?,reconciliation_required), "
            "updated_at=? WHERE name=?",
            (ts, pending,
             None if reconciliation_required is None else int(reconciliation_required),
             ts, name),
        )
        db.commit()
        db.close()
    except Exception:
        pass


def mark_refresh_committed(name: str, *, source_signature: str | None = None,
                           source_high_water: str | None = None,
                           pending: int = 0,
                           timestamp: str | None = None) -> None:
    """Advance freshness only after the owning cell transaction committed."""
    try:
        db = _open_registry()
        ts = timestamp or datetime.now(timezone.utc).isoformat()
        db.execute(
            "UPDATE cells SET refresh_status='ok', last_refresh_at=?, "
            "refresh_finished_at=?, refresh_error=NULL, "
            "source_signature=COALESCE(?,source_signature), "
            "source_high_water=COALESCE(?,source_high_water), "
            "refresh_generation=COALESCE(refresh_generation,0)+1, "
            "refresh_pending=?, reconciliation_required=0, updated_at=? "
            "WHERE name=?",
            (ts, ts, source_signature, source_high_water, pending, ts, name),
        )
        db.commit()
        db.close()
    except Exception:
        pass


def mark_refresh_failed(name: str, error: str, *, pending: int | None = None,
                        reconciliation_required: bool = True,
                        timestamp: str | None = None) -> None:
    """Record failure while preserving the last successful completion receipt."""
    try:
        db = _open_registry()
        ts = timestamp or datetime.now(timezone.utc).isoformat()
        message = str(error)
        db.execute(
            "UPDATE cells SET refresh_status=?, refresh_error=?, "
            "refresh_pending=COALESCE(?,refresh_pending), "
            "reconciliation_required=?, updated_at=? WHERE name=?",
            (f"error: {message}", message, pending,
             int(bool(reconciliation_required)), ts, name),
        )
        db.commit()
        db.close()
    except Exception:
        pass


def update_refresh_status(name: str, status: str, timestamp: str | None = None):
    """Compatibility adapter onto start/commit/failure lifecycle receipts."""
    if status == 'running':
        mark_refresh_started(name, timestamp=timestamp)
    elif status == 'ok':
        mark_refresh_committed(name, timestamp=timestamp)
    elif status.startswith('error'):
        mark_refresh_failed(name, status.partition(':')[2].strip() or status,
                            timestamp=timestamp)
