"""flex's settings: rows in the registry, read by one function.

    INSERT INTO settings(name, value) VALUES ('check_every', '900');
    INSERT INTO settings(database, name, value) VALUES ('pi', 'check_every', '3600');

``settings`` in registry.db is the only place where a setting is changed. A
database's own value is used first, then the one for ``*``, all of flex, then the
default here. A list that hides something or leaves something out is joined
instead: both apply. ``setting_names`` says what can be set, and triggers refuse
any other name, a database that is not registered, and a value of the wrong type.
``settings_history`` holds every change, whichever program made it.

A view cannot read another database. ``exclude_paths`` is therefore written into
the databases whose views use it, by the worker (``into_views``).

Only the standard library is used, so a script outside flex's own environment can
read a setting: ``python3 -m flex.settings get NAME [DATABASE]``.
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from typing import NamedTuple

from flex.skip import DEFAULT as _SKIP


class Setting(NamedTuple):
    name: str
    type: str                # array, object, integer, text or boolean
    default: object
    description: str
    joined: bool = False     # a database's list is added to the one for '*'


NAMES = {s.name: s for s in (
    Setting("skip", "object", _SKIP,
            "Names of folders and files never read: everywhere, and besides those, code for code databases"),
    Setting("exclude_session_roots", "array", [],
            "Folders whose sessions are hidden", joined=True),
    Setting("exclude_paths", "array", [],
            "Plain parts of paths; a tool call on a file whose path contains one is left out of the views and of enrichment",
            joined=True),
    Setting("exclude_tools", "array", [],
            "Tool names, * for any, whose calls are not stored when sessions are read", joined=True),
    Setting("claude_homes", "array", [],
            "Claude folders read beside ~/.claude; a pattern takes in folders made later"),
    Setting("codex_homes", "array", [],
            "Codex folders read beside the first; each a folder, or an object with codex_home, sessions_dir, state_db"),
    Setting("prompt_history", "boolean", True,
            "Claude Code's separate record of typed prompts and pasted text is stored; the sessions hold them either way"),
    Setting("keep_copies", "boolean", False,
            "A copy of each file, page and picture a session touched is kept in ~/.soma/content-store; without it only its fingerprint is"),
    Setting("check_every", "integer", 60,
            "Seconds between full checks of a source on this computer"),
    Setting("check_coverage", "boolean", False,
            "Read by tools outside flex that check how far a database is embedded; flex itself does nothing with it"),
    Setting("alert_to", "object", {},
            "Read by tools outside flex: who is told when a service fails, by the service's name, with * for the rest"),
    Setting("writable", "array", ["ledger"],
            "Databases that may be changed through flexSQL, by the flex tool or in a terminal, * for all; the others are only read"),
    Setting("publish", "boolean", False,
            "Read by tools outside flex that publish databases; flex itself publishes nothing"),
    Setting("vec_search", "text", "qdrant",
            "What searches by meaning where a database says nothing: qdrant, or sqlite-vec where setup could not install Qdrant"),
)}

_TABLES = """
CREATE TABLE IF NOT EXISTS setting_names (
  name          TEXT PRIMARY KEY,
  description   TEXT NOT NULL,
  type          TEXT NOT NULL,
  default_value TEXT CHECK (json_valid(default_value)),
  joined        INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS settings (
  database TEXT NOT NULL DEFAULT '*',
  name     TEXT NOT NULL,
  value    TEXT NOT NULL CHECK (json_valid(value)),
  PRIMARY KEY (database, name)
);
CREATE TABLE IF NOT EXISTS settings_history (
  at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  database TEXT NOT NULL,
  name     TEXT NOT NULL,
  value    TEXT
);
"""

_CHECK = """
  SELECT RAISE(ABORT, 'unknown setting; the names are in setting_names')
   WHERE NOT EXISTS (SELECT 1 FROM setting_names WHERE name = NEW.name);
  SELECT RAISE(ABORT, 'unknown database; the names are in cells, and * is all of flex')
   WHERE NEW.database <> '*' AND NOT EXISTS (SELECT 1 FROM cells WHERE name = NEW.database);
  SELECT RAISE(ABORT, 'wrong type for this setting; setting_names says which')
   WHERE json_valid(NEW.value) AND CASE json_type(NEW.value) WHEN 'true' THEN 'boolean' WHEN 'false' THEN 'boolean'
         ELSE json_type(NEW.value) END IS NOT (SELECT type FROM setting_names WHERE name = NEW.name);
"""

_TRIGGERS = "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS settings_check_{event.lower()} BEFORE {event} ON settings BEGIN {_CHECK} END;\n"
    f"CREATE TRIGGER IF NOT EXISTS settings_log_{event.lower()} AFTER {event} ON settings BEGIN\n"
    "  INSERT INTO settings_history(database, name, value) VALUES (NEW.database, NEW.name, NEW.value); END;"
    for event in ("INSERT", "UPDATE")
) + """
CREATE TRIGGER IF NOT EXISTS settings_log_delete AFTER DELETE ON settings BEGIN
  INSERT INTO settings_history(database, name, value) VALUES (OLD.database, OLD.name, NULL); END;
"""


def ensure(db: sqlite3.Connection) -> None:
    """Make the tables in the registry, and bring setting_names up to this version."""
    if db.execute("SELECT 1 FROM sqlite_master WHERE name = 'settings_log_delete'").fetchone() is None:
        db.executescript(_TABLES + _TRIGGERS)
    want = {(s.name, s.description, s.type, json.dumps(s.default), int(s.joined)) for s in NAMES.values()}
    have = {tuple(r) for r in db.execute("SELECT name, description, type, default_value, joined FROM setting_names")}
    if want != have:
        db.execute("DELETE FROM setting_names")
        db.executemany("INSERT INTO setting_names VALUES (?, ?, ?, ?, ?)", sorted(want))
        db.commit()


def registry_path() -> Path:
    if os.environ.get("FLEX_HOME"):
        return Path(os.environ["FLEX_HOME"]) / "registry.db"
    loaded = sys.modules.get("flex.registry")
    return Path(loaded.REGISTRY_DB) if loaded else Path.home() / ".flex" / "registry.db"


_seen: dict = {}      # registry path -> (what its files looked like, {(database, name): value})


def _rows(path: Path | None = None) -> dict:
    """What is set. Read again only when the registry's files have changed."""
    path = Path(path or registry_path())
    look = []
    for part in (path, Path(f"{path}-wal")):
        try:
            stat = part.stat()
            look.append((stat.st_mtime_ns, stat.st_size))
        except FileNotFoundError:
            look.append(None)
    if look[0] is None:
        return {}
    if path in _seen and _seen[path][0] == look:
        return _seen[path][1]
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'settings'").fetchone():
            rows = {(d, n): json.loads(v) for d, n, v in db.execute("SELECT database, name, value FROM settings")}
        else:
            rows = {}
    _seen[path] = (look, rows)
    return rows


def get(name: str, database: str | None = None, *, path: Path | None = None):
    """The value of a setting, for one database or for all of flex."""
    setting, rows = NAMES[name], _rows(path)
    everywhere, own = rows.get(("*", name)), rows.get((database, name)) if database else None
    if setting.joined:
        joined = [*(setting.default if everywhere is None else everywhere), *(own or ())]
        return [v for i, v in enumerate(joined) if v not in joined[:i]]
    value = own if own is not None else everywhere
    return setting.default if value is None else value


def databases_with(name: str, *, path: Path | None = None) -> list[str]:
    """The databases on which a boolean setting is on, by a row of their own."""
    return sorted(d for (d, n), v in _rows(path).items() if n == name and d != "*" and v is True)


def alert_to(service: str) -> str | None:
    """Who is told when this service fails."""
    told = get("alert_to")
    return told.get(service.removesuffix(".service")) or told.get("*")


def database_of(conn: sqlite3.Connection) -> str | None:
    """The registered name of an open database."""
    try:
        file = next((r[2] for r in conn.execute("PRAGMA database_list") if r[1] == "main"), "")
    except sqlite3.DatabaseError:       # a caller's authorizer may refuse the pragma
        return None
    if not file or not registry_path().exists():
        return None
    with closing(sqlite3.connect(f"file:{registry_path()}?mode=ro", uri=True, timeout=10)) as db:
        cells = [(n, p) for n, p in db.execute("SELECT name, path FROM cells") if p]
    real = os.path.realpath(file)
    return (next((n for n, p in cells if p == file), None)
            or next((n for n, p in cells if os.path.realpath(p) == real), None))


def into_views(conn: sqlite3.Connection, database: str) -> bool:
    """Write exclude_paths into the database whose views read it; True if it changed."""
    row = conn.execute("SELECT value FROM _meta WHERE key = 'exclude_paths'").fetchone()
    value = json.dumps(get("exclude_paths", database), ensure_ascii=False)
    if value == (row[0] if row else "[]"):
        return False
    from flex.core import set_meta
    set_meta(conn, "exclude_paths", value)
    conn.commit()
    return True


def put(name: str, value, database: str = "*") -> None:
    """Set one, for all of flex or for one database. The registry's triggers refuse a wrong name or type."""
    from contextlib import closing
    from flex import registry
    registry._open_registry().close()       # makes the registry where there is none
    with closing(sqlite3.connect(registry.REGISTRY_DB, timeout=30)) as db, db:
        ensure(db)
        db.execute("INSERT INTO settings(database, name, value) VALUES (?, ?, ?) "
                   "ON CONFLICT(database, name) DO UPDATE SET value = excluded.value", (database, name, json.dumps(value, ensure_ascii=False)))


def export(path: Path | None = None) -> str:
    """The statements that make the same settings again."""
    quote = lambda text: "'" + text.replace("'", "''") + "'"
    lines = ["-- flex's settings. Run it on the other computer's registry, with writing allowed there for the moment:",
             "--   flex settings set writable '*'; flexsql ~/.flex/registry.db < settings.sql",
             "-- This file sets writable again where it was set here.",
             "-- A setting for one database needs that database to be registered first."]
    for (database, name), value in sorted(_rows(path).items()):
        text = json.dumps(value, ensure_ascii=False)
        lines.append(f"INSERT INTO settings(database, name, value) VALUES ({quote(database)}, {quote(name)}, {quote(text)}) "
                     "ON CONFLICT(database, name) DO UPDATE SET value = excluded.value;")
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args[:1] == ["get"] and len(args) in (2, 3) and args[1] in NAMES:
        print(json.dumps(get(args[1], args[2] if len(args) == 3 else None), ensure_ascii=False))
    elif args[:1] == ["alert-to"] and len(args) == 2:
        print(alert_to(args[1]) or "")
    elif args == ["export"]:
        print(export(), end="")
    else:
        print("usage: python -m flex.settings get NAME [DATABASE] | alert-to SERVICE | export", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
