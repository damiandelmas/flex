"""One code file's rows: written when it changes, deleted when it goes."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path

from flex import skip
from flex.compile import code

SCHEMA = """
CREATE TABLE IF NOT EXISTS _types_filesystem (
    chunk_id      TEXT PRIMARY KEY,
    file_kind     TEXT NOT NULL DEFAULT 'code',
    chunk_kind    TEXT NOT NULL DEFAULT 'definition',
    section_title TEXT,
    section_type  TEXT,
    position      INTEGER,
    depth         INTEGER,
    container_id  TEXT,
    content_hash  TEXT,
    language      TEXT,
    start_line    INTEGER,
    end_line      INTEGER,
    signature     TEXT,
    extraction_state TEXT NOT NULL DEFAULT 'ok'
);
CREATE TABLE IF NOT EXISTS _edges_import (
    source_id TEXT NOT NULL,   -- the importing file
    module    TEXT NOT NULL,   -- 'os', 'flex.core', './state'
    name      TEXT,            -- the imported name; NULL where the module itself is imported
    PRIMARY KEY (source_id, module, name)
);
CREATE INDEX IF NOT EXISTS _edges_import_module ON _edges_import(module);
CREATE TABLE IF NOT EXISTS _code_calls (
    source_id TEXT NOT NULL,
    caller_id TEXT NOT NULL,
    name      TEXT NOT NULL,   -- what is called, as it is written there
    lines     TEXT NOT NULL,   -- JSON
    PRIMARY KEY (source_id, caller_id, name)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _edges_fs_identity (
    source_id TEXT PRIMARY KEY,
    file_uuid TEXT
);
CREATE TABLE IF NOT EXISTS _code_source_state (
    source_id    TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL,
    size_bytes   INTEGER NOT NULL,
    mtime_ns     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS _edges_tree (
    id TEXT NOT NULL, parent_id TEXT, branch_at TEXT, relation TEXT NOT NULL, depth INTEGER DEFAULT 0,
    PRIMARY KEY (id, parent_id)
);
CREATE INDEX IF NOT EXISTS idx_tree_parent ON _edges_tree(parent_id);
"""


def walk(root: Path):
    """The code files under a folder, without what flex skips."""
    for folder, _folders, names in skip.walk(root, skip.names("code")):
        for name in names:
            if os.path.splitext(name)[1][1:] in code.EXTENSIONS:
                yield Path(folder) / name


def delete(db: sqlite3.Connection, path: str) -> None:
    """Every row of one file."""
    ids = [row[0] for row in db.execute("SELECT chunk_id FROM _edges_source WHERE source_id = ?", (path,))]
    for table, column in (("_raw_chunks", "id"), ("_types_filesystem", "chunk_id"), ("_edges_tree", "id")):
        db.executemany(f"DELETE FROM {table} WHERE {column} = ?", ((i,) for i in ids))
    for table in ("_edges_source", "_edges_import", "_code_calls", "_edges_fs_identity", "_code_source_state", "_raw_sources"):
        db.execute(f"DELETE FROM {table} WHERE source_id = ?", (path,))


def _identity(db: sqlite3.Connection, path: str) -> str | None:
    """The file's lasting id, by which other databases know it; a file without one is still indexed."""
    try:
        from flex.modules.identity import get_instance
        named = str(Path(path))                     # as the system writes it, as elsewhere
        return get_instance(db).assign_batch([named]).get(named)
    except Exception:
        return None


def index(db: sqlite3.Connection, path: str, *, force: bool = False) -> bool:
    """Write one file's rows; False when its text is the one already held."""
    file = Path(path)
    try:
        text, stat = file.read_text(encoding="utf-8", errors="ignore"), file.stat()
    except FileNotFoundError:
        return False
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    state = (path, digest, stat.st_size, stat.st_mtime_ns)
    held = db.execute("SELECT content_hash FROM _code_source_state WHERE source_id = ?", (path,)).fetchone()
    if held and held[0] == digest and not force:
        db.execute("INSERT OR REPLACE INTO _code_source_state VALUES (?,?,?,?)", state)
        return False
    extension = file.suffix[1:]
    said = code.read(text, extension, path)
    identity = db.execute("SELECT file_uuid FROM _edges_fs_identity WHERE source_id = ?", (path,)).fetchone()
    identity = identity[0] if identity else _identity(db, path)
    delete(db, path)
    db.execute("INSERT INTO _raw_sources (source_id, title) VALUES (?,?)", (path, file.name))
    if identity:
        db.execute("INSERT INTO _edges_fs_identity VALUES (?,?)", (path, identity))
    nodes = said["nodes"]
    db.executemany("INSERT OR IGNORE INTO _raw_chunks (id, content) VALUES (?,?)", ((n["id"], n["content"]) for n in nodes))
    db.executemany("INSERT OR IGNORE INTO _edges_source (chunk_id, source_id) VALUES (?,?)", ((n["id"], path) for n in nodes))
    db.executemany(
        "INSERT OR IGNORE INTO _types_filesystem (chunk_id, section_title, section_type, position, depth, container_id, content_hash, "
        "language, start_line, end_line, signature, extraction_state) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        ((n["id"], n["section_title"], n["section_type"], n["position"], n["depth"], n["container_id"],
          hashlib.sha256(n["content"].encode("utf-8")).hexdigest(), extension, n["start_line"], n["end_line"], n["signature"],
          "ok" if said["whole"] else "degraded") for n in nodes))
    db.executemany("INSERT OR IGNORE INTO _edges_tree (id, parent_id, relation, depth) VALUES (?,?,'subsection',?)",
                   ((n["id"], n["container_id"], n["depth"]) for n in nodes))
    calls: dict[tuple, list] = {}
    for i, name, line, _column in said["calls"]:
        lines = calls.setdefault((nodes[i]["id"], name), [])
        if line not in lines:
            lines.append(line)
    db.executemany("INSERT INTO _code_calls VALUES (?,?,?,?)",
                   ((path, caller, name, json.dumps(lines)) for (caller, name), lines in calls.items()))
    db.executemany("INSERT OR IGNORE INTO _edges_import VALUES (?,?,?)", ((path, *found) for found in said["imports"]))
    db.execute("INSERT INTO _code_source_state VALUES (?,?,?,?)", state)
    return True
