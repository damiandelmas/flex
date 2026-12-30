"""What Claude Code writes beside its session files, kept whole.

A session file is only part of a session's record. An output too large for the
conversation goes to <session>/tool-results/, a subagent's type and description
to agent-<id>.meta.json, a file as it was before an edit to file-history/, a workflow's script and log to files of their own; the
prompts a person typed are in history.jsonl, and pasted text, tasks, teams,
jobs and plans have folders beside projects/. Each file is one row here, under
its own path, its body in _raw_content by hash. Nothing is interpreted: views
read the bodies. A row stays when its file goes.

Session files themselves are read by the worker, line by line, and are not
stored twice; only the unread one of two that disagree is kept here. Credentials, keys and settings are never read: the folders below
are named one by one.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

# Folders of a Claude home whose files are about sessions.
HOME_FOLDERS = ("paste-cache", "tasks", "teams", "jobs", "plans")
# A folder of projects/<project>/ that is no session's but is Claude Code's own.
PROJECT_FOLDERS = ("memory",)
NEVER = (".key", ".lock", ".pem")
COMMIT_S = 0.3          # the live lane waits while the lock is held
QUIET_S = 2             # a file still being written is left for the next look


def ensure_session_files(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _raw_session_files (
            path TEXT PRIMARY KEY,
            session_id TEXT,
            name TEXT NOT NULL,
            size INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            content_hash TEXT NOT NULL,
            stored_at INTEGER NOT NULL
        )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_rsf_name ON _raw_session_files(name)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_rsf_session ON _raw_session_files(session_id)")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _raw_history (
            path TEXT NOT NULL,
            line_number INTEGER NOT NULL,
            session_id TEXT,
            timestamp INTEGER,
            content TEXT NOT NULL,
            PRIMARY KEY (path, line_number)
        )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_rh_session ON _raw_history(session_id)")


def is_session_file(path: Path) -> bool:
    """Whether the worker reads this .jsonl as a session: not a workflow's log,
    nor an output or a download that happens to be JSON lines."""
    return (path.suffix == ".jsonl" and path.name != "journal.jsonl"
            and not {"tool-results", "remote-control", "connector-downloads", "scratchpad"} & set(path.parts))


def _walk(top: Path):
    stack = [top]
    while stack:
        try:
            with os.scandir(stack.pop()) as entries:
                for e in entries:
                    if e.is_symlink():
                        continue
                    if e.is_dir():
                        if e.name != ".git":
                            stack.append(Path(e.path))
                    elif e.is_file() and not e.name.endswith(NEVER):
                        yield Path(e.path)
        except OSError:
            continue


def files_of(home: Path, prompt_history: bool = True):
    """(path, session id or None) of every such file under one Claude home."""
    projects = home / "projects"
    for project in _dirs(projects):
        index = project / "sessions-index.json"
        if index.is_file() and not index.is_symlink():
            yield index, None
        for folder in _dirs(project):
            if folder.name in PROJECT_FOLDERS:
                for path in _walk(folder):
                    yield path, None
            elif _is_session_id(folder.name):
                for path in _walk(folder):
                    if not is_session_file(path):
                        yield path, folder.name
    # Copies of files from before an edit, a folder for each session. The lines
    # that name them (file-history-snapshot, file-history-delta) are in _raw_entries.
    for folder in _dirs(home / "file-history"):
        for path in _walk(folder):
            yield path, folder.name
    for name in HOME_FOLDERS:
        if name == "paste-cache" and not prompt_history:
            continue
        if not (home / name).is_symlink():
            for path in _walk(home / name):
                yield path, None


def _dirs(top: Path):
    if top.is_symlink():
        return []           # an account's folder that is another home's: read there
    try:
        with os.scandir(top) as entries:
            return sorted(Path(e.path) for e in entries if e.is_dir() and not e.is_symlink())
    except OSError:
        return []


def _is_session_id(name: str) -> bool:
    return len(name) == 36 and [len(p) for p in name.split("-")] == [8, 4, 4, 4, 12]


def store_file(conn, path: Path, session_id: str | None, known) -> int:
    """Store one file if it changed. Returns the bytes stored, or -1 for none."""
    try:
        before = path.stat()
        if known == (before.st_size, before.st_mtime_ns):
            return -1
        data = path.read_bytes()
        after = path.stat()
    except OSError:
        return -1
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        return -1           # changed under us: the next look takes it
    try:
        body = data.decode("utf-8")
    except UnicodeDecodeError:
        body = data
    digest = hashlib.sha256(data).hexdigest()
    conn.execute(
        "INSERT OR IGNORE INTO _raw_content (hash, content, tool_name, byte_length, first_seen) VALUES (?,?,?,?,?)",
        (digest, body, "_session_file", len(data), int(before.st_mtime)))
    conn.execute(
        "INSERT INTO _raw_session_files VALUES (?,?,?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET "
        "session_id=excluded.session_id, size=excluded.size, mtime_ns=excluded.mtime_ns, "
        "content_hash=excluded.content_hash, stored_at=excluded.stored_at",
        (str(path), session_id, path.name, before.st_size, before.st_mtime_ns, digest, int(time.time())))
    return len(data)


def scan_session_files(conn: sqlite3.Connection, homes, deadline: float | None = None) -> dict:
    """Store every new or changed file under these Claude homes. Past ``deadline``
    (time.time()) it stops, and says so with 'deadline_hit'."""
    from flex import settings
    # What a person typed is in the session too; this is Claude Code's separate record.
    prompt_history = settings.get("prompt_history", settings.database_of(conn))
    ensure_session_files(conn)
    conn.commit()
    known = {r[0]: (r[1], r[2]) for r in conn.execute("SELECT path, size, mtime_ns FROM _raw_session_files")}
    files = size = 0
    began = None
    for home in homes:
        for path, session_id in files_of(Path(home), prompt_history):
            stored = store_file(conn, path, session_id, known.get(str(path)))
            if stored < 0:
                continue
            files, size, began = files + 1, size + stored, began or time.monotonic()
            if time.monotonic() - began > COMMIT_S:
                conn.commit()
                time.sleep(0.12)        # a waiting writer looks again after 0.1 s
                began = None
                if deadline is not None and time.time() >= deadline:
                    return {"files": files, "bytes": size, "deadline_hit": 1}
        if prompt_history:
            size += _scan_history(conn, Path(home) / "history.jsonl")
    conn.commit()
    return {"files": files, "bytes": size}


def _scan_history(conn, path: Path) -> int:
    """The prompts typed in this home, one row per line; only new lines are read in."""
    if not path.is_file() or path.is_symlink():
        return 0
    last = conn.execute("SELECT COALESCE(MAX(line_number), 0) FROM _raw_history WHERE path = ?",
                        (str(path),)).fetchone()[0]
    size = 0
    with open(path, "rb") as lines:
        for number, raw in enumerate(lines, 1):
            if number <= last:
                continue
            if not raw.endswith(b"\n"):
                break               # still being written
            text = raw.decode("utf-8", errors="replace")
            try:
                entry = json.loads(text)
            except ValueError:
                entry = {}
            if not isinstance(entry, dict):
                entry = {}
            stamp = entry.get("timestamp")
            conn.execute("INSERT OR IGNORE INTO _raw_history VALUES (?,?,?,?,?)",
                         (str(path), number, entry.get("sessionId"),
                          stamp // 1000 if isinstance(stamp, int) else None, text))
            size += len(raw)
    return size


def store_beside(conn: sqlite3.Connection, session_file: Path) -> int:
    """The newest files beside one session file, as its lines arrive: its saved
    outputs, or a subagent's own details. The full pass covers the rest."""
    if session_file.name.startswith("agent-"):
        root = next((p for p in session_file.parents if _is_session_id(p.name)), None)
        candidates = [session_file.with_suffix(".meta.json")]
    else:
        root, candidates = session_file.with_suffix(""), []
    if root is None:
        return 0
    now, stored = time.time(), 0
    try:
        with os.scandir(root / "tool-results") as entries:
            candidates += [Path(e.path) for e in entries if e.is_file(follow_symlinks=False)
                           and QUIET_S < now - e.stat().st_mtime < 900]
    except OSError:
        pass
    for path in candidates:
        row = conn.execute("SELECT size, mtime_ns FROM _raw_session_files WHERE path = ?", (str(path),)).fetchone()
        if not path.is_symlink() and store_file(conn, path, root.name, row) >= 0:
            stored += 1
    return stored


if __name__ == "__main__":
    # python -m flex.modules.claude_code.compile.session_files CELL.db HOME [HOME ...]
    db = sqlite3.connect(sys.argv[1], timeout=60)
    print(json.dumps(scan_session_files(db, sys.argv[2:])))
