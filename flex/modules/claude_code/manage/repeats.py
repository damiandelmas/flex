"""Which lines of a session file repeat another line that is kept.

Claude Code writes some lines again. A compaction copies earlier lines forward with copyOf; the prompts a hook keeps
through a compaction come back with rowSource "hook" and the compaction's time; and a branched session begins with its
parent's lines, each with forkedFrom. transcript and tool_uses leave these out, so that what happened once is one row.
A line is a repeat only when the very line it repeats is held: a session can begin with copies of lines nobody kept, a
parent can be hidden or held in part, and a hook also writes text of its own. Each repeat names its original, and the
views leave it out only while that original is a row that stands: one a rewind has replaced since, or one that never
became a row, leaves the repeat as the only place to read it. A branch read before its parent is
noted in _types_repeat_waiting and settled when the parent's lines come. The lines themselves stay in _raw_entries.
"""
from __future__ import annotations

import json
import sqlite3

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS _types_repeat (
    source_id TEXT NOT NULL, line_number INTEGER NOT NULL, kind TEXT NOT NULL, original TEXT,
    PRIMARY KEY (source_id, line_number)) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS _types_repeat_waiting (
    parent TEXT NOT NULL, uuid TEXT NOT NULL, source_id TEXT NOT NULL, line_number INTEGER NOT NULL,
    PRIMARY KEY (parent, uuid, source_id, line_number)) WITHOUT ROWID""",
)


def ensure(conn: sqlite3.Connection) -> None:
    for statement in SCHEMA:
        conn.execute(statement)
    if "original" not in {r[1] for r in conn.execute("PRAGMA table_info(_types_repeat)")}:
        conn.execute("ALTER TABLE _types_repeat ADD COLUMN original TEXT")


def _text(message) -> str | None:
    """What a user line says, without its pictures."""
    content = message.get("content") if isinstance(message, dict) else None
    if isinstance(content, list):
        content = "\n".join(b["text"] for b in content if isinstance(b, dict) and isinstance(b.get("text"), str))
    return content.strip() if isinstance(content, str) else None


def _uuids(conn, session_id: str) -> dict:
    """{a line's uuid: the id its row has}, the first line where a uuid stands twice."""
    held: dict[str, str] = {}
    for uuid, line in conn.execute("SELECT entry_uuid, line_number FROM _raw_entries WHERE source_id = ? AND entry_uuid IS NOT NULL ORDER BY line_number", (session_id,)):
        held.setdefault(uuid, f"{session_id}_{line}")
    return held


def _hidden(conn, session_id: str) -> bool:
    try:
        row = conn.execute("SELECT visible FROM _coding_agent_source_visibility WHERE source_id = ?", (session_id,)).fetchone()
    except sqlite3.OperationalError:
        return False
    return row is not None and row[0] == 0


def _first_said(conn, session_id: str) -> dict:
    """{what a user line says: the first line that says it}, without what a hook wrote first."""
    said: dict[str, int] = {}
    for line, content in conn.execute(
            "SELECT s.position, r.content FROM _edges_source s JOIN _types_message t ON t.chunk_id = s.chunk_id "
            "JOIN _raw_chunks r ON r.id = s.chunk_id WHERE s.source_id = ? AND +t.type = 'user_prompt' ORDER BY s.position", (session_id,)):
        said.setdefault((content or "").strip(), line)
    return said


def _from_a_hook(conn, session_id: str, line: int) -> bool:
    row = conn.execute("SELECT content FROM _raw_entries WHERE source_id = ? AND line_number = ?", (session_id, line)).fetchone()
    return row is not None and '"rowSource":"hook"' in row[0].replace('": "', '":"')


def mark(conn: sqlite3.Connection, session_id: str, lines) -> int:
    """Notes which of these (line number, type, text of the line) are repeats. Returns how many."""
    ensure(conn)
    copies, branched, kept = [], [], []
    for number, kind, text in lines:
        # A prompt typed while the agent was working is an attachment, and a user line of transcript.
        if kind not in ("user", "assistant", "attachment") or not any(k in text for k in ('"copyOf"', '"forkedFrom"', '"rowSource"')):
            continue
        try:
            entry = json.loads(text)
        except ValueError:
            continue
        came = entry.get("forkedFrom")
        if isinstance(entry.get("copyOf"), str):
            copies.append((number, entry["copyOf"]))
        elif isinstance(came, dict) and isinstance(came.get("sessionId"), str) and came["sessionId"] != session_id:
            branched.append((number, came["sessionId"], str(came.get("messageUuid") or entry.get("uuid"))))
        elif kind == "user" and entry.get("rowSource") == "hook" and _text(entry.get("message")):
            kept.append((number, _text(entry.get("message"))))
    found = []
    if copies:
        written = _uuids(conn, session_id)
        found += [(session_id, n, "copy", written[uuid]) for n, uuid in copies if uuid in written]
    for parent in {p for _, p, _ in branched}:
        held = {} if _hidden(conn, parent) else _uuids(conn, parent)
        for n, p, uuid in branched:
            if p != parent:
                continue
            if uuid in held:
                found.append((session_id, n, "branch", held[uuid]))
            else:
                conn.execute("INSERT OR IGNORE INTO _types_repeat_waiting VALUES (?, ?, ?, ?)", (parent, uuid, session_id, n))
    if kept:
        said = _first_said(conn, session_id)
        found += [(session_id, n, "kept", f"{session_id}_{said[text]}") for n, text in kept if said.get(text, n) < n and not _from_a_hook(conn, session_id, said[text])]
    # Branches of this session that were read before it.
    waiting = conn.execute("SELECT uuid, source_id, line_number FROM _types_repeat_waiting WHERE parent = ?", (session_id,)).fetchall()
    if waiting and not _hidden(conn, session_id):
        held = _uuids(conn, session_id)
        settled = [w for w in waiting if w[0] in held]
        found += [(s, n, "branch", held[u]) for u, s, n in settled]
        conn.executemany("DELETE FROM _types_repeat_waiting WHERE parent = ? AND uuid = ? AND source_id = ? AND line_number = ?", [(session_id, *w) for w in settled])
    conn.executemany("INSERT INTO _types_repeat VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET original = excluded.original", found)
    return len(found)
