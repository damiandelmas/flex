"""Who a user line of a session is from: its origin, as Claude Code records it, and the agent that signed its text.

Both can be read from what is stored, the origin from the line as written and the sender from the text, but reading them
for every prompt opens every prompt, and some are megabytes. So they are worked out once, when the line is stored, and
kept in _types_message. The rules stand here alone: change one, raise RULE, and fill() works every row out again before
the views over them are next installed.
"""
from __future__ import annotations

import json
import sqlite3

RULE = "2"  # which rules the stored rows follow

# human, peer, coordinator, task-notification or plugin; NULL where Claude Code did not say.
ORIGIN = """(SELECT CASE WHEN json_valid(n.content) THEN COALESCE(json_extract(n.content, '$.origin.kind'), json_extract(n.content, '$.attachment.origin.kind')) END
            FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position)"""

# The agent that signed the text, NULL for the person. A pasted note with words typed under it is the person's message,
# not the note's; the note may stand in a code fence, and what follows may be another signed note. Two forms
# of signature are read: [from ...], and <hc from="..."> where no [from ...] comes after it.
SENDER = """(CASE WHEN t.type = 'user_prompt' AND (instr(substr(r.content, 1, 60), '[from ') > 0 OR instr(substr(r.content, 1, 60), '<hc from="') > 0)
              AND NOT (ltrim(r.content, char(10, 13, 9, 32, 96)) LIKE '<pasted_content%' AND rtrim(r.content, char(10, 13, 9, 32, 96)) NOT LIKE '%</pasted_content%>'
                       AND replace(replace(r.content, char(10), ''), '`', '') NOT LIKE '%</pasted_content id="____">[from %'
                       AND replace(replace(r.content, char(10), ''), '`', '') NOT LIKE '%</pasted_content id="____"><hc from=%') THEN
         (SELECT CASE WHEN words LIKE '[from %]%' THEN substr(words, 7, instr(words, ']') - 7) ELSE substr(tag, 1, instr(tag, '"') - 1) END
            FROM (SELECT CASE WHEN tag IS NULL THEN substr(r.content, instr(r.content, '[from '))
                              ELSE ltrim(substr(tag, instr(tag, '>') + 1), char(10, 13, 9, 32)) END AS words, tag
                    FROM (SELECT CASE WHEN instr(substr(r.content, 1, 60), '<hc from="') > 0
                                      THEN substr(r.content, instr(r.content, '<hc from="') + 10) END AS tag))) END)"""

_ROWS = f"""SELECT {ORIGIN}, {SENDER}, t.chunk_id FROM _types_message t
    JOIN _raw_chunks r ON r.id = t.chunk_id JOIN _edges_source s ON s.chunk_id = t.chunk_id WHERE +t.type = 'user_prompt'"""
_UPDATE = "UPDATE _types_message SET origin = ?, sender = ? WHERE chunk_id = ? AND (origin IS NOT ? OR sender IS NOT ?)"


def ensure(conn: sqlite3.Connection) -> bool:
    """Gives the messages their two columns. False where there is no table of messages yet."""
    held = {r[1] for r in conn.execute("PRAGMA table_info(_types_message)")}
    for column in ("origin", "sender"):
        if held and column not in held:
            conn.execute(f"ALTER TABLE _types_message ADD COLUMN {column} TEXT")
    if held:
        # Only the rows that have an origin: an index that also held the rest would draw a search by time to it.
        conn.execute("CREATE INDEX IF NOT EXISTS idx_types_message_origin ON _types_message(origin) WHERE origin IS NOT NULL")
    return bool(held)


def _store(conn: sqlite3.Connection, rows) -> int:
    before = conn.total_changes
    conn.executemany(_UPDATE, [(o, s, i, o, s) for o, s, i in rows])
    return conn.total_changes - before


def mark(conn: sqlite3.Connection, session_id: str, lines) -> int:
    """Stores who these lines of a session are from. Returns how many rows changed."""
    ensure(conn)
    return _store(conn, conn.execute(
        _ROWS + " AND t.chunk_id IN (SELECT ? || '_' || value FROM json_each(?))", (session_id, json.dumps(list(lines)))).fetchall())


def filled(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT value FROM _meta WHERE key = 'speaker_rule'").fetchone()
    return row is not None and row[0] == RULE


def fill(conn: sqlite3.Connection, batch: int = 20000) -> int:
    """Works out every row stored before these rules, a batch at a time, so that a new message never waits long.

    What is found is found before the write begins, and a fill that is stopped goes on where it was.
    """
    if not ensure(conn):
        return 0
    conn.execute("CREATE TABLE IF NOT EXISTS _meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.commit()
    if filled(conn):
        return 0
    key = f"speaker_fill_{RULE}"
    row = conn.execute("SELECT value FROM _meta WHERE key = ?", (key,)).fetchone()
    done, changed = int(row[0]) if row else 0, 0
    last = conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM _types_message").fetchone()[0]
    while done < last:
        rows = conn.execute(_ROWS + " AND t.rowid > ? AND t.rowid <= ?", (done, done + batch)).fetchall()
        done += batch
        changed += _store(conn, rows)
        conn.execute("INSERT OR REPLACE INTO _meta (key, value) VALUES (?, ?)", (key, str(done)))
        conn.commit()
    conn.execute("INSERT OR REPLACE INTO _meta (key, value) VALUES ('speaker_rule', ?)", (RULE,))
    conn.execute("DELETE FROM _meta WHERE key = ?", (key,))
    conn.commit()
    return changed
