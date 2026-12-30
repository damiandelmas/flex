"""Give past sessions what the loader now does as lines arrive.

A message typed while the agent was working becomes a prompt of its own, and a
session that was rewound has its branches numbered from all of its lines. Both
use the loader's own functions. Running it twice changes nothing.

    python -m flex.modules.claude_code.manage.repair_messages CELL.db [--dry-run] [--session ID ...]
"""
from __future__ import annotations

import argparse
import collections
import json
import sqlite3
import time

from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.manage import speaker
from flex.modules.claude_code.manage.observations import upsert_observation

# The first three terms are those of idx_raw_entries_kind, which finds the lines.
QUEUED = """
    SELECT source_id, line_number, content, timestamp FROM _raw_entries
    WHERE entry_type = 'attachment'
      AND CASE WHEN json_valid(content) THEN json_extract(content,'$.subtype') END IS NULL
      AND CASE WHEN json_valid(content) THEN json_extract(content,'$.attachment.type') END = 'queued_command'"""


def missing(conn, sessions=None) -> dict:
    """{session: [chunk]} of typed messages that have no row."""
    found = collections.defaultdict(list)
    for source, line, text, ts in conn.execute(QUEUED).fetchall():
        if sessions and source not in sessions:
            continue
        entry = json.loads(text)
        typed = w.typed_while_working(entry)
        if typed and not conn.execute("SELECT 1 FROM _raw_chunks WHERE id = ?", (f"{source}_{line}",)).fetchone():
            found[source].append(w._queued_chunk(source, line, entry, typed, ts))
    return found


def repair(conn, sessions=None, dry_run=False, pause=0.02) -> dict:
    done = collections.Counter(typed=0, sessions_with_typed=0, sessions_renumbered=0, messages_renumbered=0)
    for source, chunks in missing(conn, sessions).items():
        done["sessions_with_typed"] += 1
        if dry_run:
            done["typed"] += len(chunks)
            continue
        _would_change(conn, source)         # read before the lock is asked for
        with _write(conn):
            for chunk in chunks:
                if w.insert_chunk_atom(conn, chunk):
                    # Counted, but the session's start and end stay as they are.
                    conn.execute("UPDATE _raw_sources SET message_count = message_count + 1 WHERE source_id = ?", (source,))
                    upsert_observation(conn, chunk["id"])
                    done["typed"] += 1
            speaker.mark(conn, source, [chunk["chunk_number"] for chunk in chunks])
            changed = w.number_branches(conn, source)       # with the rows, or neither
        done["sessions_renumbered"] += bool(changed)
        done["messages_renumbered"] += changed
        time.sleep(pause)
    for source in sessions or [r[0] for r in conn.execute("SELECT source_id FROM _raw_sources ORDER BY source_id")]:
        changed = _would_change(conn, source)
        if changed and not dry_run:
            with _write(conn):
                changed = w.number_branches(conn, source)
            time.sleep(pause)
        done["sessions_renumbered"] += bool(changed)
        done["messages_renumbered"] += changed
    return dict(done)


def _would_change(conn, source) -> int:
    """Worked out before the lock is asked for: most sessions need nothing."""
    return w.number_branches(conn, source, dry_run=True)


class _write:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        self.conn.execute("BEGIN IMMEDIATE")

    def __exit__(self, kind, *_):
        self.conn.rollback() if kind else self.conn.commit()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("cell")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--session", action="append")
    a = p.parse_args()
    db = sqlite3.connect(f"file:{a.cell}?mode=ro" if a.dry_run else a.cell, uri=a.dry_run, timeout=60, isolation_level=None)
    t = time.time()
    print(json.dumps({**repair(db, a.session, a.dry_run), "seconds": round(time.time() - t)}))
