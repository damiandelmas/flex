"""Backfill the native-record tables for sessions loaded before they existed.

The loaders keep source lines as written: every line for Claude Code
(``_raw_entries``), every line that produced no chunk for Codex
(``_raw_records``). Sessions loaded earlier lack some, and the incremental loaders never revisit lines at or below the
last chunk they stored, so this reads each source file once and fills the gap.
Beside those two tables it writes only who a user line is from, which is read
from the line: no chunk or vector changes, so nothing is re-embedded. Idempotent (INSERT OR IGNORE).

    python -m flex.modules.claude_code.manage.backfill_native claude_code CELL.db
    python -m flex.modules.claude_code.manage.backfill_native codex CELL.db
    add --dry-run to count what would be written
"""

from __future__ import annotations

import json
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

from flex.modules.claude_code.manage.speaker import mark as mark_speaker

_CC_DDL = """
CREATE TABLE IF NOT EXISTS _raw_entries (
    source_id TEXT NOT NULL, line_number INTEGER NOT NULL, entry_type TEXT,
    entry_uuid TEXT, parent_uuid TEXT, timestamp INTEGER, content TEXT NOT NULL,
    PRIMARY KEY (source_id, line_number))"""
_CODEX_DDL = """
CREATE TABLE IF NOT EXISTS _raw_records (
    source_id TEXT NOT NULL, record_number INTEGER NOT NULL, record_type TEXT,
    payload_type TEXT, content TEXT NOT NULL,
    PRIMARY KEY (source_id, record_number))"""


def _epoch(value):
    if not value:
        return None
    try:
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def _chunk_numbers(conn, session_id) -> set[int]:
    return {r[0] for r in conn.execute(
        "SELECT tm.chunk_number FROM _types_message tm "
        "JOIN _edges_source es ON es.chunk_id = tm.chunk_id WHERE es.source_id = ?",
        (session_id,))}


def backfill_claude_code(conn: sqlite3.Connection, *, dry_run: bool = False,
                         find_jsonl=None, sessions=None) -> dict:
    if find_jsonl is None:
        from flex.modules.claude_code.compile.worker import find_jsonl
    stats = {"sessions": 0, "missing_source": 0, "records": 0}
    if not dry_run:
        conn.execute(_CC_DDL)
    if sessions is None:
        sessions = [r[0] for r in conn.execute("SELECT source_id FROM _raw_sources")]
    for session_id in sessions:
        path = find_jsonl(session_id)
        if not path or not Path(path).exists():
            stats["missing_source"] += 1
            continue
        stats["sessions"] += 1
        held = set()
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name = '_raw_entries'").fetchone():
            held = {r[0] for r in conn.execute(
                "SELECT line_number FROM _raw_entries WHERE source_id = ?", (session_id,))}
        written, told = 0, []
        with open(path, "rb") as handle:
            for number, raw in enumerate(handle, 1):
                if number in held:
                    continue
                text = raw.decode("utf-8", errors="replace")
                try:
                    entry = json.loads(text)
                except json.JSONDecodeError:
                    if not raw.endswith(b"\n"):
                        continue           # still being written; the loader stores it when it is whole
                    entry = None
                if not dry_run:
                    conn.execute(
                        "INSERT OR IGNORE INTO _raw_entries VALUES (?,?,?,?,?,?,?)",
                        (session_id, number,
                         entry.get("type") if isinstance(entry, dict) else "_unparsed",
                         entry.get("uuid") if isinstance(entry, dict) else None,
                         entry.get("parentUuid") if isinstance(entry, dict) else None,
                         _epoch(entry.get("timestamp")) if isinstance(entry, dict) else None,
                         text))
                    written += 1
                    told.append(number)
                    if written % 2000 == 0:
                        conn.commit()      # a long session must not hold the write lock
                stats["records"] += 1
        if not dry_run:
            if told:
                mark_speaker(conn, session_id, told)   # who a line is from is read from the line
            conn.commit()
    return stats


def backfill_codex(conn: sqlite3.Connection, *, dry_run: bool = False) -> dict:
    stats = {"sessions": 0, "missing_source": 0, "records": 0}
    if not dry_run:
        conn.execute(_CODEX_DDL)
    rows = conn.execute(
        "SELECT session_id, rollout_path FROM _types_codex_source "
        "WHERE rollout_path IS NOT NULL").fetchall()
    for session_id, rollout in rows:
        if not Path(rollout).exists():
            stats["missing_source"] += 1
            continue
        stats["sessions"] += 1
        chunked = _chunk_numbers(conn, session_id)
        number = 0
        with open(rollout, "r", encoding="utf-8", errors="replace") as handle:
            for raw in handle:
                text = raw.strip()
                if not text:
                    continue
                try:
                    record = json.loads(text)
                except json.JSONDecodeError:
                    continue
                number += 1               # the loader numbers parsed lines from 1
                if number in chunked:
                    continue
                payload = record.get("payload") if isinstance(record, dict) else None
                if not dry_run:
                    conn.execute(
                        "INSERT OR IGNORE INTO _raw_records VALUES (?,?,?,?,?)",
                        (session_id, number, record.get("type"),
                         payload.get("type") if isinstance(payload, dict) else None, text))
                stats["records"] += 1
        if not dry_run:
            conn.commit()
    return stats


def main(argv=None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="backfill_native")
    parser.add_argument("kind", choices=("claude_code", "codex"))
    parser.add_argument("cell")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    conn = sqlite3.connect(args.cell, timeout=60)
    run = backfill_claude_code if args.kind == "claude_code" else backfill_codex
    print(run(conn, dry_run=args.dry_run))
    return 0


if __name__ == "__main__":
    sys.exit(main())
