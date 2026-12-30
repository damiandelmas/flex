"""Bring rows an older loader wrote up to what today's loader writes.

folders  a session with no folder gets the one its first call ran in.
files    the files a shell command touched are read again from the command.
calls    a call written on a line beside text, or after another call, gets a row
         of its own. The line's text keeps its row and id.

Each part changes only rows that differ, so running it twice changes nothing.

    python -m flex.modules.claude_code.manage.repair_stored CELL.db [folders] [files] [calls] [--dry-run]
"""
from __future__ import annotations

import argparse
import collections
import json
import sqlite3
import tempfile
import time
from pathlib import Path

from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.compile.soft_detect import detect_file_ops
from flex.modules.claude_code.manage.observations import upsert_observation
from flex.modules.claude_code.manage.session_scope import cwds_from_calls

BATCH = 2000


def _write(conn, work) -> None:
    """One short write transaction, undone on any error."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        work()
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise


def folders(conn, dry_run=False) -> dict:
    done = {}
    if dry_run:
        return {"sessions": conn.execute(
            "SELECT count(*) FROM _raw_sources r WHERE (primary_cwd IS NULL OR primary_cwd = '') AND EXISTS "
            "(SELECT 1 FROM _edges_source s CROSS JOIN _edges_tool_ops o ON o.chunk_id = s.chunk_id "
            " WHERE s.source_id = r.source_id AND o.cwd <> '')").fetchone()[0]}
    _write(conn, lambda: done.update(sessions=cwds_from_calls(conn)))
    return done


def files(conn, dry_run=False) -> dict:
    done, after = collections.Counter(), 0
    top = conn.execute("SELECT max(rowid) FROM _edges_tool_ops").fetchone()[0] or 0
    while after < top:
        changed = []
        for chunk, cwd, body in conn.execute(
                "SELECT o.chunk_id, o.cwd, (SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash "
                " WHERE e.chunk_id = o.chunk_id AND e.role = 'input' ORDER BY e.ordinal LIMIT 1) "
                "FROM _edges_tool_ops o WHERE o.rowid > ? AND o.rowid <= ? AND o.tool_name = 'Bash'", (after, after + BATCH)).fetchall():
            try:
                command = json.loads(body)["command"]
            except (TypeError, ValueError, KeyError):
                continue                            # what it ran is not held: the old reading stays
            # In the command's order: the first file stands for the call.
            now = [(o.file_path, o.inferred_op, o.confidence) for o in detect_file_ops(command, cwd)] \
                if isinstance(command, str) else []
            was = conn.execute("SELECT file_path, inferred_op, confidence FROM _edges_soft_ops WHERE chunk_id = ? ORDER BY id", (chunk,)).fetchall()
            done["commands"] += 1
            if now != was:
                changed.append((chunk, now))
                done["changed"] += 1
                done["added"] += len(set(now) - set(was))
                done["removed"] += len(set(was) - set(now))

        def work():
            for chunk, now in changed:
                conn.execute("DELETE FROM _edges_soft_ops WHERE chunk_id = ?", (chunk,))
                conn.executemany("INSERT INTO _edges_soft_ops (chunk_id, file_path, file_uuid, inferred_op, confidence) "
                                 "VALUES (?, ?, NULL, ?, ?)", [(chunk, *op) for op in now])
                upsert_observation(conn, chunk)
        if changed and not dry_run:
            _write(conn, work)
            time.sleep(0.02)                        # let a waiting writer in
        after += BATCH
    return dict(done)


def _shared_lines(conn) -> dict:
    """{session: [line]} where a call has no row of its own."""
    found = collections.defaultdict(list)
    for session, line, text in conn.execute(
            "SELECT source_id, line_number, content FROM _raw_entries WHERE entry_type = 'assistant' "
            "AND json_valid(content) AND json_type(content, '$.message.content') = 'array' "
            "AND json_array_length(content, '$.message.content') > 1 AND instr(content, '\"tool_use\"') > 0"):
        content = json.loads(text)["message"]["content"]
        ids = [w.call_chunk_id(f"{session}_{line}", content, k) for k, b in enumerate(content)
               if isinstance(b, dict) and b.get("type") == "tool_use" and not w._excluded_tool(b.get("name", ""))]
        if any(not conn.execute("SELECT 1 FROM _edges_tool_ops WHERE chunk_id = ?", (i,)).fetchone() for i in ids):
            found[session].append(line)
    return dict(found)


def _loaded(conn, session, folder, instead=None) -> sqlite3.Connection:
    """The session's kept lines, read by today's loader into a database of its own.

    instead: {line: text} to read in the place of what is kept.
    """
    path = Path(folder) / f"{session}.jsonl"
    with path.open("w", encoding="utf-8", errors="surrogatepass") as out:
        at = 0
        for line, text in conn.execute("SELECT line_number, content FROM _raw_entries WHERE source_id = ? ORDER BY line_number", (session,)):
            text = (instead or {}).get(line, text)
            out.write("\n" * (line - at - 1) + text.rstrip("\n") + "\n")
            at = line
    new = sqlite3.connect(Path(folder) / "new.db")
    w._ensure_core_tables(new)
    w._ensure_content_tables(new)
    w.ensure_raw_entries(new)
    w._ensure_session_file_state(new)
    # The lines were read when they were written; identity is not made again now.
    enrich, insert, w.soma_enrich, w.soma_insert_edges = w.soma_enrich, w.soma_insert_edges, None, None
    try:
        read = w.sync_session_messages(session, new, skip_embed=True, path=path)
    finally:
        w.soma_enrich, w.soma_insert_edges = enrich, insert
    if not read:
        raise RuntimeError(f"{session}: its lines could not be read again")
    path.unlink()
    return new


def _split(conn, new, session, line) -> int:
    base = f"{session}_{line}"
    rows = {r[0]: r for r in new.execute(
        "SELECT r.id, r.content, r.timestamp, t.type, t.role, t.parent_uuid, t.is_sidechain, t.entry_uuid "
        "FROM _raw_chunks r JOIN _types_message t ON t.chunk_id = r.id WHERE r.id = ? OR r.id > ? || ':' AND r.id < ? || ':a'",
        (base, base, base))}
    if not rows:
        raise RuntimeError(f"{base}: not found when its session was read again")
    calls = [i for i, r in rows.items() if r[3] == "tool_call"]
    branch = conn.execute("SELECT branch_id FROM _types_message WHERE chunk_id = ?", (base,)).fetchone()
    for i, content, ts, kind, role, parent, side, uuid in rows.values():
        if i != base and w.insert_chunk_atom(conn, {
                "id": i, "doc_id": session, "chunk_number": line, "type": kind, "content": content, "timestamp": ts, "role": role,
                "parent_uuid": parent, "is_sidechain": side, "entry_uuid": uuid, "branch_id": branch[0] if branch else 0},
                enrich_identity=False):
            w.update_source_stats(conn, session, {"timestamp": None, "type": kind})
    # The first of several calls had the words of them all.
    if base in rows and conn.execute("UPDATE _raw_chunks SET content = ?, embedding = NULL WHERE id = ? AND content <> ?",
                                     (rows[base][1], base, rows[base][1])).rowcount:
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name = '_raw_chunk_windows'").fetchone():
            conn.execute("DELETE FROM _raw_chunk_windows WHERE chunk_id = ?", (base,))
    for i in rows:
        for table, cols in (("_edges_tool_ops", "tool_name, target_file, success, cwd, git_branch"),
                            ("_edges_soft_ops", "file_path, file_uuid, inferred_op, confidence")):
            conn.execute(f"DELETE FROM {table} WHERE chunk_id = ?", (i,))
            for row in new.execute(f"SELECT {cols} FROM {table} WHERE chunk_id = ?", (i,)).fetchall():
                conn.execute(f"INSERT INTO {table} (chunk_id, {cols}) VALUES (?{', ?' * len(row)})", (i, *row))
    # Bodies: each to the call it belongs to; one the new reading does not hold stays.
    placed = new.execute("SELECT e.chunk_id, e.content_hash, e.ordinal, e.role, c.content, c.tool_name, c.byte_length, c.first_seen "
                         "FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash "
                         f"WHERE e.chunk_id IN ({','.join('?' * len(rows))})", list(rows)).fetchall()
    on_base = {p[1] for p in placed if p[0] == base}
    for i, h, ordinal, role, *body in placed:
        if h not in on_base:
            conn.execute("DELETE FROM _edges_raw_content WHERE chunk_id = ? AND content_hash = ?", (base, h))
        conn.execute("INSERT OR IGNORE INTO _raw_content (hash, content, tool_name, byte_length, first_seen) VALUES (?,?,?,?,?)", (h, *body))
        conn.execute("INSERT INTO _edges_raw_content (chunk_id, content_hash, ordinal, role) VALUES (?,?,?,?) "
                     "ON CONFLICT(chunk_id, content_hash) DO UPDATE SET ordinal = excluded.ordinal, role = excluded.role", (i, h, ordinal, role))
    for i, child in new.execute(f"SELECT chunk_id, child_session_id FROM _edges_delegations WHERE chunk_id IN ({','.join('?' * len(rows))})", list(rows)):
        conn.execute("UPDATE _edges_delegations SET chunk_id = ? WHERE chunk_id = ? AND child_session_id = ?", (i, base, child))
    if base not in calls and len(calls) == 1:       # with several, nothing says whose identity it was
        for table in ("_edges_file_identity", "_edges_repo_identity", "_edges_content_identity", "_edges_url_identity"):
            if conn.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (table,)).fetchone():
                conn.execute(f"UPDATE {table} SET chunk_id = ? WHERE chunk_id = ?", (calls[0], base))
    for i in rows:
        w._upsert_chunk_rollup(conn, i)
        upsert_observation(conn, i)
    return len(calls)


def calls(conn, dry_run=False) -> dict:
    lines = _shared_lines(conn)
    done = {"sessions": len(lines), "lines": sum(map(len, lines.values()))}
    if dry_run:
        return done
    done["calls"] = 0
    for session, found in lines.items():
        with tempfile.TemporaryDirectory() as folder:
            new = _loaded(conn, session, folder)
            try:
                def work():
                    done["calls"] += sum(_split(conn, new, session, line) for line in found)
                _write(conn, work)
            finally:
                new.close()
    return done


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("cell")
    p.add_argument("parts", nargs="*", choices=["folders", "files", "calls", []])
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()
    db = sqlite3.connect(f"file:{a.cell}?mode=ro" if a.dry_run else a.cell, uri=a.dry_run, timeout=60, isolation_level=None)
    for part in a.parts or ["folders", "files", "calls"]:
        t = time.time()
        print(part, json.dumps({**globals()[part](db, a.dry_run), "seconds": round(time.time() - t, 1)}), flush=True)
