"""Give past sessions what an older loader left out of lines that are held whole.

half      a line kept while it was being written is read again from its file.
said      what a person or another agent said while the agent worked gets a row.
thinking  a line of thinking without a row gets one.
inputs    a call without its input gets it, however short it is.
results   a result that is missing or empty is given as it was sent. One that is
          held as its words alone, without its picture, stays so.

Each part changes only what is missing, so running it twice changes nothing.

    python -m flex.modules.claude_code.manage.repair_lines CELL.db [PART ...] [--dry-run]
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import sqlite3
import tempfile
import time

from flex.modules.claude_code.compile import worker as w
from flex.modules.claude_code.manage import repair_messages, speaker
from flex.modules.claude_code.manage.observations import upsert_observation
from flex.modules.claude_code.manage.repair_stored import _loaded, _write

EMPTY = hashlib.sha256(b"").hexdigest()


def _file_line(path, number: int) -> bytes:
    try:
        with open(path, "rb") as f:
            return next((b for n, b in enumerate(f, 1) if n == number), b"")
    except OSError:
        return b""


def half(conn, dry_run=False) -> dict:
    done = collections.Counter(lines=0, results=0)
    for session, line, kept in conn.execute(
            "SELECT source_id, line_number, content FROM _raw_entries WHERE entry_type = '_unparsed'").fetchall():
        row = conn.execute("SELECT path FROM _session_file_state WHERE session_id = ?", (session,)).fetchone()
        text = _file_line(row[0], line).decode("utf-8", "replace") if row and row[0] and kept.strip() else ""
        try:
            entry = json.loads(text)
        except ValueError:
            continue                                # damaged in the file too
        # The same line, whole: its last character can have been cut in the middle.
        if not isinstance(entry, dict) or not text.startswith(kept.rstrip("\n")[:-1]):
            continue
        done["lines"] += 1
        content = (entry.get("message") or {}).get("content")
        results = [b for b in content if isinstance(b, dict) and b.get("type") == "tool_result"] if isinstance(content, list) else []
        done["results"] += len(results)
        if dry_run:
            continue

        # The line and what it brings are written together, or a run that stops between them leaves it for good.
        with tempfile.TemporaryDirectory() as folder:
            new = _loaded(conn, session, folder, {line: text}) if results else None
            calls = {b.get("id"): f"{session}_{at}" for at, b, _ in _calls(conn, session)} if results else {}

            def put():
                conn.execute("UPDATE _raw_entries SET content = ?, entry_type = ?, entry_uuid = ?, parent_uuid = ?, timestamp = "
                             "CAST(strftime('%s', ?) AS INTEGER) WHERE source_id = ? AND line_number = ? AND entry_type = '_unparsed'",
                             (text, entry.get("type"), entry.get("uuid"), entry.get("parentUuid"), entry.get("timestamp"), session, line))
                for block in results:
                    if block.get("tool_use_id") in calls:
                        _bodies(conn, new, calls[block["tool_use_id"]])
                speaker.mark(conn, session, [line])
            try:
                _write(conn, put)
            finally:
                if new is not None:
                    new.close()
    return dict(done)


def _calls(conn, session):
    """(what follows the session in the row's id, the call, whether its line is a copy) for every call of a session."""
    for line, text in conn.execute("SELECT line_number, content FROM _raw_entries WHERE source_id = ? AND entry_type = 'assistant' "
                                   "AND instr(content, '\"tool_use\"') > 0 ORDER BY line_number", (session,)):
        try:
            entry = json.loads(text)
            content = entry["message"]["content"]
        except (ValueError, KeyError, TypeError):
            continue
        for k, block in enumerate(content if isinstance(content, list) else []):
            if isinstance(block, dict) and block.get("type") == "tool_use":
                yield w.call_chunk_id(str(line), content, k), block, bool(entry.get("copyOf"))


def _bodies(conn, new, chunk) -> None:
    for role, body, tool, ts in new.execute(
            "SELECT e.role, c.content, c.tool_name, c.first_seen FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash "
            "WHERE e.chunk_id = ? AND e.role IN ('output', 'status') ORDER BY e.ordinal", (chunk,)).fetchall():
        w._store_content_raw(conn, chunk, body, tool, ts, role)
    good = new.execute("SELECT success FROM _edges_tool_ops WHERE chunk_id = ?", (chunk,)).fetchone()
    if good:
        conn.execute("UPDATE _edges_tool_ops SET success = ? WHERE chunk_id = ?", (good[0], chunk))


def said(conn, dry_run=False) -> dict:
    found = repair_messages.missing(conn)
    if dry_run:
        return {"rows": sum(map(len, found.values())), "sessions": len(found)}
    done = repair_messages.repair(conn, sessions=list(found)) if found else {"typed": 0}
    return {"rows": done["typed"], "sessions": len(found)}


def thinking(conn, dry_run=False) -> dict:
    done = collections.Counter(rows=0, sessions=0)
    for (session,) in conn.execute("SELECT source_id FROM _raw_sources ORDER BY source_id").fetchall():
        rows = []
        for line, text in conn.execute(
                "SELECT n.line_number, n.content FROM _raw_entries n WHERE n.source_id = ? AND n.entry_type = 'assistant' "
                "AND NOT EXISTS (SELECT 1 FROM _raw_chunks r WHERE r.id = n.source_id || '_' || n.line_number) "
                "AND instr(n.content, '\"thinking\"') > 0", (session,)):
            try:
                entry = json.loads(text)
                blocks = entry["message"]["content"]
            except (ValueError, KeyError, TypeError):
                continue
            if not isinstance(blocks, list) or not entry.get("uuid") or any(
                    isinstance(b, dict) and b.get("type") in ("text", "tool_use") for b in blocks):
                continue
            words = [b["thinking"] for b in blocks if isinstance(b, dict) and b.get("type") == "thinking" and b.get("thinking")]
            if words:
                rows.append((line, entry, words))
        done["rows"] += len(rows)
        done["sessions"] += bool(rows)
        if not rows or dry_run:
            continue

        def put():
            for line, entry, words in rows:
                ts = conn.execute("SELECT timestamp FROM _raw_entries WHERE source_id = ? AND line_number = ?", (session, line)).fetchone()[0]
                chunk = {**w._queued_chunk(session, line, entry, "\n".join(words), ts), "type": "thinking", "role": "assistant"}
                if w.insert_chunk_atom(conn, chunk):
                    for part in words:
                        w._store_content_raw(conn, chunk["id"], part, "_thinking", ts)
                    conn.execute("UPDATE _raw_sources SET message_count = message_count + 1 WHERE source_id = ?", (session,))
                    upsert_observation(conn, chunk["id"])
            w.number_branches(conn, session)        # with the rows, or neither
        w.number_branches(conn, session, dry_run=True)      # read before the lock is asked for
        _write(conn, put)
        time.sleep(0.02)                            # let a waiting writer in
    return dict(done)


def _calls_lacking(conn, what: str) -> dict:
    """{session: {row's id}} of calls for which the condition what holds."""
    found = collections.defaultdict(set)
    for chunk, session in conn.execute(
            "SELECT o.chunk_id, s.source_id FROM _edges_tool_ops o JOIN _edges_source s ON s.chunk_id = o.chunk_id "
            f"JOIN _types_message t ON t.chunk_id = o.chunk_id WHERE t.type = 'tool_call' AND {what}"):
        found[session].add(chunk)
    return found


def inputs(conn, dry_run=False) -> dict:
    done = collections.Counter(calls=0)
    for session, chunks in _calls_lacking(conn, "NOT EXISTS (SELECT 1 FROM _edges_raw_content e WHERE e.chunk_id = o.chunk_id AND e.role = 'input')").items():
        rows = [(f"{session}_{at}", b) for at, b, _ in _calls(conn, session) if f"{session}_{at}" in chunks]
        done["calls"] += len(rows)

        def put():
            for chunk, block in rows:
                body = json.dumps(block.get("input", {}))
                # Two bodies of one call that read the same share an entry: the result keeps it.
                w._store_content_raw(conn, chunk, body, block.get("name", "unknown"),
                                     conn.execute("SELECT timestamp FROM _raw_chunks WHERE id = ?", (chunk,)).fetchone()[0], "input")
        if rows and not dry_run:
            _write(conn, put)
    return dict(done)


def results(conn, dry_run=False) -> dict:
    done = collections.Counter(calls=0)
    lacking = _calls_lacking(conn, "NOT EXISTS (SELECT 1 FROM _edges_raw_content e WHERE e.chunk_id = o.chunk_id "
                                   f"AND e.role = 'output' AND e.content_hash <> '{EMPTY}')")
    for session, chunks in lacking.items():
        calls = [(int(at.split(":")[0]), f"{session}_{at}", b, copy) for at, b, copy in _calls(conn, session)]
        if not any(c[1] in chunks for c in calls):
            continue
        rows, ids, nth = [], {}, 0
        for line, ts, text in conn.execute(
                "SELECT line_number, timestamp, content FROM _raw_entries WHERE source_id = ? AND entry_type = 'user' "
                "AND instr(content, '\"tool_result\"') > 0 ORDER BY line_number", (session,)):
            # A result belongs to the call before it, as the loader has it: a copied call does not take the place of its original.
            while nth < len(calls) and calls[nth][0] < line:
                _, chunk, block, copy = calls[nth]
                if not (copy and block.get("id") in ids):
                    ids[block.get("id")] = chunk, block.get("name", "unknown")
                nth += 1
            try:
                entry = json.loads(text)
                content = entry["message"]["content"]
            except (ValueError, KeyError, TypeError):
                continue
            for block in content if isinstance(content, list) else []:
                chunk, tool = ids.get(block.get("tool_use_id"), (None, None)) if isinstance(block, dict) and block.get("type") == "tool_result" else (None, None)
                if chunk in chunks:
                    sent = w._result_as_sent(block.get("content"))
                    held = conn.execute("SELECT 1 FROM _edges_raw_content WHERE chunk_id = ? AND role = 'output'", (chunk,)).fetchone()
                    if sent or not held:
                        rows.append((chunk, sent, tool, ts, None if held else entry.get("toolUseResult"), not held and bool(block.get("is_error"))))
        done["calls"] += len({r[0] for r in rows})

        def put():
            for chunk, sent, tool, ts, status, failed in rows:
                if sent:
                    conn.execute("DELETE FROM _edges_raw_content WHERE chunk_id = ? AND role = 'output' AND content_hash = ?", (chunk, EMPTY))
                w._store_content_raw(conn, chunk, sent, tool, ts, "output")
                if status is not None and not conn.execute("SELECT 1 FROM _edges_raw_content WHERE chunk_id = ? AND role = 'status'", (chunk,)).fetchone():
                    w._store_content_raw(conn, chunk, json.dumps(status, ensure_ascii=False), f"{tool}_end", None)
                conn.execute("UPDATE _edges_tool_ops SET success = ? WHERE chunk_id = ? AND (? OR success IS NULL)", (0 if failed else 1, chunk, failed))
        if rows and not dry_run:
            _write(conn, put)
    return dict(done)


PARTS = {"half": half, "said": said, "thinking": thinking, "inputs": inputs, "results": results}

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("cell")
    p.add_argument("parts", nargs="*")
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()
    db = sqlite3.connect(f"file:{a.cell}?mode=ro" if a.dry_run else a.cell, uri=a.dry_run, timeout=60, isolation_level=None)
    for part in a.parts or PARTS:
        t = time.time()
        print(part, json.dumps({**PARTS[part](db, a.dry_run), "seconds": round(time.time() - t, 1)}), flush=True)
