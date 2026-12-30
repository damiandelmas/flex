"""Put past tool results on the calls they answer.

Two faults leave calls without their result. A result that arrived in a later
sync than its call stays on its own line, which has no row. And a call's own
input may be labelled `output`, so the call seems to have a result and shows its
command.

Where a session's lines are kept, results are found by Claude Code's tool_use
id, with its result record, its error flag and a subagent's link to its call.
Where the file was gone before lines were kept, a result is given to a call only
when that call was the only one waiting, or when the result names the call's
file. Calls that waited together otherwise stay without a result, and their
results stay on their lines.

It deletes no body and makes no new searchable text. Running it twice changes
nothing. --log keeps every change, and --undo takes the changes in a log back.

    python -m flex.modules.claude_code.manage.repair_results CELL.db [--dry-run] [--session ID ...] [--log FILE]
    python -m flex.modules.claude_code.manage.repair_results CELL.db --undo FILE
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import re
import sqlite3
import time

from flex.modules.claude_code.compile.worker import (
    _DELEGATING_TOOLS, call_chunk_id, _excluded_tool, _normalize_tool_result, _store_content_raw, _upsert_chunk_rollup)

# What each tool's input always holds.
INPUT_KEY = {"Bash": "command", "Read": "file_path", "Write": "file_path", "Edit": "file_path",
             "MultiEdit": "file_path", "Grep": "pattern", "Glob": "pattern", "Task": "prompt", "Agent": "prompt",
             "WebFetch": "url", "WebSearch": "query", "TodoWrite": "todos", "TaskCreate": "subject",
             "TaskUpdate": "taskId", "Skill": "skill", "SendMessage": ("to", "recipient", "type")}

Call = collections.namedtuple("Call", "chunk tool ts success path outputs has_input has_record")
Found = collections.namedtuple("Found", "chunk tool ts text record failed misfiled how")


def calls_of(conn, session_id: str) -> dict:
    """{line: Call}; outputs are the hashes labelled output."""
    calls = {}
    for line, chunk, tool, ts, success, path, role, body in conn.execute(
            "SELECT s.position, o.chunk_id, o.tool_name, r.timestamp, o.success, o.target_file, e.role, e.content_hash "
            "FROM _edges_source s JOIN _edges_tool_ops o ON o.chunk_id = s.chunk_id "
            "JOIN _raw_chunks r ON r.id = o.chunk_id "
            "LEFT JOIN _edges_raw_content e ON e.chunk_id = o.chunk_id "
            # A call that shares its line has an id of its own, and the loader has
            # always put its result there.
            "WHERE s.source_id = ? AND o.chunk_id = s.source_id || '_' || s.position "
            "ORDER BY s.position, e.ordinal", (session_id,)):
        if _excluded_tool(tool):
            continue
        call = calls.setdefault(line, Call(chunk, tool, ts, success, path, [], [], []))
        if role in ("output", "input", "status"):
            {"output": call.outputs, "input": call.has_input, "status": call.has_record}[role].append(body)
    return calls


def results_of(conn, session_id: str, calls: dict) -> tuple:
    """({line: input}, {line: (text or None, record or None, is_error)}) from the session's lines."""
    owner, inputs, results = {}, {}, {}
    rows = conn.execute(
        "SELECT line_number, content FROM _raw_entries WHERE source_id = ? AND line_number >= ? "
        "AND entry_type IN ('user', 'assistant')", (session_id, min(calls)))
    for line, text in rows:
        if line not in calls and '"tool_result"' not in text:
            continue
        try:
            entry = json.loads(text)
            blocks = entry["message"]["content"]
        except (ValueError, KeyError, TypeError):
            continue
        for k, block in enumerate(blocks if isinstance(blocks, list) else ()):
            if not isinstance(block, dict):
                continue
            if block.get("type") == "tool_use" and line in calls and call_chunk_id("", blocks, k) == "":
                owner[block.get("id")] = line
                inputs[line] = block.get("input")
            elif block.get("type") == "tool_result" and block.get("tool_use_id") in owner:
                results.setdefault(owner[block["tool_use_id"]],
                                   (_normalize_tool_result(block.get("content")), entry.get("toolUseResult"),
                                    bool(block.get("is_error"))))
    return inputs, results


def _is_input(tool, body: dict) -> bool:
    keys = INPUT_KEY[tool]
    return keys in body if isinstance(keys, str) else any(k in body for k in keys)


def _objects(conn, hashes) -> dict:
    """{hash: the JSON object it is}, for those written as the loader writes an input."""
    out = {}
    for h in hashes:
        body = conn.execute("SELECT content FROM _raw_content WHERE hash = ?", (h,)).fetchone()
        if body and isinstance(body[0], str) and body[0].lstrip()[:1] == "{":
            try:
                found = json.loads(body[0])
            except ValueError:
                continue
            if json.dumps(found) == body[0]:
                out[h] = found
    return out


def loose_of(conn, session_id: str) -> list:
    """(line, ordinal, hash) of each result left on a line that has no row."""
    out = []
    for chunk, ordinal, body in conn.execute(
            "SELECT e.chunk_id, e.ordinal, e.content_hash FROM _edges_raw_content e "
            "JOIN _raw_content c ON c.hash = e.content_hash "
            "WHERE e.chunk_id >= ? AND e.chunk_id < ? AND e.role IN ('output', 'input') "
            "AND c.tool_name <> '_thinking' "
            "AND NOT EXISTS (SELECT 1 FROM _raw_chunks r WHERE r.id = e.chunk_id)",
            (session_id + "_", session_id + "`")):
        line = chunk[len(session_id) + 1:]
        if line.isdigit():
            out.append((int(line), ordinal or 0, body))
    return out


def misfiled(conn, calls: dict, inputs: dict, results=frozenset()) -> tuple:
    """({line: hash} that is surely the call's input, {line: hash} that may be).

    results are the hashes known to be results: a call that takes no input has
    only its result, and that may be an object too.
    """
    sure, maybe = {}, {}
    for line, call in calls.items():
        if call.has_input or not call.outputs:
            continue
        objects = _objects(conn, [h for h in call.outputs if line in inputs or h not in results])
        if line in inputs:
            known = [h for h, o in objects.items() if o == inputs[line]]
            if known:
                sure[line] = known[0]
        elif call.tool in INPUT_KEY:
            known = [h for h, o in objects.items() if _is_input(call.tool, o)]
            if len(known) == 1:
                sure[line] = known[0]
            elif len(call.outputs) == 1 and objects:    # it may still wait for its result
                maybe[line] = call.outputs[0]
        elif len(call.outputs) == 1 and objects:        # every such body whose line is kept is the input
            sure[line] = call.outputs[0]
    return sure, maybe


def pair(events, named=lambda result, waiting: None) -> dict:
    """{result: call} for each result whose call is certain.

    events are ("call", id), ("result", id), ("said", None) for a reply or a
    thought, and ("prompt", None), in line order. A prompt ends all waiting, and
    so does a reply once a result has come: the agent speaks again only when its
    calls are answered. A result goes to the only waiting call. Calls that waited
    together are never told apart, unless the result itself names one.
    """
    waiting, together, answered, out = [], False, False, {}
    for kind, what in events:
        if kind == "prompt" or kind == "said" and answered:
            waiting, together, answered = [], False, False
        elif kind == "call":
            waiting.append(what)
            together, answered = together or len(waiting) > 1, False
        elif kind == "result" and waiting:
            answered = True
            call = named(what, waiting) if together else waiting[0]
            if call is not None:
                out[what] = call
                waiting.remove(call)
            else:
                waiting.pop()
            together = together and bool(waiting)
    return out


def by_order(conn, session_id: str, calls: dict, open_lines: set, loose: list) -> dict:
    """{line of a call: hash of its result}, for a session whose lines are gone."""
    events = [(line, 0, "prompt" if kind == "user_prompt" else "said", None) for line, kind in conn.execute(
        "SELECT s.position, t.type FROM _edges_source s JOIN _types_message t ON t.chunk_id = s.chunk_id "
        "WHERE s.source_id = ? AND t.type IN ('user_prompt', 'assistant', 'thinking')", (session_id,))]
    events += [(line, 1 + ordinal, "result", (line, body)) for line, ordinal, body in loose]
    lying = {body for _, _, body in loose}
    # A call whose result also lies on a line of its own waited for that one: an
    # earlier run put it there. Left out, its result would go to another call.
    events += [(line, 0, "call", line) for line, call in calls.items()
               if line in open_lines or lying.intersection(call.outputs)]
    events.sort(key=lambda e: e[:2])

    def named(result, waiting):
        """The one waiting call whose file an Edit's or Write's result names."""
        text = conn.execute("SELECT content FROM _raw_content WHERE hash = ?", (result[1],)).fetchone()[0]
        if not isinstance(text, str) or not text.startswith(("The file ", "File created", "File does not exist")):
            return None
        hits = [line for line in waiting if calls[line].tool in ("Edit", "Write", "MultiEdit")
                and calls[line].path and calls[line].path in text[:400]]
        return hits[0] if len(hits) == 1 else None

    return {line: body for (_, body), line in pair([e[2:] for e in events], named).items()}


def lacking(conn, session_id: str) -> tuple:
    """How many calls the session has, and what the database holds that they lack."""
    calls = calls_of(conn, session_id)
    if not calls:
        return 0, []
    inputs, results = results_of(conn, session_id, calls)
    held = conn.execute("SELECT 1 FROM _raw_entries WHERE source_id = ? LIMIT 1", (session_id,)).fetchone()
    loose = [] if held else loose_of(conn, session_id)
    sure, maybe = misfiled(conn, calls, inputs, {body for _, _, body in loose})
    waiting = {line for line, call in calls.items()
               if len(call.outputs) == (line in sure or line in maybe)}
    ordered = {} if held or not waiting else by_order(conn, session_id, calls, waiting, loose)
    out = []
    for line, call in calls.items():
        text = record = None
        failed, how = False, None
        wrong = sure.get(line)
        if line in results:
            text, record, error = results[line]
            text = text if line in waiting else None
            record = None if call.has_record or record is None else json.dumps(record, ensure_ascii=False)
            if record is not None and _hash(record) in call.outputs + call.has_input:
                record = None                       # reads exactly like the input, and is on the call
            failed, how = error and call.success != 0, "id"
        elif line in ordered and line in waiting:
            text = conn.execute("SELECT content FROM _raw_content WHERE hash = ?", (ordered[line],)).fetchone()[0]
            wrong = wrong or maybe.get(line)
            failed = isinstance(text, str) and text.startswith("<tool_use_error>") and call.success != 0
            how = "order"
        if text is not None or record is not None or failed or wrong:
            out.append(Found(call.chunk, call.tool, call.ts, text, record, failed, wrong,
                             how if text is not None else None if line in waiting else "kept"))
    return len(calls), out


def repair(conn, sessions=None, dry_run=False, pause=0.02, progress=None, log=None) -> dict:
    sessions = sessions or [r[0] for r in conn.execute("SELECT source_id FROM _raw_sources ORDER BY source_id")]
    done = collections.Counter(calls=0, results=0, records=0, errors=0, subagent_links=0, bytes=0,
                               inputs_relabelled=0, by_id=0, by_order=0, left_without_result=0)
    for number, source in enumerate(sessions, 1):
        count, found = lacking(conn, source)
        done["calls"] += count
        if progress and number % 5000 == 0:
            progress(number, dict(done))
        if not found:
            continue
        done["sessions"] += 1
        done["bytes"] += sum(len(f.text or "") + len(f.record or "") for f in found)
        if dry_run:
            done["results"] += sum(f.text is not None for f in found)
            done["records"] += sum(f.record is not None for f in found)
            done["errors"] += sum(f.failed for f in found)
            done["inputs_relabelled"] += sum(f.misfiled is not None for f in found)
            done["by_id"] += sum(f.how == "id" for f in found)
            done["by_order"] += sum(f.how == "order" for f in found)
            done["left_without_result"] += sum(f.misfiled is not None and f.how is None for f in found)
            continue
        for start in range(0, len(found), 500):     # no long hold of the lock
            changes = []
            conn.execute("BEGIN IMMEDIATE")
            try:
                for call in found[start:start + 500]:
                    _add(conn, done, source, call, changes)
                if log:                             # on disk before the change is
                    log.writelines(json.dumps(c) + "\n" for c in changes)
                    log.flush()
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            time.sleep(pause)
    return dict(done)


def _add(conn, done, source, call: Found, changes: list) -> None:
    # Asked again under the lock: the live lane may have stored it since.
    chunk = call.chunk
    before = conn.execute("SELECT success FROM _edges_tool_ops WHERE chunk_id = ?", (chunk,)).fetchone()[0]
    change = {"chunk": chunk, "success": before}
    if call.misfiled and conn.execute(
            "UPDATE _edges_raw_content SET role = 'input' WHERE chunk_id = ? AND content_hash = ? AND role = 'output' "
            "AND NOT EXISTS (SELECT 1 FROM _edges_raw_content i WHERE i.chunk_id = ? AND i.role = 'input')",
            (chunk, call.misfiled, chunk)).rowcount:
        change["relabelled"] = call.misfiled
        done["inputs_relabelled"] += 1
    roles = {r[0] for r in conn.execute("SELECT role FROM _edges_raw_content WHERE chunk_id = ?", (chunk,))}
    if call.text is not None and "output" not in roles:
        added = _put(conn, chunk, call.text, call.tool, call.ts)
        if added:
            change["result"] = added
            done["results"] += 1
            done["by_" + call.how] += 1
            roles.add("output")
    # A record that reads exactly like the input is the same body on the same
    # call, already there; logged as added, undo would take the input away.
    if call.record is not None and "status" not in roles and not conn.execute(
            "SELECT 1 FROM _edges_raw_content WHERE chunk_id = ? AND content_hash = ?",
            (chunk, _hash(call.record))).fetchone():
        _store_content_raw(conn, chunk, call.record, f"{call.tool}_end", None)
        change["record"] = _hash(call.record)
        done["records"] += 1
    success = 0 if call.failed else before
    if "relabelled" in change and "output" not in roles and not call.failed:
        success = None                              # nothing says how it ended
        done["left_without_result"] += 1
    if success != before:
        done["errors"] += success == 0
        conn.execute("UPDATE _edges_tool_ops SET success = ? WHERE chunk_id = ?", (success, chunk))
    spawned = re.search(r"agentId: ([a-f0-9]+)", call.text or "") if call.tool in _DELEGATING_TOOLS else None
    if spawned and not conn.execute("SELECT 1 FROM _edges_delegations WHERE chunk_id = ?", (chunk,)).fetchone():
        conn.execute("INSERT INTO _edges_delegations (chunk_id, child_session_id, created_at, parent_source_id) "
                     "VALUES (?,?,?,?)", (chunk, f"agent-{spawned.group(1)}", call.ts, source))
        _upsert_chunk_rollup(conn, chunk)
        change["delegation"] = True
        done["subagent_links"] += 1
    if len(change) > 2 or success != before:
        changes.append(change)


def _hash(text) -> str:
    return hashlib.sha256(text if isinstance(text, bytes) else text.encode("utf-8", "surrogatepass")).hexdigest()


def _put(conn, chunk, text, tool, ts):
    """The result under its own role, whatever came before it on the call; its hash, or None."""
    ordinal = conn.execute("SELECT COUNT(*) FROM _edges_raw_content WHERE chunk_id = ?", (chunk,)).fetchone()[0]
    _store_content_raw(conn, chunk, text, tool, ts)
    h = _hash(text)
    return h if conn.execute("UPDATE _edges_raw_content SET role = 'output' WHERE chunk_id = ? AND ordinal = ? "
                             "AND content_hash = ?", (chunk, ordinal, h)).rowcount else None


def undo(conn, lines) -> int:
    """Take back the changes a log holds, last first. Bodies stay in _raw_content."""
    changes = [json.loads(line) for line in lines]
    for start in range(0, len(changes), 500):
        conn.execute("BEGIN IMMEDIATE")
        try:
            for c in changes[::-1][start:start + 500]:
                for key in ("result", "record"):
                    if key in c:
                        conn.execute("DELETE FROM _edges_raw_content WHERE chunk_id = ? AND content_hash = ?",
                                     (c["chunk"], c[key]))
                if "relabelled" in c:
                    conn.execute("UPDATE _edges_raw_content SET role = 'output' WHERE chunk_id = ? AND content_hash = ?",
                                 (c["chunk"], c["relabelled"]))
                if "delegation" in c:
                    conn.execute("DELETE FROM _edges_delegations WHERE chunk_id = ?", (c["chunk"],))
                    _upsert_chunk_rollup(conn, c["chunk"])
                conn.execute("UPDATE _edges_tool_ops SET success = ? WHERE chunk_id = ?", (c["success"], c["chunk"]))
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    return len(changes)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("cell")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--session", action="append")
    p.add_argument("--log")
    p.add_argument("--undo")
    a = p.parse_args()
    db = sqlite3.connect(f"file:{a.cell}?mode=ro" if a.dry_run else a.cell, uri=a.dry_run, timeout=60, isolation_level=None)
    t = time.time()
    if a.undo:
        with open(a.undo) as f:
            print(json.dumps({"undone": undo(db, f), "seconds": round(time.time() - t)}))
    else:
        log = open(a.log, "a") if a.log and not a.dry_run else None
        print(json.dumps({**repair(db, a.session, a.dry_run, progress=lambda n, d: print(n, d, flush=True), log=log),
                          "seconds": round(time.time() - t)}))
