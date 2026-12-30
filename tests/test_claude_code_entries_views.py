"""The entries views read Claude Code's own records out of _raw_entries.

Each view is checked against lines shaped as Claude Code writes them, so a view
that loses a record, renames a field or reads the wrong path fails here.
"""
import json
import sqlite3
from pathlib import Path

from flex.views import install_views

ROOT = Path(__file__).resolve().parents[1]
VIEWS_DIR = ROOT / "flex" / "modules" / "claude_code" / "stock" / "native-views"
STOCK_DIR = ROOT / "flex" / "modules" / "claude_code" / "stock" / "views"
NAMES = ["entries", "compactions", "context_deliveries", "hook_runs", "stop_hooks",
         "requests", "local_commands", "queued_commands", "queue_operations", "subagents",
         "transcript", "tool_uses", "session_files", "history", "scripts", "script_calls"]

PARENT = "11111111-2222-4333-8444-555555555555"
CHILD = "agent-a1111111111111111"
NESTED = "agent-b1"  # started by CHILD; its lines still name the root session


def _line(**kw):
    return json.dumps(kw)


LINES = [
    (PARENT, 3, "system", _line(type="system", subtype="compact_boundary", uuid="u3",
        timestamp="2026-12-09T10:00:00.000Z", content="Conversation compacted",
        compactMetadata=dict(trigger="manual", preTokens=600000, postTokens=12000,
                             cumulativeDroppedTokens=0, durationMs=1500))),
    (PARENT, 4, "attachment", _line(type="attachment", uuid="u4", timestamp="2026-12-09T10:00:01Z",
        attachment=dict(type="context_sections", sections=[{"title": "one"}, {"title": "two"}]))),
    (PARENT, 5, "attachment", _line(type="attachment", uuid="u5", timestamp="t",
        attachment=dict(type="hook_success", hookName="SessionStart:startup", hookEvent="SessionStart",
                        toolUseID="x", exitCode=0, durationMs=12, command="c", stdout="ok", stderr=""))),
    (PARENT, 6, "attachment", _line(type="attachment", uuid="u6", timestamp="t",
        attachment=dict(type="hook_non_blocking_error", hookName="Stop", hookEvent="Stop",
                        exitCode=1, stderr="boom"))),
    (PARENT, 7, "attachment", _line(type="attachment", uuid="u7", timestamp="t",
        attachment=dict(type="hookless_note"))),
    (PARENT, 8, "system", _line(type="system", subtype="stop_hook_summary", uuid="u8", timestamp="t",
        hookCount=2, hookInfos=[], hookErrors=[], preventedContinuation=False, stopReason="")),
    (PARENT, 9, "assistant", _line(type="assistant", uuid="u9", timestamp="t", requestId="req_1",
        requestedModel="opus", effort="high",
        message=dict(model="claude-opus-5-5", usage=dict(input_tokens=10, output_tokens=20,
                     cache_creation_input_tokens=30, cache_read_input_tokens=40)))),
    (PARENT, 10, "system", _line(type="system", subtype="local_command", uuid="u10", timestamp="t",
        commandRun="/compact", content="<local-command-stdout>done</local-command-stdout>")),
    (PARENT, 11, "attachment", _line(type="attachment", uuid="u11", timestamp="t",
        attachment=dict(type="queued_command", prompt="hello", commandMode="prompt",
                        origin="control", delivery_id="d1"))),
    (PARENT, 12, "queue-operation", _line(type="queue-operation", operation="enqueue",
        timestamp="t", content="hello")),
    (PARENT, 13, "_unparsed", ""),
    (CHILD, 1, "user", _line(type="user", uuid="c1", sessionId=PARENT, agentId="a1111111111111111",
        isSidechain=True, timestamp="t")),
    (NESTED, 1, "user", _line(type="user", uuid="n1", sessionId=PARENT, agentId="b1",
        isSidechain=True, timestamp="t")),
]


def _db():
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE _raw_entries (
            source_id TEXT NOT NULL, line_number INTEGER NOT NULL, entry_type TEXT,
            entry_uuid TEXT, parent_uuid TEXT, timestamp INTEGER, content TEXT NOT NULL,
            PRIMARY KEY (source_id, line_number));
        CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY);
        CREATE TABLE _coding_agent_source_visibility (source_id TEXT PRIMARY KEY, visible INTEGER);
        CREATE TABLE _raw_content (hash TEXT PRIMARY KEY, content TEXT);
        CREATE TABLE _raw_session_files (path TEXT PRIMARY KEY, session_id TEXT, name TEXT, size INTEGER,
                                         mtime_ns INTEGER, content_hash TEXT, stored_at INTEGER);
        """
    )
    for sid, ln, et, content in LINES:
        rec = json.loads(content) if content else {}
        conn.execute("INSERT INTO _raw_entries VALUES (?,?,?,?,?,?,?)",
                     (sid, ln, et, rec.get("uuid"), rec.get("parentUuid"), None, content))
    conn.executemany("INSERT INTO _raw_sources VALUES (?)",
                     [(PARENT,), (CHILD,), (NESTED,), ("agent-without-lines",)])
    conn.executemany("INSERT INTO _coding_agent_source_visibility VALUES (?, 1)", [(PARENT,), (CHILD,), (NESTED,), ("agent-without-lines",)])
    install_views(conn, VIEWS_DIR, prepare_provider_state=False, record_operation=False)
    conn.row_factory = sqlite3.Row
    return conn


def test_every_view_file_is_shipped():
    over = {"agent_key_chunks", "chunks", "files", "messages", "session_repository_evidence", "sessions"}      # in place of a shared one
    assert {p.stem for p in VIEWS_DIR.glob("*.sql")} == {*NAMES, *over} and over <= {p.stem for p in STOCK_DIR.glob("*.sql")}


def test_no_inherited_folder_holds_them():
    # stock/views is inherited by the other coding agents, which have no _raw_entries.
    assert not {p.stem for p in STOCK_DIR.glob("*.sql")} & set(NAMES)


def test_entries_keeps_every_line_whole():
    conn = _db()
    rows = conn.execute("SELECT * FROM entries ORDER BY session_id, line").fetchall()
    assert len(rows) == len(LINES)
    by_line = {(r["session_id"], r["line"]): r for r in rows}
    for sid, ln, et, content in LINES:
        r = by_line[(sid, ln)]
        assert r["type"] == et
        assert r["record"] == content


def test_unparsed_line_is_kept_and_does_not_break_reads():
    rows = _db().execute("SELECT * FROM entries WHERE type='_unparsed'").fetchall()
    assert len(rows) == 1 and rows[0]["record"] == "" and rows[0]["subtype"] is None


def test_compactions_carry_compact_metadata():
    r = _db().execute("SELECT * FROM compactions").fetchone()
    assert (r["session_id"], r["line"], r["trigger"], r["preTokens"], r["postTokens"],
            r["durationMs"]) == (PARENT, 3, "manual", 600000, 12000, 1500)


def test_context_deliveries_keep_sections():
    r = _db().execute("SELECT * FROM context_deliveries").fetchone()
    assert r["line"] == 4 and r["section_count"] == 2
    assert json.loads(r["sections"])[1]["title"] == "two"


def test_hook_runs_take_only_hook_attachments():
    rows = _db().execute("SELECT * FROM hook_runs ORDER BY line").fetchall()
    assert [(r["line"], r["outcome"], r["hookEvent"], r["exitCode"]) for r in rows] == [
        (5, "hook_success", "SessionStart", 0),
        (6, "hook_non_blocking_error", "Stop", 1),
    ]


def test_stop_hooks_requests_commands_and_queue():
    conn = _db()
    s = conn.execute("SELECT * FROM stop_hooks").fetchone()
    assert (s["line"], s["hookCount"], s["preventedContinuation"]) == (8, 2, 0)
    q = conn.execute("SELECT * FROM requests").fetchone()
    assert (q["requestId"], q["model"], q["requestedModel"], q["input_tokens"],
            q["output_tokens"], q["cache_creation_input_tokens"],
            q["cache_read_input_tokens"]) == ("req_1", "claude-opus-5-5", "opus", 10, 20, 30, 40)
    c = conn.execute("SELECT * FROM local_commands").fetchone()
    assert c["commandRun"] == "/compact"
    qc = conn.execute("SELECT * FROM queued_commands").fetchone()
    assert (qc["prompt"], qc["origin"], qc["delivery_id"]) == ("hello", "control", "d1")
    qo = conn.execute("SELECT * FROM queue_operations").fetchone()
    assert qo["operation"] == "enqueue"


def test_subagents_take_session_from_the_transcript():
    rows = {r["session_id"]: r for r in _db().execute("SELECT * FROM subagents")}
    assert set(rows) == {CHILD, NESTED, "agent-without-lines"}
    assert rows[CHILD]["sessionId"] == PARENT
    assert rows[CHILD]["agentId"] == "a1111111111111111"
    # A subagent started by another subagent names the root session, not its spawner.
    assert rows[NESTED]["sessionId"] == PARENT
    assert rows["agent-without-lines"]["sessionId"] is None


def test_a_request_counts_once_however_many_lines_its_reply_has():
    conn = _db()
    for n, out in ((20, 5), (21, 90), (23, 0)):  # 23: a later copy of the reply, with its usage zeroed
        conn.execute("INSERT INTO _raw_entries VALUES (?,?,?,?,?,?,?)", (PARENT, n, "assistant", f"r{n}", None, None,
                     _line(type="assistant", uuid=f"r{n}", requestId="req_2",
                           message=dict(model="m", usage=dict(output_tokens=out)))))
    conn.execute("INSERT INTO _raw_entries VALUES (?,?,?,?,?,?,?)", (PARENT, 22, "assistant", "r22", None, None,
                 _line(type="assistant", uuid="r22", message=dict(model="m", usage=dict(output_tokens=7)))))
    rows = conn.execute("SELECT requestId, output_tokens FROM requests ORDER BY line").fetchall()
    assert [tuple(r) for r in rows] == [("req_1", 20), ("req_2", 90)]
