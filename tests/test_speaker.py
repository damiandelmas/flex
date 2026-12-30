"""Who a user line is from is worked out once, when it is stored, and is what the line and its text say."""
import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import test_session_lane as lane
from flex.modules.claude_code.manage import repair_messages, speaker
from test_repeats import A, _load, quiet  # noqa: F401

NOTE = '<pasted_content id="1234">\n[from shop:team:lead] please look\n</pasted_content id="1234">'
OLD = '\n\n<pasted_content id="1234">\n<hc from="lamp a.long.name.of.an.agent.that.is.long">[from shop:team:lead]\nplease look</hc>\n</pasted_content id="1234">'
SAID = [("fix it", "human"), ("[from shop:team:lead] done", "human"), (NOTE, "human"), (NOTE + "\nno, leave it", "human"),
        ("```\n" + NOTE + "\n```", "human"), ("a job ended", "task-notification"), ("see [from here]" + " " * 80, None),
        (OLD, None), (OLD + "\nno, leave it", None), ('<hc from="one papers">ready</hc>', None), (OLD.replace("[from shop:team:lead]", ""), None)]
SIGNED = [None, "shop:team:lead", "shop:team:lead", None, "shop:team:lead", None, "here", "shop:team:lead", None, "one papers", "lamp a.long.name.of.an.agent.that.is.long"]


def _said(tmp_path):
    return _load(tmp_path, (A, [lane._line("user", f"u{i}", text, **({"origin": {"kind": kind}} if kind else {})) for i, (text, kind) in enumerate(SAID)]))


def _rows(conn):
    return [tuple(r) for r in conn.execute("SELECT origin, sender FROM transcript ORDER BY line")]


def test_the_loader_stores_who_a_line_is_from(quiet, tmp_path):  # noqa: F811
    conn = _said(tmp_path)
    assert _rows(conn) == list(zip([k for _, k in SAID], SIGNED))
    assert conn.execute("SELECT COUNT(origin) FROM _types_message").fetchone()[0] == 6


def test_a_prompt_typed_while_the_agent_worked_has_its_origin(quiet, tmp_path):  # noqa: F811
    typed = {"type": "attachment", "uuid": "q1", "timestamp": "2026-12-22T08:00:00Z", "cwd": "/p",
             "attachment": {"type": "queued_command", "prompt": "wait", "commandMode": "prompt", "origin": {"kind": "human"}}}
    conn = _load(tmp_path, (A, [lane._line("user", "u1", "start"), json.dumps(typed) + "\n"]))
    assert _rows(conn) == [(None, None), ("human", None)]


def test_a_message_a_repair_puts_back_has_its_origin(quiet, tmp_path):  # noqa: F811
    """Without it a message would read as nobody's, which is how the person's own old messages read."""
    typed = {"type": "attachment", "uuid": "q1", "timestamp": "2026-12-22T08:00:00Z", "cwd": "/p",
             "attachment": {"type": "queued_command", "prompt": "wait", "commandMode": "prompt", "origin": {"kind": "human"}}}
    conn = _load(tmp_path, (A, [lane._line("user", "u1", "start"), json.dumps(typed) + "\n"]))
    for table in ("_raw_chunks WHERE id", "_edges_source WHERE chunk_id", "_types_message WHERE chunk_id"):
        conn.execute(f"DELETE FROM {table} = (SELECT chunk_id FROM _types_message WHERE entry_uuid = 'q1')")
    conn.commit()
    conn.isolation_level = None
    assert _rows(conn) == [(None, None)]
    assert repair_messages.repair(conn, pause=0)["typed"] == 1
    assert _rows(conn) == [(None, None), ("human", None)]


def test_old_rows_are_filled_once_and_a_stopped_fill_goes_on(quiet, tmp_path):  # noqa: F811
    conn = _said(tmp_path)
    right = _rows(conn)
    conn.execute("UPDATE _types_message SET origin = NULL, sender = NULL")
    assert speaker.fill(conn) == 0 and _rows(conn) != right      # these rules have been followed already
    first = conn.execute("SELECT MIN(rowid) FROM _types_message").fetchone()[0]
    conn.execute("DELETE FROM _meta WHERE key = 'speaker_rule'")
    conn.execute("INSERT INTO _meta VALUES (?, ?)", (f"speaker_fill_{speaker.RULE}", str(first + 1)))   # stopped after two
    speaker.fill(conn, batch=2)
    assert _rows(conn)[2:] == right[2:] and _rows(conn)[0] == (None, None)
    conn.execute("DELETE FROM _meta WHERE key = 'speaker_rule'")
    speaker.fill(conn, batch=2)
    assert _rows(conn) == right and speaker.filled(conn)


def test_a_database_with_no_messages_has_nothing_to_fill():
    conn = sqlite3.connect(":memory:")
    assert speaker.fill(conn) == 0
    assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0


def test_only_a_search_for_an_origin_starts_from_it(quiet, tmp_path):  # noqa: F811
    """An index of every sender would draw the search away from the week."""
    conn = _said(tmp_path)
    plan = lambda where: " ".join(r[3] for r in conn.execute(f"EXPLAIN QUERY PLAN SELECT id FROM transcript WHERE {where}"))
    assert "idx_types_message_origin" in plan("origin = 'human'")
    for where in ("type = 'assistant' AND timestamp >= 5", "type = 'user' AND sender IS NULL AND timestamp >= 5"):
        assert "idx_types_message_origin" not in plan(where) and "timestamp>?" in plan(where)
