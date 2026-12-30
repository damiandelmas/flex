"""A hidden session shows in no view of a Claude Code database."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import test_session_lane as lane
from flex.modules.claude_code.compile import session_files, worker as w
from flex.views import install_views

quiet = lane.quiet
STOCK = Path(w.__file__).resolve().parents[1] / "stock" / "views"


def test_a_hidden_session_shows_in_no_view(quiet):
    conn = lane._cell(quiet / "c.db")
    ids = {"shown": "aaaaaaaa-2222-3333-4444-555555555555", "hidden": "bbbbbbbb-2222-3333-4444-555555555555"}
    kinds = [{"type": "system", "subtype": s} for s in ("compact_boundary", "local_command", "stop_hook_summary")]
    kinds += [{"type": "attachment", "attachment": {"type": t}} for t in ("context_sections", "hook_success", "queued_command")]
    kinds += [{"type": "queue-operation"}, {"type": "assistant", "requestId": "r", "uuid": "q",
              "message": {"role": "assistant", "model": "m", "usage": {"output_tokens": 1}, "content": [{"type": "text", "text": "hi"}]}}]
    for name, sid in ids.items():
        for stem in (sid, "agent-" + name):
            folder = quiet / "p" / sid / "subagents" if stem != sid else quiet / "p"
            folder.mkdir(parents=True, exist_ok=True)
            path = folder / f"{stem}.jsonl"
            path.write_text("".join(lane._session(3)) + "".join(lane._dump({"sessionId": sid, "timestamp": "2026-12-22T08:00:00Z", **k}) for k in kinds))
            lane._sync(conn, path)
        (quiet / "p" / sid / "tool-results").mkdir()
        (quiet / "p" / sid / "tool-results" / "o.txt").write_text("out")
        session_files.store_file(conn, quiet / "p" / sid / "tool-results" / "o.txt", sid, None)
        conn.execute("INSERT INTO _raw_history VALUES ('h', ?, ?, 1, ?)", (len(name), sid, json.dumps({"display": name})))
        conn.commit()
    conn.execute("CREATE TABLE IF NOT EXISTS _meta(key TEXT PRIMARY KEY, value TEXT)")
    # Made by the daily enrichment; the sessions view joins them.
    conn.execute("CREATE TABLE _enrich_session_summary(source_id TEXT, fingerprint_index TEXT)")
    conn.execute("CREATE TABLE _enrich_source_graph(source_id TEXT, centrality REAL, is_hub INT, is_bridge INT, community_id INT, community_label TEXT)")
    install_views(conn, STOCK)
    w.install_native_views(conn, force=True)
    conn.execute("UPDATE _coding_agent_source_visibility SET visible = 1")
    # This one reads tables only the daily enrichment makes; it tests visibility itself.
    views = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'view' AND name <> 'session_repository_evidence'")]

    def held(view):
        rows = conn.execute(f'SELECT * FROM "{view}"').fetchall()
        return {n for n, sid in ids.items() if any(sid in str(r) or "agent-" + n in str(r) for r in rows)}

    both = {v for v in views if held(v) == {"shown", "hidden"}}
    assert {"transcript", "tool_uses", "entries", "requests", "subagents", "history", "session_files", "messages"} <= both
    conn.execute("UPDATE _coding_agent_source_visibility SET visible = 0 WHERE source_id IN (?, 'agent-hidden')", (ids["hidden"],))
    assert {v: held(v) for v in both} == {v: {"shown"} for v in both}
