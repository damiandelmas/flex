"""The sessions view leaves out sessions that only said Warmup, and keeps short ones that did something."""
import sqlite3
from pathlib import Path

from flex.views import parse_view_file

VIEW = Path(__file__).resolve().parents[1] / "flex/modules/claude_code/stock/views/sessions.sql"


def test_a_short_session_is_listed_and_a_warm_up_is_not():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE _raw_sources (source_id, project, primary_cwd, git_root, title, message_count, start_time, end_time, duration_minutes, fork_count);
        CREATE TABLE _types_source_warmup (source_id, is_warmup_only);
        CREATE TABLE _enrich_session_summary (source_id, fingerprint_index);
        CREATE TABLE _enrich_source_graph (source_id, centrality, is_hub, is_bridge, community_id, community_label);
        CREATE TABLE _edges_source (chunk_id, source_id);
        CREATE TABLE _coding_agent_source_visibility (source_id, visible);
        INSERT INTO _raw_sources (source_id, title, message_count) VALUES
            ('warm', 'Warmup', 2), ('short', 'Which commit is it pinned at?', 2),
            ('untitled', NULL, 1), ('long', 'Warmup', 1192), ('hidden', 'secret', 40);
        INSERT INTO _types_source_warmup VALUES ('warm', 1), ('short', 1), ('untitled', 1), ('long', 0);
        INSERT INTO _coding_agent_source_visibility VALUES ('warm', 1), ('short', 1), ('untitled', 1), ('long', 1), ('hidden', 0);
    """)
    db.executescript(parse_view_file(VIEW)[2])
    assert {r[0] for r in db.execute("SELECT session_id FROM sessions")} == {"short", "untitled", "long"}
