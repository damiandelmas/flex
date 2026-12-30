import json
import sqlite3
from pathlib import Path

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import (
    _ensure_content_tables,
    _ensure_core_tables,
    ensure_source_exists,
)
from flex.modules.claude_code.manage.observations import ensure_observation_schema
from flex.modules.claude_code.manage.session_scope import (
    backfill_primary_cwds,
    first_cwd_from_lines,
)
from flex.modules.claude_code.source_visibility import refresh_source_visibility
from flex.modules.soma.compile import ensure_tables as ensure_soma_tables


ROOT = Path(__file__).resolve().parents[1]


def _cell(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    ensure_soma_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    ensure_observation_schema(conn)
    return conn


def test_first_cwd_uses_first_explicit_jsonl_value():
    lines = [
        "not json\n",
        json.dumps({"type": "progress"}) + "\n",
        json.dumps({"cwd": "/repo/first"}) + "\n",
        json.dumps({"cwd": "/repo/later"}) + "\n",
    ]
    assert first_cwd_from_lines(lines) == "/repo/first"


def test_existing_source_and_backfill_preserve_launch_cwd(tmp_path):
    conn = _cell(tmp_path / "cell.db")
    conn.execute(
        "INSERT INTO _raw_sources (source_id, message_count) VALUES ('live', 0)"
    )
    ensure_source_exists(conn, "live", cwd="/repo/live")
    ensure_source_exists(conn, "live", cwd="/repo/ignored")
    assert conn.execute(
        "SELECT primary_cwd FROM _raw_sources WHERE source_id='live'"
    ).fetchone()[0] == "/repo/live"

    conn.execute(
        "INSERT INTO _raw_sources (source_id, message_count) VALUES ('old', 0)"
    )
    projects = tmp_path / "projects" / "encoded-project"
    projects.mkdir(parents=True)
    (projects / "old.jsonl").write_text(
        json.dumps({"type": "user", "cwd": "/repo/original"}) + "\n",
        encoding="utf-8",
    )
    assert backfill_primary_cwds(conn, tmp_path / "projects") == 1
    assert backfill_primary_cwds(conn, tmp_path / "projects") == 0
    assert conn.execute(
        "SELECT primary_cwd FROM _raw_sources WHERE source_id='old'"
    ).fetchone()[0] == "/repo/original"
    conn.close()


def test_sessions_and_repository_evidence_are_composable(tmp_path):
    conn = _cell(tmp_path / "cell.db")
    conn.execute(
        """INSERT INTO _raw_sources
           (source_id, project, git_root, primary_cwd, message_count)
           VALUES ('s1', 'launch-label', '/launch/repo', '/launch/repo/seat', 0)"""
    )
    for chunk_id, position in (("s1_1", 1), ("s1_2", 2), ("s1_3", 3)):
        conn.execute(
            "INSERT INTO _raw_chunks (id, timestamp) VALUES (?, ?)",
            (chunk_id, 100 + position),
        )
        conn.execute(
            "INSERT INTO _edges_source (chunk_id, source_id, source_type, position) "
            "VALUES (?, 's1', 'claude-code', ?)",
            (chunk_id, position),
        )

    conn.execute(
        """INSERT INTO _enrich_observations
           (chunk_id, session_id, position, timestamp, target_file,
            normalized_path, path_basename, operation_type)
           VALUES ('s1_1','s1',1,101,'/work/repo/src/a.py',
                   '/work/repo/src/a.py','a.py','read')"""
    )
    conn.execute(
        "INSERT INTO _enrich_repo_identity VALUES "
        "('repo-hash', '/work/repo', 'repo-project', NULL)"
    )
    conn.execute(
        """INSERT INTO _edges_soft_ops
           (chunk_id, file_path, inferred_op)
           VALUES ('s1_2','/unregistered/one.txt','read'),
                  ('s1_2','/unregistered/two.txt','read')"""
    )
    conn.execute(
        """INSERT INTO _enrich_observations
           (chunk_id, session_id, position, timestamp, tool_name,
            normalized_path, path_basename, operation_type)
           VALUES ('s1_3','s1',3,103,'Bash',
                   '/work/repo/scripts','scripts','stdout_observation')"""
    )
    refresh_source_visibility(conn)

    views = ROOT / "flex/modules/claude_code/stock/views"
    conn.executescript((views / "sessions.sql").read_text())
    conn.executescript((views / "session_repository_evidence.sql").read_text())

    session = conn.execute(
        "SELECT primary_cwd, git_root FROM sessions WHERE session_id='s1'"
    ).fetchone()
    assert session == ("/launch/repo/seat", "/launch/repo")

    direct = conn.execute(
        """SELECT repo_path, project, resolution
           FROM session_repository_evidence
           WHERE evidence_path='/work/repo/src/a.py'"""
    ).fetchone()
    assert direct == ("/work/repo", "repo-project", "path_prefix")

    compiled = conn.execute(
        """SELECT evidence_basis, repo_path, resolution
           FROM session_repository_evidence
           WHERE chunk_id='s1_3'"""
    ).fetchone()
    assert compiled == ("compiled_observation", "/work/repo", "path_prefix")

    soft = conn.execute(
        """SELECT evidence_path, resolution
           FROM session_repository_evidence
           WHERE chunk_id='s1_2'
           ORDER BY evidence_path"""
    ).fetchall()
    assert soft == [
        ("/unregistered/one.txt", "unresolved_path"),
        ("/unregistered/two.txt", "unresolved_path"),
    ]
    conn.close()
