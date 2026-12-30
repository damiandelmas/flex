import sqlite3
from pathlib import Path

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import (
    _ensure_content_tables, _ensure_core_tables, insert_chunk_atom,
)
from flex.modules.claude_code.manage.observations import (
    rebuild_observations, upsert_observation,
)


def test_observation_projection_normalizes_and_indexes_one_row(tmp_path):
    conn = sqlite3.connect(tmp_path / "cell.db")
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    conn.execute(
        "INSERT INTO _raw_sources (source_id,message_count) VALUES ('s1',0)"
    )
    chunk = {
        'id': 's1_1', 'content': 'Read docs/guide.md', 'timestamp': 100,
        'doc_id': 's1', 'chunk_number': 1, 'type': 'tool_call', 'role': 'assistant',
        'tool_name': 'Read', 'target_file': 'docs/guide.md', 'cwd': '/repo',
    }
    assert insert_chunk_atom(conn, chunk) is True
    assert upsert_observation(conn, 's1_1') is True

    row = conn.execute(
        "SELECT normalized_path,path_basename,operation_type FROM _enrich_observations"
    ).fetchone()
    assert row == ('/repo/docs/guide.md', 'guide.md', 'read')
    plan = ' '.join(r[3] for r in conn.execute(
        "EXPLAIN QUERY PLAN SELECT * FROM _enrich_observations WHERE path_basename='guide.md'"
    ))
    assert 'idx_observations_basename' in plan

    conn.execute("DELETE FROM _enrich_observations")
    assert rebuild_observations(conn) == 1
    assert conn.execute("SELECT count(*) FROM _enrich_observations").fetchone()[0] == 1
    conn.close()


def test_vector_tag_warns_when_known_content_is_semantically_invisible(tmp_path):
    from flex.modules.claude_code.contract import validate_coding_agent_cell

    conn = sqlite3.connect(tmp_path / "coverage.db")
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    conn.execute("INSERT OR REPLACE INTO _meta VALUES ('vec:model','nomic-v1.5-fp32')")
    conn.execute("INSERT INTO _raw_chunks (id,content) VALUES ('known','known answer')")
    report = validate_coding_agent_cell(conn, cell_type='codex')
    assert any(v.table == '_raw_chunks.embedding' and 'invisible' in v.message
               for v in report.warnings)
    conn.close()


def test_messages_tail_does_not_materialize_all_raw_content(tmp_path):
    conn = sqlite3.connect(tmp_path / "tail.db")
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    sql = (Path(__file__).resolve().parents[1] /
           'flex/modules/claude_code/stock/views/messages.sql').read_text()
    conn.executescript(sql)
    plan = '\n'.join(row[3] for row in conn.execute(
        "EXPLAIN QUERY PLAN SELECT * FROM messages "
        "WHERE session_id='s1' ORDER BY position DESC LIMIT 3"
    ))
    assert 'MATERIALIZE' not in plan
    assert 'idx_es_source' in plan
    assert 'CORRELATED SCALAR SUBQUERY' in plan
    conn.close()
