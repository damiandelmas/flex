"""
Tests for flex core

Tests:
  - open_cell(path) -> sqlite3.Connection
  - run_sql(db, sql, params) -> list[dict]
  - regenerate_views(db, views) -> None (raw passthrough, no renames)
  - install_views(db, view_dir) -> None (curated views)

Run with: pytest tests/test_core.py -v
"""
import sqlite3
from hashlib import sha256
import pytest
from pathlib import Path

def _can_import_flex():
    try:
        from flex.core import open_cell, run_sql, regenerate_views
        return True
    except ImportError:
        return False


pytestmark = [
    pytest.mark.skipif(not _can_import_flex(), reason="flex.core not yet implemented (Plan 1)"),
    pytest.mark.unit,
]


# =============================================================================
# open_cell
# =============================================================================

class TestOpenCell:
    """open_cell(path) loads a .db, registers UDFs, returns connection."""

    def test_returns_connection(self, tmp_path):
        from flex.core import open_cell
        db_path = tmp_path / "test.db"
        db_path.touch()
        conn = open_cell(str(db_path))
        assert isinstance(conn, sqlite3.Connection)
        conn.close()

    def test_row_factory_is_row(self, tmp_path):
        from flex.core import open_cell
        db_path = tmp_path / "test.db"
        db_path.touch()
        conn = open_cell(str(db_path))
        assert conn.row_factory == sqlite3.Row
        conn.close()

    def test_relational_timezone_functions_are_available(self, tmp_path):
        from flex.core import open_cell

        db_path = tmp_path / "relational.db"
        conn = open_cell(str(db_path))
        try:
            row = conn.execute(
                "SELECT tz_local_time('America/Los_Angeles'), "
                "tz_offset('America/Los_Angeles'), "
                "tz_call_window('Not/A_Zone')"
            ).fetchone()
            assert isinstance(row[0], str)
            assert isinstance(row[1], int)
            assert row[2] == "unknown"
        finally:
            conn.close()

    def test_does_not_cap_database_growth(self, tmp_path):
        """A writable reopen keeps SQLite's safe maximum rather than 4 GiB."""
        from flex.core import open_cell

        db_path = tmp_path / "growing.db"
        seeded = sqlite3.connect(db_path)
        seeded.execute("CREATE TABLE payloads (body BLOB)")
        seeded.execute("INSERT INTO payloads VALUES (zeroblob(4096))")
        seeded.commit()
        seed_pages = seeded.execute("PRAGMA page_count").fetchone()[0]

        # Model a connection that permits a database to outgrow that cap.
        simulated_limit = 1_048_577
        assert seeded.execute(
            f"PRAGMA max_page_count={simulated_limit}"
        ).fetchone()[0] == simulated_limit
        assert simulated_limit > seed_pages
        seeded.close()

        conn = open_cell(str(db_path))
        try:
            page_count = conn.execute("PRAGMA page_count").fetchone()[0]
            max_page_count = conn.execute("PRAGMA max_page_count").fetchone()[0]

            # SQLite's default safe maximum is much larger; open_cell must not
            # replace it with a 1,048,576-page ceiling or page_count.
            assert max_page_count > 1_048_576
            assert max_page_count > page_count

            conn.execute("INSERT INTO payloads VALUES (zeroblob(131072))")
            conn.commit()
            assert conn.execute("PRAGMA page_count").fetchone()[0] > page_count
        finally:
            conn.close()

    def test_set_meta_creates_canonical_surface(self, tmp_path):
        """set_meta() creates _metadata plus legacy read/write compatibility."""
        from flex.core import open_cell, set_meta, get_meta
        db_path = tmp_path / "test.db"
        bare = sqlite3.connect(str(db_path))
        bare.close()
        conn = open_cell(str(db_path))
        set_meta(conn, 'description', 'Test cell')
        assert get_meta(conn, 'description') == 'Test cell'
        objects = conn.execute(
            "SELECT name,type FROM sqlite_master "
            "WHERE name IN ('_metadata','_meta') ORDER BY name"
        ).fetchall()
        assert [tuple(row) for row in objects] == [
            ("_meta", "view"), ("_metadata", "table"),
        ]
        conn.close()

    def test_readonly_open_does_not_change_published_bytes(self, tmp_path):
        from flex.core import open_cell_readonly

        db_path = tmp_path / "static.db"
        seeded = sqlite3.connect(db_path)
        seeded.execute("CREATE TABLE facts(value TEXT)")
        seeded.execute("INSERT INTO facts VALUES ('preserved')")
        seeded.commit()
        seeded.execute("PRAGMA journal_mode=DELETE")
        seeded.close()
        before = sha256(db_path.read_bytes()).hexdigest()

        db = open_cell_readonly(db_path)
        try:
            assert db.execute("SELECT value FROM facts").fetchone()[0] == "preserved"
            assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        finally:
            db.close()

        assert sha256(db_path.read_bytes()).hexdigest() == before
        with sqlite3.connect(db_path) as check:
            assert check.execute("PRAGMA journal_mode").fetchone()[0] == "delete"

    def test_readonly_open_falls_back_to_immutable_uri(self, monkeypatch, tmp_path):
        """Read query opens still work when SQLite cannot create lock files."""
        from flex import core

        db_path = tmp_path / "test.db"
        calls = []

        class FakeConnection:
            row_factory = None

            def create_function(self, *_args, **_kwargs):
                pass

            def execute(self, sql):
                calls.append(sql)

                class Cursor:
                    def fetchone(self):
                        return (1,)

                return Cursor()

        def fake_connect(database, **kwargs):
            calls.append((database, kwargs))
            if database == f"file:{db_path}?mode=ro":
                raise sqlite3.OperationalError("unable to open database file")
            return FakeConnection()

        monkeypatch.setattr(core.sqlite3, "connect", fake_connect)

        conn = core.open_cell_readonly(db_path)

        assert isinstance(conn, FakeConnection)
        assert conn.row_factory == sqlite3.Row
        assert calls[0][0] == f"file:{db_path}?mode=ro"
        assert calls[1][0] == f"file:{db_path}?mode=ro&immutable=1"
        assert calls[1][1]["uri"] is True
        assert "PRAGMA schema_version" in calls
        assert "PRAGMA query_only=ON" in calls


# =============================================================================
# run_sql
# =============================================================================

class TestRunSQL:
    """run_sql(db, sql, params) executes SQL and returns list[dict]."""

    def test_returns_list_of_dicts(self, qmem_cell):
        from flex.core import run_sql
        results = run_sql(qmem_cell, "SELECT * FROM _raw_chunks LIMIT 2")
        assert isinstance(results, list)
        assert len(results) == 2
        assert isinstance(results[0], dict)

    def test_dict_has_column_names(self, qmem_cell):
        from flex.core import run_sql
        results = run_sql(qmem_cell, "SELECT id, content FROM _raw_chunks LIMIT 1")
        assert 'id' in results[0]
        assert 'content' in results[0]

    def test_params_interpolation(self, qmem_cell):
        from flex.core import run_sql
        results = run_sql(
            qmem_cell,
            "SELECT * FROM _raw_sources WHERE doc_type = :dtype",
            {'dtype': 'architecture'}
        )
        assert len(results) == 1
        assert results[0]['source_id'] == 'src-arch'

    def test_empty_result(self, qmem_cell):
        from flex.core import run_sql
        results = run_sql(
            qmem_cell,
            "SELECT * FROM _raw_chunks WHERE id = 'nonexistent'"
        )
        assert results == []

    def test_count_query(self, qmem_cell):
        from flex.core import run_sql
        results = run_sql(qmem_cell, "SELECT COUNT(*) as n FROM _raw_chunks")
        assert results[0]['n'] == 9


# =============================================================================
# regenerate_views — raw passthrough
# =============================================================================

class TestRegenerateViews:
    """regenerate_views(db, views) discovers tables, emits raw CREATE VIEW."""

    def test_creates_views_with_explicit_param(self, qmem_cell):
        from flex.views import regenerate_views
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        views = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view' ORDER BY name"
        ).fetchall()
        names = {v[0] for v in views}
        assert 'sections' in names
        assert 'documents' in names

    def test_raw_column_names_no_renames(self, claude_code_cell):
        """Auto-generated views have raw column names — no renames."""
        from flex.views import regenerate_views
        regenerate_views(claude_code_cell, views={'messages': 'chunk', 'sessions': 'source'})
        cols = claude_code_cell.execute("PRAGMA table_info(messages)").fetchall()
        col_names = {c[1] for c in cols}
        # Raw column names — no renames applied
        assert 'tool_name' in col_names, "Should have raw 'tool_name', not 'action'"
        assert 'action' not in col_names, "Should NOT have renamed 'action'"
        assert 'kind' not in col_names, "Should NOT have renamed 'kind'"

    def test_view_has_one_row_per_chunk(self, qmem_cell):
        """Views must not multiply rows (1:1 PK rule)."""
        from flex.views import regenerate_views
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        chunk_count = qmem_cell.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
        views = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view'"
        ).fetchall()
        for (view_name,) in views:
            view_count = qmem_cell.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0]
            assert view_count <= chunk_count, \
                f"View '{view_name}' has {view_count} rows but only {chunk_count} chunks"

    def test_idempotent(self, qmem_cell):
        """Calling regenerate_views twice should produce same result."""
        from flex.views import regenerate_views
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        views_first = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view' ORDER BY name"
        ).fetchall()
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        views_second = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view' ORDER BY name"
        ).fetchall()
        assert views_first == views_second

    def test_detect_existing_views(self, qmem_cell):
        """When views=None, re-creates existing views from sqlite_master."""
        from flex.views import regenerate_views
        # First call creates views
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        # Second call with no param should detect and re-create
        regenerate_views(qmem_cell)
        views = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view' ORDER BY name"
        ).fetchall()
        names = {v[0] for v in views}
        assert 'sections' in names
        assert 'documents' in names

    def test_enrichment_wipe_safe(self, qmem_cell):
        """Views still work after enrichment tables are wiped."""
        from flex.views import regenerate_views
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        qmem_cell.execute("DELETE FROM _enrich_source_graph")
        qmem_cell.execute("DELETE FROM _enrich_types")
        views = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view'"
        ).fetchall()
        for (view_name,) in views:
            rows = qmem_cell.execute(f"SELECT * FROM {view_name}").fetchall()
            assert len(rows) > 0, f"View '{view_name}' should still have rows after enrich wipe"

    def test_no_meta_view_keys_needed(self, qmem_cell):
        """Views work without any view:* keys in _meta."""
        from flex.views import regenerate_views
        # Verify no view keys exist
        count = qmem_cell.execute(
            "SELECT COUNT(*) FROM _meta WHERE key LIKE 'view:%'"
        ).fetchone()[0]
        assert count == 0, "Fixture should not have view:* meta keys"
        # Views still generate fine with explicit params
        regenerate_views(qmem_cell, views={'sections': 'chunk'})
        views = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view'"
        ).fetchall()
        assert len(views) > 0


class TestAcpViews:
    """Generated ACP compatibility views for coding-agent cells."""

    REQUIRED_COLUMNS = {
        'provider',
        'native_cell',
        'native_session_id',
        'native_record_id',
        'source_id',
        'chunk_id',
        'source_path',
        'source_offset_or_rowid',
        'raw_payload_ref',
        'fidelity_status',
        'inferred',
        'event_type',
        'event_role',
        'event_text',
        'tool_name',
        'target_file',
        'timestamp',
    }

    def test_acp_views_created_for_coding_agent_cell(self, claude_code_cell):
        from flex.views import regenerate_views
        regenerate_views(claude_code_cell, views={'messages': 'chunk', 'sessions': 'source'})
        names = {
            r[0] for r in claude_code_cell.execute(
                "SELECT name FROM sqlite_master WHERE type='view'"
            ).fetchall()
        }
        assert {'acp_sessions', 'acp_events', 'acp_category_coverage'} <= names

    def test_acp_views_have_required_drillback_columns(self, claude_code_cell):
        from flex.views import regenerate_views
        regenerate_views(claude_code_cell, views={'messages': 'chunk', 'sessions': 'source'})
        for view_name in ('acp_sessions', 'acp_events'):
            cols = {
                r[1] for r in claude_code_cell.execute(
                    f"PRAGMA table_info({view_name})"
                ).fetchall()
            }
            assert self.REQUIRED_COLUMNS <= cols

    def test_acp_queries_return_sample_counts(self, claude_code_cell):
        from flex.views import regenerate_views
        regenerate_views(claude_code_cell, views={'messages': 'chunk', 'sessions': 'source'})
        session_count = claude_code_cell.execute(
            "SELECT COUNT(*) FROM acp_sessions"
        ).fetchone()[0]
        event_rows = claude_code_cell.execute(
            "SELECT event_type, fidelity_status, COUNT(*) "
            "FROM acp_events GROUP BY 1,2"
        ).fetchall()
        coverage_rows = claude_code_cell.execute(
            "SELECT * FROM acp_category_coverage"
        ).fetchall()
        drillback = dict(claude_code_cell.execute(
            "SELECT provider, native_session_id, native_record_id, source_id, "
            "chunk_id, event_type, tool_name, target_file "
            "FROM acp_events WHERE chunk_id = 'session-aaa:0'"
        ).fetchone())

        assert session_count == 2
        assert event_rows
        assert coverage_rows
        assert drillback['provider'] == 'claude_code'
        assert drillback['native_session_id'] == 'session-aaa'
        assert drillback['native_record_id'] == 'session-aaa:0'
        assert drillback['event_type'] in {'tool_call', 'terminal_create'}
        assert drillback['tool_name'] == 'Read'
        assert drillback['target_file'] == '/path/to/file0.py'

    def test_acp_views_not_created_for_docpac_cell(self, qmem_cell):
        from flex.views import regenerate_views
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        names = {
            r[0] for r in qmem_cell.execute(
                "SELECT name FROM sqlite_master WHERE type='view'"
            ).fetchall()
        }
        assert 'acp_events' not in names

    def test_acp_provider_from_meta_cell_type(self, claude_code_cell):
        """_meta.cell_type is authoritative for the ACP provider literal."""
        from flex.views import regenerate_views
        claude_code_cell.execute(
            "INSERT INTO _meta VALUES ('cell_type', 'codex')"
        )
        regenerate_views(claude_code_cell, views={'messages': 'chunk', 'sessions': 'source'})
        providers = {
            r[0] for r in claude_code_cell.execute(
                "SELECT DISTINCT provider FROM acp_events "
                "UNION SELECT DISTINCT native_cell FROM acp_sessions"
            ).fetchall()
        }
        assert providers == {'codex'}

    def test_acp_provider_sidecar_beats_substrate_table(self, claude_code_cell):
        """Without cell_type meta, a codex sidecar must win over the shared
        _types_message substrate table (every non-Claude coding-agent cell
        carries _types_message via the claude_code substrate)."""
        from flex.views import regenerate_views
        claude_code_cell.execute(
            "CREATE TABLE _types_codex_turn (chunk_id TEXT PRIMARY KEY, model TEXT)"
        )
        regenerate_views(claude_code_cell, views={'messages': 'chunk', 'sessions': 'source'})
        provider = claude_code_cell.execute(
            "SELECT provider FROM acp_events LIMIT 1"
        ).fetchone()[0]
        assert provider == 'codex'

    def test_acp_provider_claude_code_unchanged(self, claude_code_cell):
        """A plain claude_code cell (substrate tables only) keeps its provider."""
        from flex.views import regenerate_views
        regenerate_views(claude_code_cell, views={'messages': 'chunk', 'sessions': 'source'})
        provider = claude_code_cell.execute(
            "SELECT provider FROM acp_events LIMIT 1"
        ).fetchone()[0]
        assert provider == 'claude_code'


# =============================================================================
# install_views — curated view layer
# =============================================================================

class TestInstallViews:
    """install_views(db, view_dir) installs curated .sql views into _views table."""

    def test_installs_curated_view(self, qmem_cell, tmp_path):
        from flex.views import install_views
        # Write a simple curated view
        view_file = tmp_path / "test_view.sql"
        view_file.write_text(
            "-- @name: test_chunks\n"
            "-- @description: Simple test view\n\n"
            "DROP VIEW IF EXISTS test_chunks;\n"
            "CREATE VIEW test_chunks AS SELECT id, content FROM _raw_chunks;\n"
        )
        install_views(qmem_cell, tmp_path)
        # View exists
        rows = qmem_cell.execute("SELECT * FROM test_chunks LIMIT 1").fetchall()
        assert len(rows) > 0
        # _views table populated
        meta = qmem_cell.execute(
            "SELECT name, description FROM _views WHERE name = 'test_chunks'"
        ).fetchone()
        assert meta is not None
        assert meta[0] == 'test_chunks'
        assert meta[1] == 'Simple test view'

    def test_views_table_created(self, qmem_cell, tmp_path):
        from flex.views import install_views, _has_table
        assert not _has_table(qmem_cell, '_views')
        install_views(qmem_cell, tmp_path)  # empty dir, but creates table
        assert _has_table(qmem_cell, '_views')

    def test_curated_view_discoverable(self, qmem_cell, tmp_path):
        from flex.views import install_views
        view_file = tmp_path / "hub_docs.sql"
        view_file.write_text(
            "-- @name: hub_docs\n"
            "-- @description: Hub documents with high centrality\n\n"
            "DROP VIEW IF EXISTS hub_docs;\n"
            "CREATE VIEW hub_docs AS\n"
            "SELECT src.source_id, src.title, g.centrality\n"
            "FROM _raw_sources src\n"
            "LEFT JOIN _enrich_source_graph g ON src.source_id = g.source_id\n"
            "WHERE g.is_hub = 1;\n"
        )
        install_views(qmem_cell, tmp_path)
        # Discoverable via _views
        names = [r[0] for r in qmem_cell.execute("SELECT name FROM _views").fetchall()]
        assert 'hub_docs' in names


class TestCuratedPrecedence:
    """Curated views in _views table take precedence over auto-generated."""

    def test_curated_survives_regenerate(self, qmem_cell, tmp_path):
        from flex.views import install_views, regenerate_views
        # Install a curated 'sections' view
        view_file = tmp_path / "sections.sql"
        view_file.write_text(
            "-- @name: sections\n"
            "-- @description: Curated sections view\n\n"
            "DROP VIEW IF EXISTS sections;\n"
            "CREATE VIEW sections AS\n"
            "SELECT id, content, timestamp FROM _raw_chunks;\n"
        )
        install_views(qmem_cell, tmp_path)
        # Curated sections has 3 columns
        cols_before = qmem_cell.execute("PRAGMA table_info(sections)").fetchall()
        assert len(cols_before) == 3

        # regenerate_views should NOT overwrite the curated view
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        cols_after = qmem_cell.execute("PRAGMA table_info(sections)").fetchall()
        assert len(cols_after) == 3, "Curated view should survive regenerate_views()"

    def test_auto_generated_still_created_for_non_curated(self, qmem_cell, tmp_path):
        from flex.views import install_views, regenerate_views
        # Install curated 'sections' only
        view_file = tmp_path / "sections.sql"
        view_file.write_text(
            "-- @name: sections\n"
            "-- @description: Curated sections\n\n"
            "DROP VIEW IF EXISTS sections;\n"
            "CREATE VIEW sections AS SELECT id FROM _raw_chunks;\n"
        )
        install_views(qmem_cell, tmp_path)
        # regenerate_views creates 'documents' (not curated) but skips 'sections'
        regenerate_views(qmem_cell, views={'sections': 'chunk', 'documents': 'source'})
        views = qmem_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='view' ORDER BY name"
        ).fetchall()
        names = {v[0] for v in views}
        assert 'sections' in names  # curated
        assert 'documents' in names  # auto-generated


# =============================================================================
# _ops table + log_op
# =============================================================================

class TestOpsTable:
    """_ops table: cell mutation provenance."""

    def test_ensure_ops_table_creates_table(self, empty_cell):
        from flex.core import ensure_ops_table
        ensure_ops_table(empty_cell)
        tables = empty_cell.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='_ops'"
        ).fetchall()
        assert len(tables) == 1

    def test_ensure_ops_table_idempotent(self, empty_cell):
        from flex.core import ensure_ops_table
        ensure_ops_table(empty_cell)
        ensure_ops_table(empty_cell)  # should not raise
        count = empty_cell.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='_ops'"
        ).fetchone()[0]
        assert count == 1

    def test_log_op_basic(self, empty_cell):
        from flex.core import log_op
        log_op(empty_cell, 'build_similarity_graph', '_enrich_source_graph',
               rows_affected=100, source='meditate.py')
        rows = empty_cell.execute("SELECT * FROM _ops").fetchall()
        assert len(rows) == 1
        row = dict(rows[0])
        assert row['operation'] == 'build_similarity_graph'
        assert row['target'] == '_enrich_source_graph'
        assert row['rows_affected'] == 100
        assert row['source'] == 'meditate.py'
        assert row['timestamp'] is not None

    def test_log_op_with_params(self, empty_cell):
        import json
        from flex.core import log_op
        log_op(empty_cell, 'build_similarity_graph', '_enrich_source_graph',
               params={'threshold': 0.55, 'where': 'chunks>=20'},
               rows_affected=1037, source='rebuild_all.py')
        row = dict(empty_cell.execute("SELECT * FROM _ops").fetchone())
        params = json.loads(row['params'])
        assert params['threshold'] == 0.55
        assert params['where'] == 'chunks>=20'

    def test_log_op_with_sql(self, empty_cell):
        from flex.core import log_op
        log_op(empty_cell, 'run_sandbox', '_enrich_*',
               sql='result["test"] = 42', source='meditate.py')
        row = dict(empty_cell.execute("SELECT * FROM _ops").fetchone())
        assert row['sql'] == 'result["test"] = 42'

    def test_log_op_params_none(self, empty_cell):
        from flex.core import log_op
        log_op(empty_cell, 'install_views', '_views', source='views.py')
        row = dict(empty_cell.execute("SELECT * FROM _ops").fetchone())
        assert row['params'] is None

    def test_multiple_ops_ordered(self, empty_cell):
        from flex.core import log_op
        log_op(empty_cell, 'op1', 'target1', source='a.py')
        log_op(empty_cell, 'op2', 'target2', source='b.py')
        log_op(empty_cell, 'op3', 'target3', source='c.py')
        rows = empty_cell.execute(
            "SELECT operation FROM _ops ORDER BY id"
        ).fetchall()
        assert [r[0] for r in rows] == ['op1', 'op2', 'op3']

    def test_ops_queryable_by_operation(self, empty_cell):
        from flex.core import log_op
        log_op(empty_cell, 'build_similarity_graph', '_enrich_source_graph',
               params={'threshold': 0.5}, source='test')
        log_op(empty_cell, 'build_similarity_graph', '_enrich_source_graph',
               params={'threshold': 0.55}, source='test')
        log_op(empty_cell, 'install_views', '_views', source='test')
        rows = empty_cell.execute(
            "SELECT json_extract(params, '$.threshold') as threshold "
            "FROM _ops WHERE operation = 'build_similarity_graph' "
            "ORDER BY id"
        ).fetchall()
        assert len(rows) == 2
        assert rows[0][0] == 0.5
        assert rows[1][0] == 0.55

    def test_ops_stays_small(self, empty_cell):
        """_ops logs mutations, not queries — stays at tens of entries."""
        from flex.core import log_op
        # Simulate a typical meditate run
        log_op(empty_cell, 'rebuild_warmup_types', '_types_source_warmup',
               rows_affected=1196, source='rebuild_all.py')
        log_op(empty_cell, 'build_similarity_graph', '_enrich_source_graph',
               rows_affected=1037, source='rebuild_all.py')
        log_op(empty_cell, 'persist_graph_scores', '_enrich_source_graph',
               rows_affected=1037, source='meditate.py')
        log_op(empty_cell, 'build_file_graph', '_enrich_file_graph',
               rows_affected=2409, source='rebuild_all.py')
        log_op(empty_cell, 'build_delegation_graph', '_enrich_delegation_graph',
               rows_affected=1732, source='rebuild_all.py')
        count = empty_cell.execute("SELECT COUNT(*) FROM _ops").fetchone()[0]
        assert count == 5

