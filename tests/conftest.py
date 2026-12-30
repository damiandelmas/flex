"""
Flex Test Fixtures

Provides in-memory chunk-atom databases for testing schema contracts,
view generation, and migration correctness. No flex imports needed.

Run with: pytest tests/ -v
"""
import os
import tempfile
import pytest

# The identity stores take their place under the home folder when they are imported: here, one that is thrown away.
_HOME, _IDENTITIES = os.environ.get("HOME"), tempfile.TemporaryDirectory(prefix="flex-test-identities-")
os.environ["HOME"] = _IDENTITIES.name
from flex.modules.soma.lib.identity import content_identity, file_identity, repo_identity, url_identity  # noqa: E402,F401
if _HOME is None:
    del os.environ["HOME"]
else:
    os.environ["HOME"] = _HOME


@pytest.fixture(autouse=True, scope="session")
def _allow_ephemeral_identity():
    """Every pytest fixture lives in a temporary folder, whose files SOMA gives no
    identity (see flex/modules/soma/lib/identity/file_identity/identity.py: is_ephemeral). Tests opt the
    whole session back in; production never sets this."""
    os.environ.setdefault("SOMA_ALLOW_EPHEMERAL", "1")
    yield


LEDGER_TEST_TARGET_CELLS = [
    "cell", "cell-1", "cell-codex-test", "codex-cell", "pi-cell", "ledger-cell",
    "claude-cell", "docs-cell", "objects-cell", "cc-cell",
]


from pathlib import Path
_THIS_COMPUTERS_REGISTRY = Path(os.path.expanduser("~")) / ".flex" / "registry.db"


@pytest.fixture(autouse=True)
def _no_settings_of_this_computer(monkeypatch):
    """A test never takes the settings of the person who runs it: the Claude homes
    named there, for one, would be read as if they were the test's own."""
    from flex import settings
    found = settings.registry_path

    def elsewhere():
        path = found()
        return Path("/nonexistent/registry.db") if path == _THIS_COMPUTERS_REGISTRY else path

    monkeypatch.setattr(settings, "registry_path", elsewhere)
    yield


@pytest.fixture(autouse=True)
def _no_services_on_this_computer(monkeypatch):
    """An install under test must not make or start a search service on the computer that runs the tests."""
    monkeypatch.setattr("flex.setup_search.install", lambda say=print: True)


@pytest.fixture(autouse=True)
def _no_claude_code_of_this_computer(monkeypatch, tmp_path_factory):
    """An install under test copies its skills and its settings into a folder of the test's own."""
    from flex import cli
    home = tmp_path_factory.mktemp("claude-home")
    monkeypatch.setattr(cli, "CLAUDE_DIR", home / ".claude")
    monkeypatch.setattr(cli, "CLAUDE_JSON", home / ".claude.json")


@pytest.fixture(autouse=True)
def _ledger_test_target_cells(monkeypatch):
    """The Ledger refuses target ids the registry does not hold; tests annotate
    made-up databases, so the registry they see lists those ids."""
    from flex.modules.extension.ledger import install
    monkeypatch.setattr(install, "list_cells",
                        lambda: [{"id": i, "name": i} for i in LEDGER_TEST_TARGET_CELLS])
    yield
import sqlite3
import struct


# =============================================================================
# SCHEMA DDL — canonical chunk-atom tables
# =============================================================================

CHUNK_ATOM_DDL = """
-- RAW LAYER (immutable, COMPILE writes here)
CREATE TABLE _raw_chunks (
    id TEXT PRIMARY KEY,
    content TEXT,
    embedding BLOB,
    timestamp INTEGER
);

CREATE TABLE _raw_sources (
    source_id TEXT PRIMARY KEY,
    file_date TEXT,
    temporal TEXT,
    doc_type TEXT,
    title TEXT,
    summary TEXT,
    source_path TEXT,
    type TEXT,
    status TEXT,
    keywords TEXT,
    embedding BLOB
);

-- EDGE LAYER (append-only relationships)
CREATE TABLE _edges_source (
    chunk_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_type TEXT DEFAULT 'markdown',
    position INTEGER
);
CREATE INDEX idx_es_chunk ON _edges_source(chunk_id);
CREATE INDEX idx_es_source ON _edges_source(source_id);

-- TYPES LAYER (immutable COMPILE classification — pipeline signature)
-- Doc-pac pipeline: _types_docpac. Claude Code pipeline: _types_message.
CREATE TABLE _types_docpac (
    chunk_id TEXT PRIMARY KEY,
    temporal TEXT,
    doc_type TEXT,
    facet TEXT,
    section_title TEXT,
    yaml_type TEXT,
    yaml_status TEXT
);

-- ENRICHMENT LAYER (mutable, meditate writes here)
CREATE TABLE _enrich_source_graph (
    source_id TEXT PRIMARY KEY,
    centrality REAL,
    is_hub INTEGER DEFAULT 0,
    is_bridge INTEGER DEFAULT 0,
    community_id INTEGER
);

CREATE TABLE _enrich_types (
    chunk_id TEXT PRIMARY KEY,
    semantic_role TEXT,
    confidence REAL DEFAULT 1.0
);

-- METADATA
CREATE TABLE _meta (
    key TEXT PRIMARY KEY,
    value TEXT
);

-- PRESETS (SQL skills — discoverable via SELECT name, description, params FROM _presets)
CREATE TABLE _presets (
    name TEXT PRIMARY KEY,
    description TEXT,
    params TEXT DEFAULT '',
    sql TEXT,
    source TEXT DEFAULT 'stock'
);

-- FTS (content-synced)
CREATE VIRTUAL TABLE chunks_fts USING fts5(
    content,
    content='_raw_chunks',
    content_rowid='rowid'
);

CREATE TRIGGER raw_chunks_ai AFTER INSERT ON _raw_chunks BEGIN
    INSERT INTO chunks_fts(rowid, content) VALUES (new.rowid, new.content);
END;
CREATE TRIGGER raw_chunks_ad AFTER DELETE ON _raw_chunks BEGIN
    INSERT INTO chunks_fts(chunks_fts, rowid, content) VALUES('delete', old.rowid, old.content);
END;
CREATE TRIGGER raw_chunks_au AFTER UPDATE ON _raw_chunks BEGIN
    INSERT INTO chunks_fts(chunks_fts, rowid, content) VALUES('delete', old.rowid, old.content);
    INSERT INTO chunks_fts(rowid, content) VALUES (new.rowid, new.content);
END;
"""

# Claude Code-specific tables (module additions)
CLAUDE_CODE_MODULE_DDL = """
-- Tool operations (1:1, PK on chunk_id — safe for view)
CREATE TABLE _edges_tool_ops (
    chunk_id TEXT PRIMARY KEY,
    tool_name TEXT,
    target_file TEXT,
    success INTEGER,
    cwd TEXT,
    git_branch TEXT
);

-- TYPES: COMPILE-written message classification (immutable)
CREATE TABLE _types_message (
    chunk_id TEXT PRIMARY KEY,
    type TEXT,
    role TEXT,
    chunk_number INTEGER,
    parent_uuid TEXT,
    is_sidechain INTEGER,
    entry_uuid TEXT
);

-- Edge tables (renamed from flat schema)
CREATE TABLE _edges_delegations (
    id INTEGER PRIMARY KEY,
    chunk_id TEXT,
    child_session_id TEXT,
    agent_type TEXT,
    created_at INTEGER,
    parent_source_id TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_deleg_chunk_child
    ON _edges_delegations(chunk_id, child_session_id);

CREATE TABLE _edges_soft_ops (
    id INTEGER PRIMARY KEY,
    chunk_id TEXT,
    file_path TEXT,
    file_uuid TEXT,
    inferred_op TEXT,
    confidence TEXT
);

CREATE TABLE _edges_git_state (
    id INTEGER PRIMARY KEY,
    session_id TEXT,
    repo_path TEXT,
    phase TEXT,
    ts INTEGER,
    head_commit TEXT,
    branch TEXT
);
"""

# SOMA identity edge tables (1:N, NO PK on chunk_id — NOT in view)
SOMA_MODULE_DDL = """
CREATE TABLE IF NOT EXISTS _edges_file_identity (
    chunk_id TEXT NOT NULL,
    file_uuid TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_efi_chunk ON _edges_file_identity(chunk_id);
CREATE INDEX IF NOT EXISTS idx_efi_uuid ON _edges_file_identity(file_uuid);

CREATE TABLE IF NOT EXISTS _edges_repo_identity (
    chunk_id TEXT NOT NULL,
    repo_root TEXT NOT NULL,
    is_tracked INTEGER DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_eri_chunk ON _edges_repo_identity(chunk_id);
CREATE INDEX IF NOT EXISTS idx_eri_root ON _edges_repo_identity(repo_root);

CREATE TABLE IF NOT EXISTS _edges_content_identity (
    chunk_id TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    blob_hash TEXT,
    old_blob_hash TEXT
);
CREATE INDEX IF NOT EXISTS idx_eci_chunk ON _edges_content_identity(chunk_id);
CREATE INDEX IF NOT EXISTS idx_eci_hash ON _edges_content_identity(content_hash);
CREATE INDEX IF NOT EXISTS idx_eci_blob ON _edges_content_identity(blob_hash);

CREATE TABLE IF NOT EXISTS _edges_url_identity (
    chunk_id TEXT NOT NULL,
    url_uuid TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_eui_chunk ON _edges_url_identity(chunk_id);
CREATE INDEX IF NOT EXISTS idx_eui_uuid ON _edges_url_identity(url_uuid);
"""


EMBED_DIM = 128

def _make_embedding(dim=EMBED_DIM):
    """Create a fake float32 embedding BLOB."""
    return struct.pack(f'{dim}f', *([0.1] * dim))


# =============================================================================
# FIXTURES
# =============================================================================

@pytest.fixture
def empty_cell():
    """In-memory chunk-atom cell with schema but no data."""
    conn = sqlite3.connect(':memory:')
    conn.row_factory = sqlite3.Row
    conn.executescript(CHUNK_ATOM_DDL)
    yield conn
    conn.close()


@pytest.fixture
def qmem_cell():
    """In-memory cell populated with document data (small corpus)."""
    conn = sqlite3.connect(':memory:')
    conn.row_factory = sqlite3.Row
    conn.executescript(CHUNK_ATOM_DDL)

    # Populate _meta
    conn.execute("INSERT INTO _meta VALUES ('description', 'Test cell for schema validation. Small doc corpus.')")
    conn.execute("INSERT INTO _meta VALUES ('version', '2.0.0')")
    conn.execute("INSERT INTO _meta VALUES ('schema', 'chunk-atom')")
    # No view config in _meta — views passed as params to regenerate_views()

    # 3 sources, 9 chunks (3 per source)
    sources = [
        ('src-arch', '260201', 'present', 'architecture', 'Architecture Overview', '/context/current/architecture.md'),
        ('src-log1', '260210', 'past', 'changelog', 'SQL-First Refactor', '/context/changes/code/260210.md'),
        ('src-plan', '260211', 'future', 'plan', 'Migration Plan', '/context/intended/proximate/plan.md'),
    ]
    for sid, fdate, temporal, dtype, title, path in sources:
        conn.execute(
            "INSERT INTO _raw_sources (source_id, file_date, temporal, doc_type, title, source_path) VALUES (?,?,?,?,?,?)",
            (sid, fdate, temporal, dtype, title, path)
        )

    chunk_id = 0
    for sid, _, temporal, dtype, _, _ in sources:
        for i in range(3):
            cid = f"{sid}:{i}"
            conn.execute(
                "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?,?,?,?)",
                (cid, f"Content for {sid} section {i}", _make_embedding(), 1707000000 + chunk_id)
            )
            conn.execute(
                "INSERT INTO _edges_source (chunk_id, source_id, source_type, position) VALUES (?,?,?,?)",
                (cid, sid, 'markdown', i)
            )
            conn.execute(
                "INSERT INTO _types_docpac (chunk_id, temporal, doc_type) VALUES (?,?,?)",
                (cid, temporal, dtype)
            )
            chunk_id += 1

    # Graph enrichment for sources
    conn.execute("INSERT INTO _enrich_source_graph VALUES ('src-arch', 0.85, 1, 0, 1)")
    conn.execute("INSERT INTO _enrich_source_graph VALUES ('src-log1', 0.30, 0, 0, 1)")
    conn.execute("INSERT INTO _enrich_source_graph VALUES ('src-plan', 0.45, 0, 1, 2)")

    # Presets
    conn.execute("INSERT INTO _presets (name, description, params, sql) VALUES (?, ?, ?, ?)", (
        'hub-sources', 'Find high-centrality sources', 'min_centrality (required)',
        "-- @name: hub-sources\n-- @params: min_centrality (required)\nSELECT source_id, centrality\nFROM _enrich_source_graph\nWHERE centrality >= :min_centrality\nORDER BY centrality DESC"))
    conn.execute("INSERT INTO _presets (name, description, params, sql) VALUES (?, ?, ?, ?)", (
        'overview', 'Cell overview counts and sources', '',
        "-- @name: overview\n-- @multi: true\n\n-- @query: counts\nSELECT COUNT(*) as n FROM _raw_chunks;\n\n-- @query: sources\nSELECT source_id, doc_type FROM _raw_sources ORDER BY file_date DESC;"))
    conn.execute("INSERT INTO _presets (name, description, params, sql) VALUES (?, ?, ?, ?)", (
        'all-chunks', 'All chunks ordered by time', '',
        "SELECT id, content, timestamp FROM _raw_chunks ORDER BY timestamp"))

    conn.commit()
    yield conn
    conn.close()


@pytest.fixture
def claude_code_cell():
    """In-memory cell with claude_code-specific module tables (full schema)."""
    conn = sqlite3.connect(':memory:')
    conn.row_factory = sqlite3.Row
    conn.executescript(CHUNK_ATOM_DDL)
    conn.executescript(CLAUDE_CODE_MODULE_DDL)
    conn.executescript(SOMA_MODULE_DDL)

    # Populate _meta with view renames
    meta = [
        ('description', 'Session provenance for Claude Code. Test fixture.'),
        ('version', '2.0.0'),
        ('schema', 'chunk-atom'),
        # No view config in _meta — views passed as params to regenerate_views()
    ]
    conn.executemany("INSERT INTO _meta VALUES (?,?)", meta)

    # 2 sessions, 6 chunks
    for sid in ['session-aaa', 'session-bbb']:
        conn.execute(
            "INSERT INTO _raw_sources (source_id, file_date, temporal, doc_type, title) VALUES (?,?,?,?,?)",
            (sid, '260211', 'past', 'session', f'Test session {sid}')
        )
        for i in range(3):
            cid = f"{sid}:{i}"
            tool = ['Read', 'Edit', 'Bash'][i]
            role = 'assistant'
            conn.execute(
                "INSERT INTO _raw_chunks (id, content, embedding, timestamp) VALUES (?,?,?,?)",
                (cid, f"{tool} operation in {sid}", _make_embedding(), 1707000000 + i)
            )
            conn.execute(
                "INSERT INTO _edges_source (chunk_id, source_id, source_type, position) VALUES (?,?,?,?)",
                (cid, sid, 'claude-code', i)
            )
            conn.execute(
                "INSERT INTO _edges_tool_ops (chunk_id, tool_name, target_file, success) VALUES (?,?,?,?)",
                (cid, tool, f'/path/to/file{i}.py', 1)
            )
            conn.execute(
                "INSERT INTO _types_message (chunk_id, type, role, chunk_number) VALUES (?,?,?,?)",
                (cid, 'tool_call', role, i)
            )

    # SOMA identity (1:N)
    conn.execute("INSERT INTO _edges_file_identity VALUES ('session-aaa:1', 'uuid-file1')")
    conn.execute("INSERT INTO _edges_file_identity VALUES ('session-aaa:1', 'uuid-file2')")  # 1:N
    conn.execute("INSERT INTO _edges_repo_identity VALUES ('session-aaa:1', 'root-abc', 1)")

    # Graph enrichment
    conn.execute("INSERT INTO _enrich_source_graph VALUES ('session-aaa', 0.72, 1, 0, 1)")
    conn.execute("INSERT INTO _enrich_source_graph VALUES ('session-bbb', 0.15, 0, 0, 2)")

    conn.commit()
    yield conn
    conn.close()


@pytest.fixture
def set_setting(tmp_path, monkeypatch):
    """set_setting(name, value, database="*"): a row in a registry of this test's own."""
    import json
    import sqlite3
    from flex import settings

    home = tmp_path / "flex-home"
    monkeypatch.setenv("FLEX_HOME", str(home))

    def write(name, value, database="*"):
        home.mkdir(exist_ok=True)
        with sqlite3.connect(home / "registry.db") as db:
            db.execute("CREATE TABLE IF NOT EXISTS cells (name TEXT PRIMARY KEY, path TEXT, id TEXT, active INTEGER DEFAULT 1)")
            db.execute("INSERT OR IGNORE INTO cells(name) VALUES (?)", (database,)) if database != "*" else None
            settings.ensure(db)
            db.execute("INSERT INTO settings VALUES (?, ?, ?) ON CONFLICT DO UPDATE SET value = excluded.value",
                       (database, name, json.dumps(value)))
        settings._seen.clear()

    return write


@pytest.fixture(autouse=True)
def databases_of_a_test(monkeypatch, tmp_path_factory):
    """A test's databases stand in pytest's own folder, beside the flex home it makes; flex itself takes only its home."""
    from flex import registry
    own, real = tmp_path_factory.getbasetemp().resolve(), registry._is_safe_cell_path
    monkeypatch.setattr(registry, "_is_safe_cell_path", lambda path: real(path) or Path(path).resolve().is_relative_to(own))


class ModelOfTheTests:
    """Stands in for the embedding model: a vector that depends on the text alone, one window a text."""

    def encode(self, sentences, batch_size=32, normalize=True, prefix="", show_progress_bar=False, matryoshka_dim=None,
               return_windows=False, window_tokens=None, between_batches=None, window_range=None):
        import numpy as np
        import zlib
        texts = [sentences] if isinstance(sentences, str) else list(sentences)
        rows = np.empty((len(texts), matryoshka_dim or 768), dtype=np.float32)
        for row, text in zip(rows, texts):
            row[:] = np.random.default_rng(zlib.crc32(text.encode("utf-8", "replace"))).standard_normal(rows.shape[1])
            row /= np.linalg.norm(row)
        if window_range is not None:
            return rows, [1], 1
        return (rows, [row[None] for row in rows]) if return_windows else rows


@pytest.fixture(autouse=True)
def _no_model_of_this_computer(monkeypatch, request, tmp_path_factory):
    """A test asks neither the flex that runs on this computer nor a model of half a gigabyte, unless it says it needs one."""
    monkeypatch.delenv("FLEX_EMBED_SERVICE_ONLY", raising=False)
    if request.node.get_closest_marker("pipeline"):
        return
    from importlib import import_module
    embedder, there = import_module("flex.embedder"), tmp_path_factory.getbasetemp() / "model.onnx"
    there.touch()
    monkeypatch.setattr(embedder, "_NOMIC_FP32_MODEL_PATH", there)
    monkeypatch.setattr(embedder, "_get_nomic_fp32_embedder", ModelOfTheTests)
