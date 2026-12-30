#!/usr/bin/env python3
"""
Flex Worker — session capture and indexing for Claude Code.

Scans ~/.claude/projects/ for JSONL session files, syncs new content
into the claude_code cell, embeds chunks, and runs enrichment.
"""

import glob
import hashlib
import os
import re
import sqlite3
import json
import time
import sys
import struct
from itertools import chain
from pathlib import Path
from datetime import datetime

import uuid as _uuid
from flex.registry import resolve_cell, register_cell, FLEX_HOME
from flex.core import log_op
from flex.views import install_views
from flex.onnx.embed import STORE_DIM, encode
from flex.modules.claude_code.compile.soft_detect import detect_file_ops
from flex.modules.claude_code.compile.scope import excluded_tool as _excluded_tool
from flex.compile.edges_schema import ensure_edges_source, ensure_edges_delegations
from flex.modules.claude_code.compile.session_files import (
    ensure_session_files, is_session_file, scan_session_files, store_beside, store_file)

# Capture parses; the bounded per-tick sweep embeds. Embedding is slow (sequence
# length is the wall, whatever the device or thread count), and the tick loop is
# single: embedding inside capture would hold every later phase behind it (the
# NULL sweep, the corpus reconcile, enrichment) while one large session runs.
# Set FLEX_CAPTURE_INLINE_EMBED=1 to embed during capture.
CAPTURE_INLINE_EMBED = os.environ.get("FLEX_CAPTURE_INLINE_EMBED", "").lower() in ("1", "true", "yes")

# First batch of a deadline-bounded sweep, before throughput has been measured.
# Small on purpose: it is the one batch whose duration the bound cannot predict,
# and a full-size probe overruns the entire budget before learning the rate.
_EMBED_PROBE_BATCH = int(os.environ.get("FLEX_EMBED_PROBE_BATCH", "8"))

# In a timed sweep a text longer than this waits until the shorter ones are done,
# and is then embedded this many windows at a time, each saved as it is made. In
# one piece, a very long text starts again at every turn, and nothing behind it
# is embedded.
LONG_TEXT_CHARS = 16_000
LONG_TEXT_WINDOWS = 4

try:
    from flex.modules.soma.compile import enrich as soma_enrich
    from flex.modules.soma.compile import insert_edges as soma_insert_edges
    from flex.modules.soma.compile import ensure_tables as soma_ensure_tables
except ImportError:
    soma_enrich = None
    soma_insert_edges = None
    soma_ensure_tables = None

CLAUDE_PROJECTS = Path.home() / ".claude/projects"


def other_claude_homes() -> list[Path]:
    """Claude homes beside ~/.claude, such as a second account's (CLAUDE_CONFIG_DIR):
    the setting claude_homes. Read by the periodic pass; events come from ~/.claude only."""
    from flex import settings
    return [Path(h) for p in settings.get("claude_homes", "claude_code") for h in sorted(glob.glob(os.path.expanduser(str(p))))]


def _project_roots() -> list[Path]:
    """Every projects folder once: an account's may be a link to ~/.claude's."""
    others = (h / "projects" for h in other_claude_homes())
    return [CLAUDE_PROJECTS, *(p for p in others if p.is_dir() and not p.is_symlink())]


# Warmup threshold — imported at module level for fast per-session checks
try:
    from flex.modules.claude_code.manage.noise import WARMUP_MESSAGE_THRESHOLD
except ImportError:
    WARMUP_MESSAGE_THRESHOLD = 5


def _update_warmup(conn: sqlite3.Connection, session_id: str):
    """Reactive warmup classification for a single session.

    Called after every sync_session_messages(). If the session has grown
    past the warmup threshold, remove it from the warmup table (flip OFF).
    If it's below threshold, mark it as warmup (flip ON).
    """
    row = conn.execute(
        "SELECT message_count FROM _raw_sources WHERE source_id = ?",
        (session_id,)
    ).fetchone()
    if row is None:
        return
    is_warmup = 1 if row[0] < WARMUP_MESSAGE_THRESHOLD else 0
    conn.execute("""
        INSERT INTO _types_source_warmup (source_id, is_warmup_only)
        VALUES (?, ?)
        ON CONFLICT(source_id) DO UPDATE SET is_warmup_only = excluded.is_warmup_only
    """, (session_id, is_warmup))


# Views over Claude Code's own records (_raw_entries). Kept apart from stock/views,
# which the pi and codex cells inherit (views_from) and which
# have no _raw_entries; installed only here, on claude_code.
_NATIVE_VIEW_DIR = Path(__file__).parent.parent / 'stock' / 'native-views'

# Session index cache: {project_dir_str: {session_id: {"summary": ..., "firstPrompt": ...}}}
_index_cache: dict[str, dict] = {}


def _load_session_index(project_dir: Path) -> dict:
    """Load sessions-index.json from a Claude project directory. Cached."""
    key = str(project_dir)
    if key in _index_cache:
        return _index_cache[key]

    index_path = project_dir / "sessions-index.json"
    result = {}
    try:
        with open(index_path, 'r') as f:
            data = json.load(f)
        for entry in data.get('entries', []):
            sid = entry.get('sessionId')
            if sid:
                result[sid] = {
                    'summary': entry.get('summary'),
                    'firstPrompt': entry.get('firstPrompt'),
                }
    except Exception:
        pass

    _index_cache[key] = result
    return result

# Tool input key → target_file extraction
_TARGET_FILE_KEYS = {
    'Read': 'file_path', 'Write': 'file_path', 'Edit': 'file_path',
    'MultiEdit': 'file_path', 'NotebookEdit': 'notebook_path',
    'Grep': 'path', 'Glob': 'path',
}
# Input keys that carry a path, tried in order for any tool not named above
# (MCP file tools, LS, future tools). The call's own key names decide, not a
# fixed list of tools.
_PATH_INPUT_KEYS = ('file_path', 'notebook_path', 'path', 'filepath', 'file')


def _input_strings(value) -> list[str]:
    """Every non-empty string inside a tool input, in order."""
    found: list[str] = []
    if isinstance(value, str):
        if value:
            found.append(value)
    elif isinstance(value, dict):
        for item in value.values():
            found.extend(_input_strings(item))
    elif isinstance(value, (list, tuple)):
        for item in value:
            found.extend(_input_strings(item))
    return found


def _tool_target_file(tool_name: str, tool_input) -> str | None:
    """The file a tool call touches, from the call's own input."""
    if not isinstance(tool_input, dict):
        return None
    key = _TARGET_FILE_KEYS.get(tool_name)
    if key and tool_input.get(key):
        return tool_input.get(key)
    for candidate in _PATH_INPUT_KEYS:
        value = tool_input.get(candidate)
        if isinstance(value, str) and value:
            return value
    return None

# Tools that launch a subagent. Claude Code renamed Task to Agent; both carry
# the same input and the same agentId result.
_DELEGATING_TOOLS = ('Task', 'Agent')
# Tools whose content identity is the file on disk once they have run.
_FILE_TOOLS = ('Write', 'Edit', 'MultiEdit', 'Read')

# Global embedder — stays warm
_embedder = None


def serialize_f32(vector) -> bytes:
    return struct.pack(f'{len(vector)}f', *vector)


def _peek_vector_contract(conn: sqlite3.Connection):
    """The tag ``ensure_initial_vector_contract`` would yield, without writing.

    The encode below can sit in an HTTP call for up to its 120 s timeout. The
    real ensure may write ``_meta``, so it runs right before the UPDATE/INSERT
    that needs it (see ``_batch_embed_chunks``), never across the call.
    """
    from flex.compile.embed import _cell_tag, _has_table

    tag = _cell_tag(conn)
    if tag is not None:
        return tag
    tables = [t for t in ("_raw_chunks", "_raw_sources") if _has_table(conn, t)]
    if not tables:
        return None
    for table in tables:
        if conn.execute(
            f"SELECT EXISTS(SELECT 1 FROM {table} WHERE embedding IS NOT NULL)"
        ).fetchone()[0]:
            return None
    return "nomic-v1.5-fp32"


def _encode_for_cell(conn: sqlite3.Connection, texts, return_windows: bool = False):
    """Embed documents in the vector space declared by this cell's tag.

    Coding-agent ingestion predates the shared tag-aware pipeline and used the
    bundled MiniLM singleton directly. Once a cell is converted to Nomic that
    silently creates a mixed-width cell on every subsequent watch tick. Keep
    the legacy fast path for untagged/MiniLM cells, but resolve every explicit
    Nomic tag through the same fail-closed ingest resolver as ``embed_new``.

    This only reads the tag. Callers stamp the contract with
    ``ensure_initial_vector_contract`` immediately before they write vectors.
    """
    tag = _peek_vector_contract(conn)
    from flex.semantic_client import service_only_enabled
    if service_only_enabled():
        # The installed HTTP service is the single fp32 model owner.  Capture
        # remains structurally complete if it is unavailable; the durable NULL
        # backlog is retried on a later semantic sweep.
        from flex.semantic_client import encode_via_service

        from flex.limits import cell_window_tokens
        _kw = dict(
            model=tag or "minilm",
            mode="document",
            dim=768 if tag in {"nomic-v1.5", "nomic-v1.5-fp32"} else STORE_DIM,
        )
        _window = cell_window_tokens(conn)  # the cell's own declaration
        from flex.compile.embed import _cell_tag as _stamped_tag
        if _window is None and tag is not None and _stamped_tag(conn) is None:
            # A fresh cell is about to be stamped with the process default;
            # embed under that same value.  An existing cell without a
            # declaration keeps the behaviour it has.
            from flex import limits as _lim
            _window = _lim.declared("FLEX_EMBED_WINDOW_TOKENS")
        if _window:
            _kw["window_tokens"] = _window
        if not return_windows:
            return encode_via_service(texts, **_kw)
        from flex.compile.windows import embed_with_windows
        return embed_with_windows(
            lambda t, **k: encode_via_service(t, **_kw, **k), texts)

    from flex.compile.windows import embed_with_windows

    def _done(embedder_fn, **kw):
        if return_windows:
            return embed_with_windows(embedder_fn, texts, **kw)
        return embedder_fn(texts, **kw)

    if tag in (None, 'minilm'):
        return _done(encode)

    # Explicit compiler/maintenance calls retain the historical in-process
    # path.  This is not a daemon fallback: service-only mode never reaches it.
    from flex.compile.embed import _cell_tag, _resolve_ingest_target

    if tag != _cell_tag(conn):
        # Fresh cell: the resolver reads the stamped tag. No HTTP call is held
        # open on this in-process path, so stamping here is safe.
        from flex.compile.embed import ensure_initial_vector_contract
        ensure_initial_vector_contract(conn)
    embed_doc = _resolve_ingest_target(conn)[0]
    return _done(embed_doc, batch_size=64)


# JSONL path cache — one rglob populates, subsequent lookups are O(1).
# Invalidated by find_jsonl(session_id, bust_cache=True) or after 60s.
_jsonl_cache: dict[str, Path] = {}
_jsonl_cache_ts: float = 0


def find_jsonl(session_id: str, bust_cache: bool = False) -> Path | None:
    """Resolve session_id to its JSONL path. O(1) after first call."""
    global _jsonl_cache, _jsonl_cache_ts
    if not _jsonl_cache or bust_cache or (time.time() - _jsonl_cache_ts > 60):
        _jsonl_cache = {j.stem: j for j in CLAUDE_PROJECTS.rglob("*.jsonl")}
        _jsonl_cache_ts = time.time()
    return _jsonl_cache.get(session_id)


try:
    from flex.modules.soma.lib.git import git_root_from_path as _git_root_from_path
    from flex.modules.soma.lib.git import project_from_git_root as _project_from_git_root
except ImportError:
    import subprocess as _subprocess
    from pathlib import Path as _Path
    _GENERIC_DIR_NAMES = {'main', 'master', 'dev', 'staging', 'prod', 'context', 'sandbox'}

    def _git_root_from_path(path: str) -> str | None:
        p = _Path(path)
        check = p if p.is_dir() else p.parent
        if not check.exists():
            return None
        try:
            r = _subprocess.run(
                ["git", "-C", str(check), "rev-parse", "--show-toplevel"],
                capture_output=True, text=True, timeout=3
            )
            return r.stdout.strip() or None if r.returncode == 0 else None
        except Exception:
            return None

    def _project_from_git_root(git_root: str) -> str:
        p = _Path(git_root)
        parts = p.parts
        if 'worktrees' in parts:
            idx = parts.index('worktrees')
            if idx > 0:
                return parts[idx - 1]
        if p.name in _GENERIC_DIR_NAMES and p.parent.name:
            return p.parent.name
        return p.name


def _git_root(cwd: str) -> str | None:
    """Return git show-toplevel for cwd, or None if not a git repo."""
    if not cwd:
        return None
    return _git_root_from_path(cwd)


def ensure_source_exists(conn: sqlite3.Connection, session_id: str, cwd: str = None, title: str = None):
    """Ensure a source (session) exists in _raw_sources."""
    cur = conn.cursor()
    cur.execute("SELECT source_id FROM _raw_sources WHERE source_id = ?", (session_id,))
    if cur.fetchone():
        # If title provided and row exists, update if title is still NULL or bad
        if title:
            cur.execute("""
                UPDATE _raw_sources SET title = ?
                WHERE source_id = ? AND (title IS NULL OR title LIKE 'Read %' OR title LIKE 'Warmup%')
            """, (title, session_id))
        if cwd:
            cur.execute("""
                UPDATE _raw_sources
                SET primary_cwd = ?
                WHERE source_id = ?
                  AND (primary_cwd IS NULL OR primary_cwd = '')
            """, (cwd, session_id))
        from flex.modules.claude_code.source_visibility import refresh_source_visibility_for_source
        refresh_source_visibility_for_source(conn, session_id)
        return

    git_root = _git_root(cwd)
    project = _project_from_git_root(git_root or cwd) if (git_root or cwd) else None

    cur.execute("""
        INSERT INTO _raw_sources
        (source_id, source, project, git_root, start_time, primary_cwd, message_count, episode_count, title)
        VALUES (?, ?, ?, ?, NULL, ?, 0, 0, ?)
    """, (session_id, f"claude_code:{session_id}", project, git_root, cwd, title))
    from flex.modules.claude_code.source_visibility import refresh_source_visibility_for_source
    refresh_source_visibility_for_source(conn, session_id)


def update_source_stats(conn: sqlite3.Connection, session_id: str, chunk: dict):
    """Increment message_count and update start_time/end_time on source."""
    cur = conn.cursor()
    ts = chunk['timestamp']

    if ts is None:
        # No timestamp from the source: count the message, leave the span alone.
        cur.execute("UPDATE _raw_sources SET message_count = message_count + 1 "
                    "WHERE source_id = ?", (session_id,))
    else:
        cur.execute("""
            UPDATE _raw_sources
            SET message_count = message_count + 1,
                start_time = CASE
                    WHEN start_time IS NULL THEN ?
                    WHEN ? < start_time THEN ?
                    ELSE start_time
                END,
                end_time = ?,
                duration_minutes = CASE
                    WHEN start_time IS NOT NULL AND ? > start_time
                    THEN (? - start_time) / 60
                    ELSE duration_minutes
                END
            WHERE source_id = ?
        """, (ts, ts, ts, ts, ts, ts, session_id))

    # Set title from first user prompt (only if title is still NULL)
    if chunk.get('type') == 'user_prompt':
        content = chunk.get('content', '')
        if content:
            # Strip XML tags (system-reminder, local-command-caveat, command-name/message)
            clean = re.sub(r'<[^>]+>.*?</[^>]+>', '', content, flags=re.DOTALL).strip()
            if clean:
                cur.execute("""
                    UPDATE _raw_sources
                    SET title = ?
                    WHERE source_id = ? AND title IS NULL
                """, (clean, session_id))


def _ensure_core_tables(conn: sqlite3.Connection):
    """Create all chunk-atom tables for a fresh cell. Idempotent."""
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS _raw_chunks (
            id TEXT PRIMARY KEY,
            content TEXT,
            embedding BLOB,
            timestamp INTEGER
        );

        CREATE TABLE IF NOT EXISTS _raw_sources (
            source_id TEXT PRIMARY KEY,
            project TEXT,
            title TEXT,
            summary TEXT,
            source TEXT,
            file_date TEXT,
            start_time INTEGER,
            end_time INTEGER,
            duration_minutes INTEGER,
            message_count INTEGER,
            episode_count INTEGER,
            primary_cwd TEXT,
            model TEXT,
            embedding BLOB,
            git_root TEXT,
            fork_count INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS _edges_tool_ops (
            chunk_id TEXT PRIMARY KEY,
            tool_name TEXT,
            target_file TEXT,
            success INTEGER,
            cwd TEXT,
            git_branch TEXT
        );

        CREATE TABLE IF NOT EXISTS _types_message (
            chunk_id TEXT PRIMARY KEY,
            type TEXT,
            role TEXT,
            chunk_number INTEGER,
            parent_uuid TEXT,
            is_sidechain INTEGER,
            entry_uuid TEXT,
            branch_id INTEGER DEFAULT 0,
            origin TEXT,    -- who a user line is from, and the agent that
            sender TEXT     -- signed it: manage/speaker.py
        );
        -- A filter on the type of a message seeks here and does not scan the
        -- table. It pays off only when the query reads this base table directly,
        -- not via the chunks view (which CASE-computes type and can't use it).
        CREATE INDEX IF NOT EXISTS idx_types_message_type ON _types_message(type);

        -- Every "recent activity" query (the digest preset, freshness checks) filters
        -- _raw_chunks.timestamp through the messages/chunks views, which start FROM
        -- _raw_chunks with nothing to prune on. Without this each one scans the table.
        CREATE INDEX IF NOT EXISTS idx_raw_chunks_timestamp ON _raw_chunks(timestamp);

        -- 1:1 rollup of _edges_file_identity (1:many) + _edges_delegations,
        -- keyed by chunk_id. The chunks/messages views PK-probe this instead
        -- of inlining aggregate GROUP BY subqueries (which SQLite MATERIALIZEs
        -- in full before applying any predicate — see chunk_rollup.py).
        -- Kept fresh at ingest by _upsert_chunk_rollup(); rebuilt from scratch
        -- each enrichment cycle by rebuild_chunk_rollup(). 6-column shape
        -- created directly (not the legacy 4-column one) so a brand-new
        -- cell never needs the ALTER-TABLE migration in
        -- views.py::_ensure_chunk_rollup_fresh — that migration path exists
        -- only for cells that predate the type/ext columns.
        CREATE TABLE IF NOT EXISTS _enrich_chunk_rollup (
            chunk_id TEXT PRIMARY KEY,
            file_uuids TEXT,
            child_session_id TEXT,
            agent_type TEXT,
            type TEXT,
            ext TEXT
        );

        CREATE TABLE IF NOT EXISTS _edges_soft_ops (
            id INTEGER PRIMARY KEY,
            chunk_id TEXT,
            file_path TEXT,
            file_uuid TEXT,
            inferred_op TEXT,
            confidence TEXT
        );

        CREATE TABLE IF NOT EXISTS _file_body_index (
            target_file TEXT PRIMARY KEY,
            content_hash TEXT NOT NULL,
            parent_chunk_id TEXT NOT NULL,
            chunk_count INTEGER,
            updated_at INTEGER
        );

        CREATE TABLE IF NOT EXISTS _types_file_body (
            chunk_id TEXT PRIMARY KEY,
            target_file TEXT NOT NULL,
            title TEXT,
            position INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_tfb_file ON _types_file_body(target_file);

        CREATE TABLE IF NOT EXISTS _meta (
            key TEXT PRIMARY KEY,
            value TEXT
        );

        CREATE TABLE IF NOT EXISTS _presets (
            name TEXT PRIMARY KEY,
            description TEXT,
            params TEXT DEFAULT '',
            sql TEXT
        );

        CREATE TABLE IF NOT EXISTS _vector_generations (
            relation TEXT PRIMARY KEY,
            generation INTEGER NOT NULL DEFAULT 0,
            updated_at INTEGER NOT NULL DEFAULT (strftime('%s','now'))
        );

        CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
            content,
            content='_raw_chunks',
            content_rowid='rowid'
        );
    """)
    # Session listing filters and orders _raw_sources by start or end time.
    # The table holds one row per session, so these build in about a second on a
    # live cell.
    conn.execute("CREATE INDEX IF NOT EXISTS idx_raw_sources_start_time ON _raw_sources(start_time)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_raw_sources_end_time ON _raw_sources(end_time)")
    # A time window read from the index alone, without the wide rows. On a live
    # cell it reads every chunk and holds the write lock for minutes, so it is
    # created here only while _raw_chunks is empty; a populated cell gets it by
    # hand in a quiet hour.
    if conn.execute("SELECT NOT EXISTS (SELECT 1 FROM _raw_chunks)").fetchone()[0]:
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_raw_chunks_timestamp_id ON _raw_chunks(timestamp, id)"
        )
    ensure_edges_source(conn, 'claude-code')
    ensure_edges_delegations(conn)
    # FTS triggers — can't use IF NOT EXISTS, so check first
    has_trigger = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='raw_chunks_ai'"
    ).fetchone()
    if not has_trigger:
        conn.executescript("""
            CREATE TRIGGER raw_chunks_ai AFTER INSERT ON _raw_chunks BEGIN
                INSERT INTO chunks_fts(rowid, content) VALUES (new.rowid, new.content);
            END;
            CREATE TRIGGER raw_chunks_ad AFTER DELETE ON _raw_chunks BEGIN
                INSERT INTO chunks_fts(chunks_fts, rowid, content) VALUES('delete', old.rowid, old.content);
            END;
            CREATE TRIGGER raw_chunks_au AFTER UPDATE OF content ON _raw_chunks BEGIN
                INSERT INTO chunks_fts(chunks_fts, rowid, content) VALUES('delete', old.rowid, old.content);
                INSERT INTO chunks_fts(rowid, content) VALUES (new.rowid, new.content);
            END;
        """)

    # Scope the FTS update trigger to `content` (a migration: the block above is
    # guarded on trigger existence, so a DDL edit alone does not reach a database
    # that has the trigger). Unscoped, it fires on ANY column update, so the embed
    # sweep's `UPDATE _raw_chunks SET embedding=?` re-tokenizes the full chunk
    # into FTS: 1 FTS write per chunk becomes 3 (insert, then delete+reinsert).
    # FTS indexes content; an embedding write is not a content change.
    au_sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='raw_chunks_au'"
    ).fetchone()
    if au_sql and au_sql[0] and "UPDATE OF content" not in au_sql[0]:
        conn.executescript("""
            DROP TRIGGER IF EXISTS raw_chunks_au;
            CREATE TRIGGER raw_chunks_au AFTER UPDATE OF content ON _raw_chunks BEGIN
                INSERT INTO chunks_fts(chunks_fts, rowid, content) VALUES('delete', old.rowid, old.content);
                INSERT INTO chunks_fts(rowid, content) VALUES (new.rowid, new.content);
            END;
        """)

    # Bring _enrich_chunk_rollup to the current schema (6 columns, type
    # index, default-row trigger) unconditionally here — the one choke
    # point every ingest path runs through before touching _raw_chunks.
    from flex.modules.claude_code.manage.chunk_rollup import ensure_rollup_schema
    ensure_rollup_schema(conn)
    from flex.modules.claude_code.manage.observations import ensure_observation_schema
    ensure_observation_schema(conn)
    from flex.modules.claude_code.source_visibility import ensure_source_visibility_schema
    ensure_source_visibility_schema(conn)
    from flex.retrieve.vector_generation import ensure_vector_generations
    ensure_vector_generations(conn)
    conn.commit()


def _ensure_content_tables(conn: sqlite3.Connection):
    """Create content store tables if they don't exist."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _raw_content (
            hash TEXT PRIMARY KEY,
            content TEXT NOT NULL,
            tool_name TEXT,
            byte_length INTEGER,
            first_seen INTEGER
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _edges_raw_content (
            chunk_id TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            ordinal INTEGER,
            role TEXT,
            PRIMARY KEY (chunk_id, content_hash)
        )
    """)
    # Older cells predate ordinal/role — add them in place so one writer serves both.
    _erc_cols = {r[1] for r in conn.execute("PRAGMA table_info(_edges_raw_content)")}
    for _col, _decl in (("ordinal", "INTEGER"), ("role", "TEXT")):
        if _col not in _erc_cols:
            conn.execute(f"ALTER TABLE _edges_raw_content ADD COLUMN {_col} {_decl}")
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_edges_raw_content_hash
        ON _edges_raw_content(content_hash)
    """)
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_erc_chunk_role
        ON _edges_raw_content(chunk_id, role, ordinal)
    """)
    conn.execute("""
        CREATE VIRTUAL TABLE IF NOT EXISTS content_fts USING fts5(
            content,
            content='_raw_content',
            content_rowid='rowid'
        )
    """)
    has_trigger = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='raw_content_ai'"
    ).fetchone()
    if not has_trigger:
        conn.executescript("""
            CREATE TRIGGER raw_content_ai AFTER INSERT ON _raw_content BEGIN
                INSERT INTO content_fts(rowid, content) VALUES (new.rowid, new.content);
            END;
            CREATE TRIGGER raw_content_ad AFTER DELETE ON _raw_content BEGIN
                INSERT INTO content_fts(content_fts, rowid, content) VALUES('delete', old.rowid, old.content);
            END;
            CREATE TRIGGER raw_content_au AFTER UPDATE ON _raw_content BEGIN
                INSERT INTO content_fts(content_fts, rowid, content) VALUES('delete', old.rowid, old.content);
                INSERT INTO content_fts(rowid, content) VALUES (new.rowid, new.content);
            END;
        """)
        # Backfill existing rows into FTS index
        rc_count = conn.execute("SELECT COUNT(*) FROM _raw_content").fetchone()[0]
        if rc_count > 0:
            conn.execute("INSERT INTO content_fts(content_fts) VALUES('rebuild')")


def _store_content_raw(conn: sqlite3.Connection, chunk_id: str, raw,
                       tool_name: str, ts: int, role: str | None = None):
    """Store raw content — no size cap. SHA-256 dedup.

    ``raw`` is text or the exact bytes of the source. The hash is always over
    the true bytes. Text that is valid UTF-8 is stored as text; bytes that are
    not (a file backup in another encoding, a lone surrogate) are stored as
    they are, as a BLOB, never replaced with U+FFFD.
    """
    if isinstance(raw, (bytes, bytearray, memoryview)):
        data = bytes(raw)
    else:
        try:
            data = raw.encode('utf-8')
        except UnicodeEncodeError:
            try:
                data = raw.encode('utf-8', errors='surrogateescape')
            except UnicodeEncodeError:
                data = raw.encode('utf-8', errors='surrogatepass')
    h = hashlib.sha256(data).hexdigest()
    try:
        value = data.decode('utf-8')
    except UnicodeDecodeError:
        value = data
    conn.execute(
        "INSERT OR IGNORE INTO _raw_content "
        "(hash, content, tool_name, byte_length, first_seen) VALUES (?,?,?,?,?)",
        (h, value, tool_name, len(data), ts)
    )
    # ordinal = capture order within the chunk; role labels what the body IS.
    # One chunk may carry several bodies: call args, the payload, then exit status.
    # The caller says so where it knows: thinking can stand before the call args.
    ordinal = conn.execute(
        "SELECT COUNT(*) FROM _edges_raw_content WHERE chunk_id = ?", (chunk_id,)
    ).fetchone()[0]
    if role:
        pass
    elif tool_name in ('_file_backup', '_file_snapshot'):
        role = 'backup'
    elif tool_name and tool_name.endswith('_end'):
        role = 'status'
    elif ordinal == 0 and data.lstrip()[:1] == b'{':
        role = 'input'
    else:
        role = 'output'
    conn.execute(
        "INSERT OR IGNORE INTO _edges_raw_content (chunk_id, content_hash, ordinal, role) "
        "VALUES (?,?,?,?)",
        (chunk_id, h, ordinal, role)
    )


def ensure_ingest_debt(conn: sqlite3.Connection) -> None:
    """The table where a failed load step is recorded instead of only printed."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _ingest_debt (
            source_id TEXT,
            stage TEXT NOT NULL,
            ref TEXT,
            detail TEXT,
            noted_at INTEGER
        )
    """)


def record_ingest_debt(conn: sqlite3.Connection, source_id, stage: str,
                       ref, exc) -> None:
    """Note a step that failed while loading, so the loss is visible in SQL.

    Printing alone left the failure invisible once the receipt advanced. This
    never raises: a debt row must not turn one failure into two.
    """
    record_ingest_debt_reason(conn, source_id, stage, ref,
                              f"{type(exc).__name__}: {exc}")


def record_ingest_debt_reason(conn: sqlite3.Connection, source_id, stage: str,
                              ref, reason: str) -> None:
    """Note a step that was declined by a declared limit, with its reason."""
    try:
        ensure_ingest_debt(conn)
        conn.execute(
            "INSERT INTO _ingest_debt (source_id, stage, ref, detail, noted_at) "
            "VALUES (?,?,?,?,?)",
            (source_id, stage, None if ref is None else str(ref),
             reason, int(time.time())),
        )
    except Exception as debt_error:
        print(f"[worker] could not record ingest debt ({stage}): {debt_error}",
              file=sys.stderr)


def _ingest_file_body(conn: sqlite3.Connection, parent_chunk_id: str,
                      target_file: str, content: str, session_id: str,
                      ts: int) -> int:
    """Chunk file body content from a Write tool and insert as sub-chunks.

    Sub-chunks get IDs like {parent_chunk_id}:fb:{position} and are inserted
    into _raw_chunks with embedding=NULL (picked up by _batch_embed_chunks).
    Content-hash dedup: the same content seen twice in a row adds nothing;
    changed content adds a new version and keeps the earlier ones.

    Returns number of sub-chunks inserted.
    """
    from flex.compile.chunkers import chunk_file_body, max_body_size

    ceiling = max_body_size()
    if not content:
        return 0
    if ceiling is not None and len(content) > ceiling:
        # A declared ceiling skips the body, and the skip is recorded: the
        # file is named in _ingest_debt with its size and the limit.
        record_ingest_debt_reason(
            conn, session_id, 'file_body_skipped', parent_chunk_id,
            f"body_over_declared_limit: {target_file} is {len(content)} "
            f"chars, FLEX_FILE_BODY_MAX_CHARS={ceiling}")
        return 0

    # Content-hash dedup — truncated SHA-256
    content_hash = hashlib.sha256(content.encode('utf-8')).hexdigest()[:16]
    existing = conn.execute(
        "SELECT content_hash, parent_chunk_id FROM _file_body_index WHERE target_file = ?",
        (target_file,)).fetchone()

    if existing and existing[0] == content_hash:
        return 0  # identical content, skip

    # Earlier versions of the file keep their sub-chunks: each lives under the
    # tool call that carried it, so every version stays indexed. Only the
    # per-file index below points at the latest.

    # Chunk by language
    chunks = chunk_file_body(content, target_file)

    # Insert sub-chunks
    inserted = 0
    for chunk in chunks:
        fb_id = f"{parent_chunk_id}:fb:{chunk['position']}"
        conn.execute(
            "INSERT OR IGNORE INTO _raw_chunks (id, content, embedding, timestamp) "
            "VALUES (?,?,NULL,?)",
            (fb_id, chunk['content'], ts))
        conn.execute(
            "INSERT OR IGNORE INTO _edges_source "
            "(chunk_id, source_id, source_type, position) VALUES (?,?,'file-body',?)",
            (fb_id, session_id, chunk['position']))
        conn.execute(
            "INSERT OR IGNORE INTO _types_file_body "
            "(chunk_id, target_file, title, position) VALUES (?,?,?,?)",
            (fb_id, target_file, chunk['title'], chunk['position']))
        # These :fb: sub-chunks bypass insert_chunk_atom (they're inserted
        # directly above), so nothing else upserts their rollup row —
        # without this, the view's LEFT JOIN would silently return NULL
        # for their type instead of 'file' until the next enrichment cycle.
        _upsert_chunk_rollup(conn, fb_id)
        inserted += 1

    # Update index
    conn.execute(
        "INSERT OR REPLACE INTO _file_body_index "
        "(target_file, content_hash, parent_chunk_id, chunk_count, updated_at) "
        "VALUES (?,?,?,?,?)",
        (target_file, content_hash, parent_chunk_id, inserted, ts))

    return inserted


_LINE_NUM_RE = re.compile(r'^\s*\d+\t', re.MULTILINE)


def _strip_line_numbers(text: str) -> str:
    """Strip cat -n line number prefixes from Read tool output.

    Read results arrive as '    1\\tcontent\\n    2\\tcontent\\n...'.
    Returns clean source code for the AST/tree-sitter chunker.
    """
    if not text or '\t' not in text[:50]:
        return text
    return _LINE_NUM_RE.sub('', text)


def _normalize_tool_result(content) -> str | None:
    """Normalize tool_result content to string."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, dict) and item.get('type') == 'text':
                parts.append(item.get('text', ''))
            elif isinstance(item, str):
                parts.append(item)
        return '\n'.join(parts) if parts else None
    return None


def _result_as_sent(content) -> str:
    """What a call returned, whole. A part that is not text stands as its JSON, a picture without its data,
    which the line itself holds. A result without anything in it is empty, and not missing."""
    if not isinstance(content, list):
        return content if isinstance(content, str) else ''
    parts = []
    for item in content:
        if isinstance(item, dict) and item.get('type') == 'text':
            parts.append(item.get('text') or '')
        elif isinstance(item, str):
            parts.append(item)
        elif isinstance(item, dict):
            source = item.get('source')
            if isinstance(source, dict) and source.get('type') == 'base64' and 'data' in source:
                item = {**item, 'source': {k: v for k, v in source.items() if k != 'data'}}
            parts.append(json.dumps(item, ensure_ascii=False))
    return '\n'.join(parts)


def _is_missing_table_error(exc: sqlite3.OperationalError, table: str) -> bool:
    """True only for 'no such table: <table>' — never locks, IO errors, etc."""
    return str(exc).strip() == f"no such table: {table}"


def _upsert_chunk_rollup(conn: sqlite3.Connection, chunk_id: str):
    """Keep _enrich_chunk_rollup fresh for one chunk at ingest time.

    Re-derives the rollup row from _edges_file_identity / _edges_delegations
    for this chunk_id — called right after either edge table is written for
    the chunk, so a chunk ingested now has correct file_uuids/child_session_id
    immediately, not after the next 30-minute enrichment cycle. Also
    (re)computes type/ext — every chunk gets a row now, since type/ext must
    be a real materialized value (indexable) for every chunk, not just
    edge-bearing ones.

    Missing-table errors (transitional cell states — SOMA disabled, or a
    cell that predates this rollup table) are expected and silently
    skipped. Anything else (lock timeout, IO error, corruption) is logged,
    not swallowed — a chunk silently missing its identity with zero trace
    is exactly the failure mode this function exists to prevent elsewhere.
    """
    file_uuids = None
    try:
        fi_count = conn.execute(
            "SELECT COUNT(*) FROM _edges_file_identity WHERE chunk_id = ?", (chunk_id,)
        ).fetchone()[0]
        if fi_count:
            file_uuids = conn.execute(
                "SELECT json_group_array(file_uuid) FROM _edges_file_identity WHERE chunk_id = ?",
                (chunk_id,)
            ).fetchone()[0]
    except sqlite3.OperationalError as e:
        if not _is_missing_table_error(e, '_edges_file_identity'):
            print(f"[worker] Chunk rollup file_uuids read error for {chunk_id}: {e}", file=sys.stderr)
        file_uuids = None

    try:
        deleg = conn.execute(
            "SELECT child_session_id, agent_type FROM _edges_delegations WHERE chunk_id = ? LIMIT 1",
            (chunk_id,)
        ).fetchone()
        child_session_id, agent_type = (deleg[0], deleg[1]) if deleg else (None, None)
    except sqlite3.OperationalError as e:
        if not _is_missing_table_error(e, '_edges_delegations'):
            print(f"[worker] Chunk rollup delegation read error for {chunk_id}: {e}", file=sys.stderr)
        child_session_id, agent_type = None, None

    # type/ext must be computed for EVERY chunk (the index over `type` is
    # only useful if 'chunk' is a real materialized value, not something
    # left NULL until the next enrichment cycle) — so, unlike file_uuids/
    # child_session_id/agent_type above, there is no early return here.
    # Same CASE logic as chunk_rollup.rebuild_chunk_rollup / the old
    # inline view expressions, single-row form.
    chunk_type, ext = 'chunk', None
    try:
        row = conn.execute("""
            SELECT
                CASE
                    WHEN fb.chunk_id IS NOT NULL THEN 'file'
                    WHEN tp.type IS NOT NULL THEN tp.type
                    ELSE 'chunk'
                END AS type,
                CASE
                    WHEN COALESCE(fb.target_file, t.target_file) LIKE '%.%'
                    THEN LOWER(SUBSTR(COALESCE(fb.target_file, t.target_file),
                        LENGTH(RTRIM(COALESCE(fb.target_file, t.target_file),
                        REPLACE(REPLACE(COALESCE(fb.target_file, t.target_file), '/', ''), '.', ''))) + 1))
                    ELSE ''
                END AS ext
            FROM (SELECT ? AS id) r
            LEFT JOIN _edges_tool_ops t ON r.id = t.chunk_id
            LEFT JOIN _types_message tp ON r.id = tp.chunk_id
            LEFT JOIN _types_file_body fb ON r.id = fb.chunk_id
        """, (chunk_id,)).fetchone()
        if row:
            chunk_type, ext = row[0], row[1]
    except sqlite3.OperationalError as e:
        if not _is_missing_table_error(e, '_types_message') and \
           not _is_missing_table_error(e, '_types_file_body') and \
           not _is_missing_table_error(e, '_edges_tool_ops'):
            print(f"[worker] Chunk rollup type/ext read error for {chunk_id}: {e}", file=sys.stderr)
        chunk_type, ext = 'chunk', None

    try:
        conn.execute("""
            INSERT INTO _enrich_chunk_rollup
                (chunk_id, file_uuids, child_session_id, agent_type, type, ext)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(chunk_id) DO UPDATE SET
                file_uuids = excluded.file_uuids,
                child_session_id = excluded.child_session_id,
                agent_type = excluded.agent_type,
                type = excluded.type,
                ext = excluded.ext
        """, (chunk_id, file_uuids, child_session_id, agent_type, chunk_type, ext))
    except sqlite3.OperationalError as e:
        if not _is_missing_table_error(e, '_enrich_chunk_rollup'):
            print(f"[worker] Chunk rollup write error for {chunk_id}: {e}", file=sys.stderr)
        # else: cell predates this table and _ensure_core_tables hasn't run
        # yet — next enrichment cycle's rebuild_chunk_rollup() picks it up.


def insert_chunk_atom(
    conn: sqlite3.Connection, chunk: dict, *, enrich_identity: bool = True,
) -> bool:
    """Insert a chunk into all chunk-atom tables; return whether it was new."""
    cur = conn.cursor()
    chunk_id = chunk['id']

    # _raw_chunks
    cur.execute("""
        INSERT OR IGNORE INTO _raw_chunks (id, content, embedding, timestamp)
        VALUES (?, ?, ?, ?)
    """, (chunk_id, chunk['content'], chunk.get('embedding'), chunk['timestamp']))
    inserted_new = cur.rowcount > 0

    # _edges_source
    cur.execute("""
        INSERT OR IGNORE INTO _edges_source (chunk_id, source_id, source_type, position)
        VALUES (?, ?, 'claude-code', ?)
    """, (chunk_id, chunk['doc_id'], chunk['chunk_number']))

    # _types_message
    cur.execute("""
        INSERT OR IGNORE INTO _types_message
        (chunk_id, type, role, chunk_number, parent_uuid, is_sidechain, entry_uuid, branch_id)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (chunk_id, chunk['type'], chunk['role'], chunk['chunk_number'],
          chunk.get('parent_uuid'), chunk.get('is_sidechain'), chunk.get('entry_uuid'),
          chunk.get('branch_id', 0)))

    # _edges_tool_ops (only for tool calls)
    if chunk.get('tool_name'):
        cur.execute("""
            INSERT OR IGNORE INTO _edges_tool_ops (chunk_id, tool_name, target_file, success, cwd, git_branch)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (chunk_id, chunk['tool_name'], chunk.get('target_file'),
              chunk.get('success'), chunk.get('cwd'), chunk.get('git_branch')))

    # SOMA identity edges (file_uuid, repo_root, content_hash, url_uuid)
    if enrich_identity and soma_insert_edges:
        soma_insert_edges(conn, chunk)

    # _edges_delegations (Task spawns)
    if chunk.get('spawned_agent'):
        ensure_source_exists(conn, chunk['spawned_agent'])
        cur.execute("""
            INSERT OR IGNORE INTO _edges_delegations (chunk_id, child_session_id, agent_type, created_at)
            VALUES (?, ?, ?, ?)
        """, (chunk_id, chunk['spawned_agent'], chunk.get('agent_type'), chunk['timestamp']))

    # _enrich_types: reserved for future semantic classification.
    # AI queries role + tool_name directly via curated views.

    # _edges_soft_ops (Bash commands)
    if chunk.get('tool_name') == 'Bash' and chunk.get('content'):
        cmd_text = chunk['content']
        if cmd_text.startswith('Bash '):
            cmd_text = cmd_text[5:]
        soft_ops = detect_file_ops(cmd_text, chunk.get('cwd'))
        for op in soft_ops:
            cur.execute("""
                INSERT OR IGNORE INTO _edges_soft_ops
                (chunk_id, file_path, file_uuid, inferred_op, confidence)
                VALUES (?, ?, NULL, ?, ?)
            """, (chunk_id, op.file_path, op.inferred_op, op.confidence))

    # Keep the chunks/messages view rollup fresh — must run after the SOMA
    # and delegation edge writes above.
    _upsert_chunk_rollup(conn, chunk_id)
    return inserted_new


# The calls a line's results name, read from its own JSON. Text quoted inside a
# message carries escaped quotes and cannot match.
SYNC_SLICE_S = 1.0
# A last line with no newline is still being written. If its file has not
# changed for this long, its writer stopped there and it is kept as it stands.
UNFINISHED_LINE_S = 60
SYNC_SLICE_BYTES = 16 << 20
LOOK_BACK_BYTES = 4 << 20
_UUID_RE = re.compile(r'"uuid":\s*"([^"\\]+)"')
_CALL_NAMED_RE = re.compile(r'"(?:tool_use_id|parentToolUseID)":\s*"([^"\\]+)"')


def _lines_behind(jsonl_path, line: int, byte: int, window: int) -> list:
    """The whole lines in the last `window` bytes before `byte`, where line
    number `line` ends: [(number, bytes)], oldest first."""
    start = max(0, byte - window)
    with open(jsonl_path, 'rb') as f:
        f.seek(start)
        data = f.read(byte - start)
    rows = data.split(b'\n')
    if data.endswith(b'\n'):
        rows.pop()
    if start:
        rows = rows[1:]         # the window opens inside a line
    return list(enumerate(rows, line - len(rows) + 1))


def _calls_before(jsonl_path, line: int, byte: int, wanted: set) -> dict:
    """The calls named in `wanted` that stand in the file before `byte`.

    A result usually arrives in a later sync than its call. The file is where
    the pair is written, so the call is found there, looking back further each
    time one is missing: {id: (line, name, input, cwd, uuid, line and block)}.
    """
    found, window = {}, LOOK_BACK_BYTES
    while True:
        missing = {i: i.encode() for i in wanted if i not in found}
        for n, raw in _lines_behind(jsonl_path, line, byte, window):
            if b'"tool_use"' not in raw or not any(w in raw for w in missing.values()):
                continue
            # Only when the whole file holds no original is a copy the call.
            for item in _calls_on(raw, copies=window >= byte):
                if item.get('id') in missing and not (item['id'] in found and json.loads(raw).get('copyOf')):
                    entry = json.loads(raw)
                    content = entry['message']['content']
                    found[item['id']] = (n, item.get('name', 'unknown'), item.get('input') or {},
                                         entry.get('cwd', ''), entry.get('uuid') or '',
                                         call_chunk_id(str(n), content, content.index(item)))
        if len(found) == len(wanted) or window >= byte:
            return found
        window *= 8


def _entry_type(line) -> str | None:
    try:
        return json.loads(line).get('type')
    except (ValueError, AttributeError):
        return None


def _calls_on(line, copies: bool = False) -> list:
    """The tool calls an assistant line makes. Claude Code also logs each request
    it sends (`api-request-blob`), which repeats earlier calls: those are copies.
    So is a line a compaction wrote again (copyOf), whose result belongs on the first."""
    try:
        entry = json.loads(line)
        if entry.get('type') != 'assistant' or (entry.get('copyOf') and not copies):
            return []
        content = (entry.get('message') or {}).get('content')
    except (ValueError, AttributeError):
        return []
    return [i for i in content if isinstance(i, dict) and i.get('type') == 'tool_use'
            ] if isinstance(content, list) else []


def call_chunk_id(line_id: str, content: list, k: int) -> str:
    """The id of the call that is block k of a line. A line is normally one block
    and the call has the line's id; beside text, which keeps that id, or after
    another call, the call's id is the line's and its block number."""
    blocks = [b if isinstance(b, dict) else {} for b in content]
    first = next(i for i, b in enumerate(blocks) if b.get('type') == 'tool_use')
    text = '\n'.join(b.get('text') or '' for b in blocks if b.get('type') == 'text')
    return line_id if k == first and not text else f"{line_id}:{k}"


def _call_text(tool_name: str, tool_input: dict, target_file: str | None) -> str:
    """What is searched of a call: its tool, its target and what it carried."""
    parts = [tool_name]
    if target_file:
        parts.append(target_file)
    named = {'Bash': 'command', 'Grep': 'pattern', 'Glob': 'pattern',
             'WebFetch': 'url', 'WebSearch': 'query'}.get(tool_name)
    if tool_name in _DELEGATING_TOOLS:
        named = 'prompt'
    if named and tool_input.get(named):
        parts.append(tool_input[named])
    # Every other string the call carried is searchable too (Edit new text,
    # TodoWrite items, MCP and Skill arguments): the named field above is not a
    # list of what counts.
    for extra in _input_strings(tool_input):
        if extra not in parts:
            parts.append(extra)
    return ' '.join(parts)


def _snapshots_before(jsonl_path, line: int, byte: int, message_ids: set) -> list:
    """The file-history snapshots shortly before `byte` taken for these messages.
    A snapshot is written a few lines before its message, and another message
    can become a chunk between the two."""
    found = []
    for n, raw in _lines_behind(jsonl_path, line, byte, LOOK_BACK_BYTES):
        if b'"file-history-snapshot"' in raw:
            try:
                entry = json.loads(raw)
                about = entry.get('messageId') or (entry.get('snapshot') or {}).get('messageId')
            except (ValueError, AttributeError):
                continue
            if about in message_ids:
                found.append((n, raw.decode('utf-8', errors='replace') + '\n', None))
    return found


def _byte_after(conn, session_id: str, jsonl_path, line: int) -> int:
    """Where line number `line` ends in the file, from the last sync's note when
    it is about this line, else by reading up to it."""
    if not line:
        return 0
    try:
        row = conn.execute("SELECT resume_line, resume_byte FROM _session_file_state "
                           "WHERE session_id = ? AND path = ?", (session_id, str(jsonl_path))).fetchone()
    except sqlite3.OperationalError:
        row = None              # a cell that keeps no file state
    with open(jsonl_path, 'rb') as f:
        if row and row[0] == line and row[1]:
            f.seek(row[1] - 1)
            if f.read(1) == b'\n':
                return row[1]
            f.seek(0)
        return sum(len(raw) for _, raw in zip(range(line), f))


def typed_while_working(entry: dict) -> str | None:
    """What a person or another agent said while the agent worked, or None.

    Claude Code puts it into the running turn as an attachment and writes no
    user line for it. Notices and copies of an earlier conversation come the
    same way and are told apart by their origin.
    """
    if entry.get('type') != 'attachment':
        return None
    a = entry.get('attachment')
    if not isinstance(a, dict) or a.get('type') != 'queued_command':
        return None
    origin = a.get('origin')
    kind = origin.get('kind') if isinstance(origin, dict) else origin
    # An order from the agent above, or a report or message from another one.
    if kind not in ('coordinator', 'peer') and (
            a.get('commandMode') != 'prompt' or kind not in (None, 'human') or a.get('isMeta') or entry.get('isMeta')):
        return None
    prompt = a.get('prompt')
    if isinstance(prompt, list):
        prompt = '\n'.join(b.get('text', '') for b in prompt
                           if isinstance(b, dict) and b.get('type') == 'text')
    return prompt if isinstance(prompt, str) and prompt.strip() else None


def _queued_chunk(session_id: str, line: int, entry: dict, text: str, ts) -> dict:
    return {
        'id': f"{session_id}_{line}", 'doc_id': session_id, 'chunk_number': line,
        'type': 'user_prompt', 'role': 'user', 'content': text, 'timestamp': ts,
        'tool_name': None, 'target_file': None, 'success': None,
        'cwd': entry.get('cwd') or None, 'git_branch': entry.get('gitBranch'),
        'parent_uuid': entry.get('parentUuid'), 'entry_uuid': entry.get('uuid'),
        'is_sidechain': 1 if entry.get('isSidechain') else 0,
    }


BRANCH_LOOK_BACK = 300       # lines; a rewind further back than this is seen by its missing parent


def branches_of(lines) -> dict:
    """{line: line of the prompt that was replaced} for every line that no longer stands.

    lines are (line, uuid, parent, is_message, is_prompt, is_side) in order. What
    stands is what the agent last saw: the path from the last message back
    through its parents. A prompt beside that path was replaced, with all that
    followed it, whatever took its place. Calls made together and their results
    also lie beside the path; they were seen, and are no branch. A replaced part
    is read the same way, so a rewind inside it is told apart too.
    """
    at, up, down = {}, {}, {}
    for row in lines:
        at.setdefault(row[1], row)          # a line written twice counts at its first place
    for uuid, row in at.items():
        if row[2] in at and row[2] != uuid:
            up[uuid] = row[2]
            down.setdefault(row[2], []).append(uuid)

    def under(top):
        found, todo = {top}, [top]
        while todo:
            for kid in down.get(todo.pop(), ()):
                if kid not in found:
                    found.add(kid)
                    todo.append(kid)
        return found

    replaced = {}
    todo = [(top, None) for top in at if top not in up]
    while todo:
        top, head = todo.pop()
        part = under(top)
        for uuid in part:
            if head is not None:
                replaced[at[uuid][0]] = head
        said = [at[u] for u in part if at[u][3]]
        if not said:
            continue
        main = [r for r in said if not r[5]]
        step, path = max(main or said)[1], set()
        while step in part and step not in path:
            path.add(step)
            step = up.get(step)
        beside = [k for u in path for k in down.get(u, ()) if k not in path]
        while beside:
            uuid = beside.pop()
            if at[uuid][4] and not (main and at[uuid][5]):
                todo.append((uuid, at[uuid][0]))
            else:
                beside.extend(down.get(uuid, ()))
    return replaced


def _goes_on(conn, session_id: str, line: int) -> bool:
    """Whether a line repeats an earlier one, or is the result of a call."""
    text = conn.execute("SELECT content FROM _raw_entries WHERE source_id = ? AND line_number = ?", (session_id, line)).fetchone()[0]
    try:
        entry = json.loads(text)
    except ValueError:
        return False
    if entry.get('copyOf'):
        return True
    content = (entry.get('message') or {}).get('content')
    return isinstance(content, list) and any(isinstance(b, dict) and b.get('type') == 'tool_result' for b in content)


def _branch_lines(conn, session_id: str, first: int) -> list:
    """(line, uuid, parent, is_message, is_prompt, is_side, branch, chunk) from a line on.

    A compaction names no parent, and its logicalParentUuid may lie far back,
    before work that was summed up and not dropped. It goes on from the message
    before it. A line written a second time, with the uuid it had, is not that
    message: around a compaction old results are written again.

    The result of a call can come long after it, and so can a copy of it. Its
    parent is still the call. Followed there, the path would pass over all that
    was said since, as if it had been taken back. Where the line before it
    already goes back to there, it goes on from that line.
    """
    rows, before, last, asked, at, up, prompts = [], None, None, 0, {}, {}, set()

    def since_then(call):
        """Whether the last line goes back to this call, or to one made together with it.

        Of calls made together only one lies on the path. A prompt between the
        call and that path means that it is another path's.
        """
        here, there = last, call
        for _ in range(2 * len(at)):
            if here == there:
                return True
            if here not in at or there not in at:
                return False
            if at[here] > at[there]:
                here = up[here]
            elif there in prompts:
                return False
            else:
                there = up[there]
        return False

    for *row, compaction in conn.execute("""
        SELECT e.line_number, e.entry_uuid, e.parent_uuid,
               t.type IS NOT NULL,
               e.entry_type = 'user' AND COALESCE(t.type, '') = 'user_prompt'
                   AND CASE WHEN json_valid(e.content) THEN json_extract(e.content, '$.isMeta') END IS NOT 1,
               COALESCE(t.is_sidechain, 0), COALESCE(t.branch_id, 0), t.chunk_id,
               e.entry_type = 'system' AND e.parent_uuid IS NULL AND json_valid(e.content)
                   AND json_extract(e.content, '$.subtype') = 'compact_boundary'
        FROM _raw_entries e LEFT JOIN _types_message t ON t.chunk_id = e.source_id || '_' || e.line_number
        WHERE e.source_id = ? AND e.line_number >= ? AND e.entry_uuid IS NOT NULL
        ORDER BY e.line_number""", (session_id, first)):
        if compaction:
            row[2] = before
        elif not row[4] and at.get(row[2], asked) < asked and _goes_on(conn, session_id, row[0]) and since_then(row[2]):
            row[2] = last
        if row[1] not in at:
            at[row[1]], up[row[1]], last = row[0], row[2], row[1]
            if row[3]:
                before = row[1]
            if row[4]:
                prompts.add(row[1])
            if row[4] or compaction:
                asked = row[0]              # what is older than this was left behind
        rows.append(tuple(row))
    return rows


def _branches_hold(rows: list, since: int) -> bool:
    """Whether the lines from `since` on leave the stored numbers as they are.

    rows are the lines just before them, and them. It may say no in vain, which
    costs one reading of the session, but not yes in vain.
    """
    at = {}
    for row in rows:
        at.setdefault(row[1], row)
    said = [r for r in rows if r[3]]
    if not said:
        return True
    if any(r[0] < since and r[2] in at and at[r[2]][0] >= since for r in rows):
        return False                        # a parent written after its child
    step, path, last = (([r for r in said if not r[5]] or said)[-1])[1], set(), None
    while step in at and step not in path:
        path.add(step)
        last = at[step]
        step = last[2]
    if step and last[0] >= since and last[0] > rows[0][0]:
        return False                        # it goes on from somewhere further back
    if not step and last[0] >= since and any(r[0] < since for r in rows):
        return False                        # it begins anew
    for row in said:
        if row[1] in path:
            if row[6]:
                return False
        elif not row[6]:
            step, seen = row[1], set()
            while step in at and step not in path and step not in seen:
                seen.add(step)
                if at[step][4] or at[step][6]:
                    return False            # a replaced prompt, or what followed one
                step = at[step][2]
    return True


def number_branches(conn: sqlite3.Connection, session_id: str, since: int | None = None,
                    dry_run: bool = False) -> int:
    """Number a session's branches from its lines; returns how many messages changed.

    branch_id 0 is the path that stands, and each replaced prompt has a number,
    in line order. Given the first new line, it looks at the lines around it and
    reads the whole session only when they do not simply go on.
    """
    if since is not None and since > 1:
        near = _branch_lines(conn, session_id, max(1, since - BRANCH_LOOK_BACK))
        if near and _branches_hold(near, since):
            return 0
    rows = _branch_lines(conn, session_id, 1)
    if not rows:
        return 0                            # its lines were never kept: what is stored stays
    replaced = branches_of([r[:6] for r in rows])
    number = {head: n for n, head in enumerate(sorted(set(replaced.values())), 1)}
    changed = [(number.get(replaced.get(r[0]), 0), r[7]) for r in rows
               if r[7] and r[6] != number.get(replaced.get(r[0]), 0)]
    if not dry_run:
        conn.executemany("UPDATE _types_message SET branch_id = ? WHERE chunk_id = ?", changed)
        # The other calls of a line, whose ids are the line's and a block number.
        conn.executemany("UPDATE _types_message SET branch_id = ? WHERE chunk_id > ? || ':' AND chunk_id < ? || ';'",
                         [(n, chunk, chunk) for n, chunk in changed])
        conn.execute("UPDATE _raw_sources SET fork_count = ? WHERE source_id = ? AND fork_count IS NOT ?",
                     (len(number), session_id, len(number)))
    return len(changed)


def sync_session_messages(session_id: str, conn: sqlite3.Connection,
                          skip_embed: bool = False, path=None,
                          progress: dict | None = None) -> int:
    """Sync ALL chunk types from JSONL to chunk-atom tables.

    Single write path. One JSONL pass produces: text chunks, tool_call chunks,
    tool_ops edges, SOMA identity edges, delegations, soft_ops, thinking blocks,
    and file-history-snapshots. Content is stored without truncation.

    Args:
        skip_embed: If True, insert chunks with embedding=NULL (for batch embed pass).
        path: The session's file, when the caller already has it. Looking it up by
            id uses a cached listing that does not hold a file made since.

    The write lock is taken before the resume point is read, so two processes
    syncing one session cannot both take the same lines. The caller commits, or
    rolls back on an exception.

        progress: Given a dict, the call takes at most SYNC_SLICE_BYTES and
            SYNC_SLICE_S of parsing and sets progress['more'] when lines are
            left, so a long backlog is stored in slices and never holds the lock
            for long. progress['resume'] is the (line, byte) to go on from, and
            progress['held'] the length of an unfinished last line.
    """
    jsonl_path = Path(path) if path is not None else find_jsonl(session_id)
    if not jsonl_path or not jsonl_path.exists():
        return 0
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")

    # Load session title from sessions-index.json (matches VS Code sidebar)
    index = _load_session_index(jsonl_path.parent)
    index_entry = index.get(session_id, {})
    title = index_entry.get('summary') or None

    # Ensure source row exists
    ensure_source_exists(conn, session_id, title=title)

    cur = conn.cursor()

    # Get max chunk_number for this session to avoid duplicates
    cur.execute("""
        SELECT COALESCE(MAX(tm.chunk_number), 0)
        FROM _types_message tm
        JOIN _edges_source es ON tm.chunk_id = es.chunk_id
        WHERE es.source_id = ?
    """, (session_id,))
    last_num = cur.fetchone()[0]

    # The file is read as a stream, and only lines after the last one stored are
    # decoded and parsed, so memory follows what was added, not the file's size,
    # and a session file of any size is indexed. A line with invalid UTF-8 is
    # decoded with replacement characters and noted as debt once, when it is
    # first read (its exact bytes are not representable as text).
    start_byte = _byte_after(conn, session_id, jsonl_path, last_num)
    _cap = None
    if progress is not None:
        _cap = progress.setdefault('cap', SYNC_SLICE_BYTES)
        progress.update(more=False, held=0)

    def _new_lines():
        """Each line after the resume point: (number, text, byte where it ends)."""
        with open(jsonl_path, 'rb') as f:
            f.seek(start_byte)
            _end = start_byte
            for _n, _b in enumerate(f, last_num + 1):
                # Asked after the read: a file that was still until now may be growing under it.
                if not _b.endswith(b'\n') and time.time() - os.fstat(f.fileno()).st_mtime < UNFINISHED_LINE_S:
                    if progress is not None:
                        progress['held'] = len(_b)
                    return      # the next sync takes it whole
                if _cap is not None and _end - start_byte >= _cap:
                    progress['more'] = True
                    return
                _end += len(_b)
                try:
                    yield _n, _b.decode('utf-8'), _end
                except UnicodeDecodeError:
                    ensure_ingest_debt(conn)
                    if not conn.execute(
                            "SELECT 1 FROM _ingest_debt WHERE source_id = ? AND ref = ? "
                            "AND stage = 'claude_code.invalid_utf8_line'", (session_id, str(_n))).fetchone():
                        record_ingest_debt(conn, session_id, 'claude_code.invalid_utf8_line', _n,
                                           UnicodeDecodeError('utf-8', b'', 0, 1, 'invalid bytes replaced'))
                    yield _n, _b.decode('utf-8', errors='replace'), _end

    # Claude records launch context directly in the JSONL. Source rows are
    # created before parsing so older capture left primary_cwd empty; recover
    # it cheaply from the first explicit cwd and preserve it independently of
    # whichever repositories the session later touches. It reads only as far
    # as the first line that names a cwd.
    from flex.modules.claude_code.manage.session_scope import first_cwd_from_jsonl
    session_cwd = first_cwd_from_jsonl(jsonl_path)
    if session_cwd:
        ensure_source_exists(conn, session_id, cwd=session_cwd, title=title)

    new_chunks = []
    tool_content_items = []   # (chunk_id, raw, tool_name, ts)
    tool_ops_items = []       # (chunk_id, tool_name, target_file, cwd, git_branch, success)
    soma_items = []           # (chunk_id, enrichment_dict)
    delegation_items = []     # (chunk_id, spawned_agent, ts, parent_sid, agent_type)
    soft_ops_items = []       # (chunk_id, SoftFileOp)
    fb_items = []             # (chunk_id, target_file, content, ts) for Write file bodies
    snapshot_content_items = []  # (msg_id, raw, tool_name, ts) — resolved to a chunk after the loop
    tool_use_id_map = {}      # tool_use.id -> tool_name
    tool_use_to_chunk = {}    # tool_use.id -> chunk_id (for delegation resolution)
    tool_use_agent_type = {}  # tool_use.id -> subagent_type (Task spawns only)
    tool_use_target = {}      # tool_use.id -> the file the call names
    _seen_delegations = set() # dedup: agent ids already captured from progress entries
    snapshot_hashes = {}      # messageId -> {filepath: git_blob_hash}
    all_uuids = set()         # every entry_uuid seen (for fork tree completeness)

    awaiting_result = {}      # tool_use.id -> what _identify needs, for file tools

    def _identify(chunk_id, tool_name, target_file, cwd, url, line, entry_uuid):
        """Stamp file, repository and content identity for one call."""
        if not soma_enrich:
            return
        try:
            enrichment = soma_enrich({
                'tool': tool_name, 'file': target_file, 'cwd': cwd, 'url': url,
                'web_content': None, 'web_status': None,
                'session': session_id, 'msg': line,
            })
            # File-history backup hash overrides git rev-parse
            if target_file and target_file in snapshot_hashes.get(entry_uuid, {}):
                enrichment['old_blob_hash'] = snapshot_hashes[entry_uuid][target_file]
            if any(enrichment.get(k) for k in ('file_uuid', 'repo_root', 'blob_hash',
                                               'old_blob_hash', 'content_hash', 'url_uuid')):
                soma_items.append((chunk_id, enrichment))
        except Exception as e:
            print(f"[worker] SOMA enrichment error: {e}", file=sys.stderr)

    _ensure_content_tables(conn)
    native_records = []       # (line, type, uuid, parent_uuid, timestamp, text) of every parsed line
    backup_edge_items = []    # (msg_id, file_path, backup_file_name, content_hash)
    error_tool_uses = set()   # tool_use ids whose result carried is_error
    status_items = []         # (tool_use_id, tool_name, json text) of toolUseResult bodies

    new_lines = list(_new_lines())
    try:
        _seen_line = conn.execute(
            "SELECT COALESCE(MAX(line_number), 0) FROM _raw_entries WHERE source_id = ?",
            (session_id,)).fetchone()[0]
    except sqlite3.OperationalError:
        _seen_line = 0

    # Results whose call came in an earlier sync: restore what the call's line
    # would have told us, so a result is stored on its call however the lines
    # were divided.
    _missing, _messages = set(), set()
    if last_num:
        for _, line, _ in new_lines:
            # Only these bring a result. Claude Code's own records (a logged
            # request, a data-flow record) name every earlier one again.
            _names = _CALL_NAMED_RE.findall(line)
            if _names and _entry_type(line) in ('user', 'progress'):
                _missing.update(_names)
            if '"type":"user"' in line or '"type":"assistant"' in line:
                _messages.update(_UUID_RE.findall(line))
        for _, line, _ in new_lines:
            if '"tool_use"' in line:
                _missing.difference_update(i.get('id') for i in _calls_on(line))
    if _messages:
        new_lines = _snapshots_before(jsonl_path, last_num, start_byte, _messages) + new_lines
    if _missing:
        for _tid, (_ln, _name, _input, _cwd, _uuid, _at) in _calls_before(
                jsonl_path, last_num, start_byte, _missing).items():
            tool_use_id_map[_tid] = _name
            tool_use_to_chunk[_tid] = f"{session_id}_{_at}"
            tool_use_target[_tid] = _tool_target_file(_name, _input)
            if _name in _FILE_TOOLS and not _excluded_tool(_name):
                awaiting_result[_tid] = (tool_use_to_chunk[_tid], _name, tool_use_target[_tid],
                                         _cwd, None, _ln, _uuid)
            if _name in _DELEGATING_TOOLS:
                tool_use_agent_type[_tid] = _input.get('subagent_type')

    _slice_end = time.monotonic() + SYNC_SLICE_S if progress is not None else None
    line_ends = {}
    for line_num, line, _line_end in new_lines:
        # The next slice resumes after this one's last chunk, so it must have one.
        if _slice_end is not None and new_chunks and time.monotonic() > _slice_end:
            progress['more'] = True
            break
        line_ends[line_num] = _line_end
        try:
            entry = json.loads(line)
            if not isinstance(entry, dict):
                raise json.JSONDecodeError('not an object', line, 0)
        except json.JSONDecodeError:
            native_records.append((line_num, '_unparsed', None, None, None, line))
            continue

        entry_type = entry.get('type')
        chunk_id = f"{session_id}_{line_num}"

        # Track UUIDs for fork tree
        _eu = entry.get('uuid')
        _pu = entry.get('parentUuid')
        if _eu:
            all_uuids.add(_eu)

        # Parse timestamp (used by all entry types)
        ts_int = int(time.time())
        timestamp = entry.get('timestamp')
        _native_ts = None
        if timestamp:
            try:
                dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
                ts_int = int(dt.timestamp())
                _native_ts = ts_int
            except Exception:
                pass
        native_records.append((line_num, entry_type, _eu, _pu, _native_ts, line))

        # --- File history snapshots → cache old_blob_hash + raw_content ---
        if entry_type == 'file-history-snapshot':
            snapshot = entry.get('snapshot', {})
            msg_id = entry.get('messageId') or (snapshot.get('messageId', '') if isinstance(snapshot, dict) else '')
            backups = snapshot.get('trackedFileBackups', {}) if isinstance(snapshot, dict) else {}
            if msg_id and backups:
                file_hashes = {}
                for filepath, info in backups.items():
                    if not isinstance(info, dict):
                        continue
                    backup_name = info.get('backupFileName', '')
                    if not backup_name:
                        continue
                    # Strip any directory components from the JSONL-supplied
                    # backupFileName before using it, and verify the resolved
                    # path stays inside the per-session backup dir.
                    _safe_name = Path(backup_name).name
                    if not _safe_name or _safe_name.startswith('.'):
                        continue
                    _backup_root = (Path.home() / '.claude' / 'file-history' / session_id).resolve()
                    backup_path = (_backup_root / _safe_name).resolve()
                    try:
                        _ok_rel = backup_path.is_relative_to(_backup_root)
                    except AttributeError:
                        _ok_rel = str(backup_path).startswith(str(_backup_root))
                    if not _ok_rel:
                        continue
                    if backup_path.exists():
                        try:
                            content = backup_path.read_bytes()
                            header = f"blob {len(content)}\0".encode()
                            file_hashes[filepath] = hashlib.sha1(header + content).hexdigest()
                            backup_edge_items.append((
                                msg_id, filepath, backup_name,
                                hashlib.sha256(content).hexdigest()))
                            # Store actual file content (pre-edit snapshot).
                            # Anchored to msg_id (the entry_uuid of the
                            # user/assistant line this snapshot belongs to),
                            # resolved to a real chunk_id after the loop —
                            # NOT this file-history-snapshot line's own
                            # chunk_id, which is never inserted into
                            # _raw_chunks (this entry_type always `continue`s
                            # below, before chunk construction). Storing
                            # under chunk_id here would queue content/edges for a
                            # chunk that never materializes.
                            # The backup's exact bytes: hashed as read, stored as
                            # text when valid UTF-8 and as bytes otherwise.
                            try:
                                text = content.decode('utf-8')
                            except UnicodeDecodeError:
                                text = content
                            snapshot_content_items.append((msg_id, text, '_file_backup', ts_int))
                        except Exception:
                            pass
                if file_hashes:
                    snapshot_hashes.setdefault(msg_id, {}).update(file_hashes)
            # Still store snapshot JSON in _raw_content for provenance
            if snapshot and isinstance(snapshot, dict) and msg_id:
                snapshot_content_items.append((msg_id, json.dumps(snapshot), '_file_snapshot', ts_int))
            continue

        # --- custom-title from /rename → override title ---
        if entry_type == 'custom-title':
            custom_title = entry.get('customTitle')
            if custom_title:
                cur.execute("""
                    UPDATE _raw_sources SET title = ?
                    WHERE source_id = ?
                """, (custom_title, session_id))
            continue

        # --- progress → extract delegation signals (first per agent), then skip ---
        if entry_type == 'progress':
            data = entry.get('data', {})
            if isinstance(data, str):
                try:
                    data = json.loads(data)
                except (json.JSONDecodeError, TypeError):
                    data = {}
            agent_id = data.get('agentId', '') if isinstance(data, dict) else ''
            parent_tuid = entry.get('parentToolUseID', '')
            if agent_id and parent_tuid and parent_tuid in tool_use_to_chunk:
                spawned = f"agent-{agent_id}"
                if spawned not in _seen_delegations:
                    _seen_delegations.add(spawned)
                    parent_chunk = tool_use_to_chunk[parent_tuid]
                    at = tool_use_agent_type.get(parent_tuid)
                    delegation_items.append((parent_chunk, spawned, ts_int, session_id, at))
            continue

        # --- typed while the agent was working: a prompt like any other ---
        queued = typed_while_working(entry)
        if queued:
            new_chunks.append(_queued_chunk(session_id, line_num, entry, queued, ts_int))
            continue

        # --- system / other → skip ---
        if entry_type not in ('user', 'assistant'):
            continue

        message = entry.get('message', {})
        uuid = entry.get('uuid')
        if not message or not uuid:
            continue

        cwd = entry.get('cwd', '')
        git_branch = entry.get('gitBranch')
        content = message.get('content', [])
        text_parts = []
        thinking_parts = []
        tool_ops_for_line = []  # (chunk id, what is searched of the call)

        if isinstance(content, str):
            text_parts.append(content)
        elif isinstance(content, list):
            for block_num, item in enumerate(content):
                if not isinstance(item, dict):
                    continue
                item_type = item.get('type')

                if item_type == 'text':
                    text_parts.append(item.get('text', ''))

                elif item_type == 'thinking':
                    thinking_text = item.get('thinking', '')
                    if thinking_text:
                        tool_content_items.append((chunk_id, thinking_text, '_thinking', ts_int))
                        thinking_parts.append(thinking_text)

                elif item_type == 'tool_use':
                    tool_name = item.get('name', 'unknown')
                    tool_input = item.get('input', {})
                    tool_use_id = item.get('id', '')
                    call_id = call_chunk_id(chunk_id, content, block_num)
                    tool_use_id_map[tool_use_id] = tool_name
                    if not (entry.get('copyOf') and tool_use_id in tool_use_to_chunk):
                        tool_use_to_chunk[tool_use_id] = call_id
                    if tool_name in _DELEGATING_TOOLS:
                        tool_use_agent_type[tool_use_id] = tool_input.get('subagent_type')

                    # Scope exclusion — skip excluded tools
                    if _excluded_tool(tool_name):
                        continue

                    # Store full tool input in _raw_content
                    raw = json.dumps(tool_input)
                    tool_content_items.append((call_id, raw, tool_name, ts_int, 'input'))

                    # Extract target_file
                    target_file = _tool_target_file(tool_name, tool_input)
                    tool_use_target[tool_use_id] = target_file

                    tool_ops_for_line.append((call_id, _call_text(tool_name, tool_input, target_file)))

                    # Build tool_ops edge
                    tool_ops_items.append((
                        call_id, tool_name, target_file, cwd, git_branch, True
                    ))

                    # Identity. A file tool is fingerprinted when its result
                    # arrives: read as soon as the call is written, the file is
                    # not changed yet.
                    _ident = (call_id, tool_name, target_file, cwd, tool_input.get('url'), line_num, uuid or '')
                    if tool_name in _FILE_TOOLS:
                        awaiting_result[tool_use_id] = _ident
                    else:
                        _identify(*_ident)

                    # Soft detect for Bash commands
                    if tool_name == 'Bash':
                        cmd = tool_input.get('command', '')
                        if cmd:
                            for op in detect_file_ops(cmd, cwd):
                                soft_ops_items.append((call_id, op))

                    # Collect file body for Write tool sub-chunking
                    if tool_name == 'Write':
                        fb_content = tool_input.get('content', '')
                        if fb_content and target_file:
                            fb_items.append((call_id, target_file, fb_content, ts_int))

                elif item_type == 'tool_result':
                    tool_use_id = item.get('tool_use_id', '')
                    tool_name = tool_use_id_map.get(tool_use_id, 'unknown')
                    if _excluded_tool(tool_name):
                        continue
                    raw = _normalize_tool_result(item.get('content'))
                    if tool_use_id in awaiting_result:
                        _ident = awaiting_result.pop(tool_use_id)
                        # Trailing lines are read again until a message follows
                        # them; the file may have changed again by then.
                        if not (line_num <= _seen_line):
                            _identify(*_ident)
                    if item.get('is_error'):
                        error_tool_uses.add(tool_use_id)
                    if entry.get('toolUseResult') is not None:
                        status_items.append((
                            tool_use_id, tool_name,
                            json.dumps(entry['toolUseResult'], ensure_ascii=False)))
                    # Anchor to the originating tool_use's chunk, not this
                    # reply line's own chunk_id. A 'user' line whose
                    # content is ONLY tool_result items (no text) never
                    # gets a _raw_chunks row — see the "Tool-only chunks"
                    # filter below, which only synthesizes a chunk for
                    # assistant lines carrying tool_use. Storing under
                    # chunk_id here would queue content/edges for a chunk
                    # that never materializes.
                    # The call's chunk already carries the input body
                    # (ordinal 0, role='input'); the result becomes its
                    # 'output' — same chunk, per _store_content_raw's
                    # existing ordinal/role design.
                    content_chunk_id = tool_use_to_chunk.get(tool_use_id, chunk_id)
                    tool_content_items.append((content_chunk_id, _result_as_sent(item.get('content')),
                                               tool_name, ts_int, 'output'))

                    # File body sub-chunking for Read/Edit tool results
                    # Read returns full file content (cat -n format with line nums);
                    # Edit returns context snippet. Match back to tool_use to get
                    # target_file, strip line numbers, then feed through the same
                    # tree-sitter/AST chunker pipeline as Write.
                    if tool_name in ('Read', 'Edit') and raw:
                        result_chunk = tool_use_to_chunk.get(tool_use_id)
                        if result_chunk:
                            target_file = tool_use_target.get(tool_use_id)
                            if target_file:
                                # Strip cat -n line number prefixes from Read output
                                # Format: "    1\tcontent" or "1\tcontent"
                                clean = _strip_line_numbers(raw) if tool_name == 'Read' else raw
                                fb_items.append((result_chunk, target_file, clean, ts_int))

                    # Detect Task delegations from tool_result
                    if tool_name in _DELEGATING_TOOLS and raw is not None:
                        agent_match = re.search(r'agentId: ([a-f0-9]+)', raw)
                        if agent_match:
                            spawned = f"agent-{agent_match.group(1)}"
                            # Use the Task tool_use chunk, not the tool_result line
                            task_chunk = tool_use_to_chunk.get(tool_use_id, chunk_id)
                            at = tool_use_agent_type.get(tool_use_id)
                            delegation_items.append((task_chunk, spawned, ts_int, session_id, at))

        # --- Build chunk content ---
        text_content = '\n'.join(text_parts) if text_parts else None

        # Thinking-only lines: the thinking body is stored against this line's
        # chunk (tool_content_items above), so the chunk must exist. Without it
        # the body points at a chunk id that is never written.
        if not text_content and not tool_ops_for_line:
            if not thinking_parts:
                continue
            text_content = '\n'.join(thinking_parts)
            chunk_type = 'thinking'
            role = 'assistant'
        else:
            chunk_type = 'user_prompt' if entry_type == 'user' else 'assistant'
            role = 'user' if entry_type == 'user' else 'assistant'

        said = [(chunk_id, chunk_type, role, text_content)] if text_content else []
        for new_id, kind, by, body in said + [(i, 'tool_call', 'assistant', t) for i, t in tool_ops_for_line]:
            new_chunks.append({
                'id': new_id,
                'doc_id': session_id,
                'chunk_number': line_num,
                'type': kind,
                'content': body,
                'tool_name': None,
                'target_file': None,
                'success': None,
                'timestamp': ts_int,
                'role': by,
                'cwd': cwd or None,
                'git_branch': git_branch,
                'parent_uuid': entry.get('parentUuid'),
                'is_sidechain': 1 if entry.get('isSidechain') else 0,
                'entry_uuid': uuid,
            })

    if progress is not None:
        if new_chunks:
            _last = max(c['chunk_number'] for c in new_chunks)
            progress.update(resume=(_last, line_ends[_last]), cap=SYNC_SLICE_BYTES)
        else:
            # Nothing here to resume after: take more at once.
            progress.update(resume=(last_num, start_byte), cap=_cap * 4)

    # --- Embed and insert chunks ---
    inserted = 0
    if new_chunks:
        if skip_embed:
            # Phase 1 of decoupled backfill: insert without embeddings
            for chunk in new_chunks:
                try:
                    if insert_chunk_atom(conn, chunk):
                        update_source_stats(conn, chunk['doc_id'], chunk)
                        inserted += 1
                except sqlite3.OperationalError:
                    raise       # the database, not the line: undo and try the session again
                except Exception as e:
                    print(f"[worker] Chunk insert error: {e}", file=sys.stderr)
        else:
            texts = [c['content'] for c in new_chunks]
            embeddings, chunk_windows = _encode_for_cell(
                conn, texts, return_windows=True)
            from flex.compile.embed import ensure_initial_vector_contract
            ensure_initial_vector_contract(conn)
            from flex.compile.windows import ensure_window_table, store_windows
            ensure_window_table(conn)

            for chunk, emb, wins in zip(new_chunks, embeddings, chunk_windows):
                try:
                    chunk['embedding'] = serialize_f32(emb)
                    if insert_chunk_atom(conn, chunk):
                        store_windows(conn, chunk['id'], wins)
                        update_source_stats(conn, chunk['doc_id'], chunk)
                        inserted += 1
                except sqlite3.OperationalError:
                    raise       # the database, not the line: undo and try the session again
                except Exception as e:
                    print(f"[worker] Chunk insert error: {e}", file=sys.stderr)

    # --- Write tool_ops edges ---
    for chunk_id, tool_name, target_file, cwd, git_branch, success in tool_ops_items:
        try:
            cur.execute("""
                INSERT OR IGNORE INTO _edges_tool_ops
                (chunk_id, tool_name, target_file, success, cwd, git_branch)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (chunk_id, tool_name, target_file, success, cwd, git_branch))
        except sqlite3.OperationalError:
            raise       # the database, not the line: undo and try the session again
        except Exception as e:
            print(f"[worker] Tool ops insert error: {e}", file=sys.stderr)

    # --- Success comes from the tool's own error flag ---
    for _tuid in error_tool_uses:
        _cid = tool_use_to_chunk.get(_tuid)
        if _cid:
            cur.execute("UPDATE _edges_tool_ops SET success = 0 WHERE chunk_id = ?", (_cid,))

    # --- Write SOMA identity edges ---
    if soma_insert_edges:
        for chunk_id, enrichment in soma_items:
            try:
                chunk_dict = {'id': chunk_id}
                for key in ('file_uuid', 'repo_root', 'blob_hash', 'old_blob_hash',
                            'content_hash', 'is_tracked', 'url_uuid'):
                    if enrichment.get(key) is not None:
                        chunk_dict[key] = enrichment[key]
                soma_insert_edges(conn, chunk_dict)
            except sqlite3.OperationalError:
                raise       # the database, not the line: undo and try the session again
            except Exception as e:
                print(f"[worker] SOMA insert error: {e}", file=sys.stderr)

    # --- Write delegation edges ---
    for chunk_id, spawned_agent, ts, parent_sid, agent_type in delegation_items:
        try:
            ensure_source_exists(conn, spawned_agent)
            cur.execute("""
                INSERT OR IGNORE INTO _edges_delegations
                (chunk_id, child_session_id, agent_type, created_at, parent_source_id)
                VALUES (?, ?, ?, ?, ?)
            """, (chunk_id, spawned_agent, agent_type, ts, parent_sid))
        except Exception as e:
            print(f"[worker] Delegation insert error: {e}", file=sys.stderr)

    # --- Keep chunk rollup fresh for chunks whose tool, SOMA or delegation
    # edges were just written above (insert_chunk_atom ran before these edges
    # existed). Nothing rebuilds the rollup later. ---
    _rollup_chunk_ids = ({c for c, _ in soma_items} | {c for c, *_ in delegation_items}
                         | {c for c, *_ in tool_ops_items})
    for chunk_id in _rollup_chunk_ids:
        try:
            _upsert_chunk_rollup(conn, chunk_id)
        except Exception as e:
            print(f"[worker] Chunk rollup upsert error: {e}", file=sys.stderr)

    # --- Write soft_ops edges ---
    for chunk_id, op in soft_ops_items:
        try:
            cur.execute("""
                INSERT OR IGNORE INTO _edges_soft_ops
                (chunk_id, file_path, file_uuid, inferred_op, confidence)
                VALUES (?, ?, NULL, ?, ?)
            """, (chunk_id, op.file_path, op.inferred_op, op.confidence))
        except Exception as e:
            print(f"[worker] Soft ops insert error: {e}", file=sys.stderr)

    # --- Store tool content (tool_use inputs, tool_results, thinking) ---
    for chunk_id, raw, tool_name, ts, *role in tool_content_items:
        try:
            _store_content_raw(conn, chunk_id, raw, tool_name, ts, *role)
        except sqlite3.OperationalError:
            raise       # the database, not the line: undo and try the session again
        except Exception as e:
            print(f"[worker] Tool content store error: {e}", file=sys.stderr)

    # --- The tool's own result record (stdout, stderr, interrupted, ...) ---
    _stored_status = set()
    for _tuid, _tname, _body in status_items:
        _cid = tool_use_to_chunk.get(_tuid)
        if _cid and (_cid, _body) not in _stored_status:
            _stored_status.add((_cid, _body))
            try:
                _store_content_raw(conn, _cid, _body, f"{_tname}_end", None)
            except Exception as e:
                print(f"[worker] Tool status store error: {e}", file=sys.stderr)
                record_ingest_debt(conn, session_id, 'claude_code.status', _cid, e)

    # --- Store file-history-snapshot content, anchored to the real chunk ---
    # snapshot_content_items carries (msg_id, ...) where msg_id is the
    # entry_uuid of the user/assistant line the snapshot belongs to — resolve
    # it to that line's actual chunk_id now that new_chunks is final. Falls
    # back to _types_message for snapshots whose owning line was synced in an
    # earlier tick (this session resumes mid-JSONL). If neither resolves —
    # the owning line was itself filtered out and never became a chunk —
    # skip storing rather than anchor to a chunk_id that will never exist.
    if snapshot_content_items:
        _uuid_to_chunk = {c['entry_uuid']: c['id'] for c in new_chunks if c.get('entry_uuid')}
        # A message stored in an earlier sync is found among this session's own,
        # read once: _types_message has no index on entry_uuid, and one look
        # through the whole table for each backed-up file holds the lock for minutes.
        if any(i[0] not in _uuid_to_chunk for i in snapshot_content_items):
            _uuid_to_chunk = {**dict(cur.execute(
                "SELECT tm.entry_uuid, tm.chunk_id FROM _edges_source es "
                "JOIN _types_message tm ON tm.chunk_id = es.chunk_id "
                "WHERE es.source_id = ? AND tm.entry_uuid IS NOT NULL", (session_id,))), **_uuid_to_chunk}
        for msg_id, raw, tool_name, ts in snapshot_content_items:
            try:
                target_chunk_id = _uuid_to_chunk.get(msg_id)
                if not target_chunk_id:
                    continue
                _store_content_raw(conn, target_chunk_id, raw, tool_name, ts)
            except Exception as e:
                print(f"[worker] Snapshot content store error: {e}", file=sys.stderr)

        # Path-to-backup key for every manifest entry: bodies are stored once
        # by hash, but the file each belonged to is kept here.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS _edges_file_backup (
                chunk_id TEXT NOT NULL,
                file_path TEXT NOT NULL,
                backup_file_name TEXT,
                content_hash TEXT,
                PRIMARY KEY (chunk_id, file_path, backup_file_name)
            )""")
        for msg_id, fpath, bname, chash in backup_edge_items:
            _cid = _uuid_to_chunk.get(msg_id)
            if _cid:
                conn.execute(
                    "INSERT OR IGNORE INTO _edges_file_backup VALUES (?,?,?,?)",
                    (_cid, fpath, bname, chash))

    # --- Ingest file body sub-chunks for Write tools ---
    for parent_id, tfile, fb_content, ts in fb_items:
        try:
            _ingest_file_body(conn, parent_id, tfile, fb_content, session_id, ts)
        except sqlite3.OperationalError:
            raise       # the database, not the line: undo and try the session again
        except Exception as e:
            print(f"[worker] File body ingest error: {e}", file=sys.stderr)

    # Every line is kept as the source wrote it, with its uuid and parent, the
    # lines that became chunks included: a chunk is our reading of a line, and
    # drops what Claude Code recorded beside the text (origin, model, usage,
    # the tool_use id).
    ensure_raw_entries(conn)
    for _ln, _et, _eu2, _pu2, _ts2, _text in native_records:
        try:
            conn.execute(
                "INSERT INTO _raw_entries VALUES (?,?,?,?,?,?,?) "
                "ON CONFLICT(source_id, line_number) DO UPDATE SET "
                "entry_type=excluded.entry_type, entry_uuid=excluded.entry_uuid, "
                "parent_uuid=excluded.parent_uuid, timestamp=excluded.timestamp, "
                "content=excluded.content "
                # A line once kept cut short, now whole. Nothing else is rewritten.
                "WHERE _raw_entries.entry_type = '_unparsed'",
                (session_id, _ln, _et, _eu2, _pu2, _ts2, _text))
        except sqlite3.OperationalError:
            raise       # the database, not the line: undo and try the session again
        except Exception as e:
            print(f"[worker] Native entry store error: {e}", file=sys.stderr)
            record_ingest_debt(conn, session_id, 'claude_code.raw_entry', _ln, e)
    from flex.modules.claude_code.manage.repeats import mark as mark_repeats
    mark_repeats(conn, session_id, [(_ln, _et, _text) for _ln, _et, _eu2, _pu2, _ts2, _text in native_records])
    from flex.modules.claude_code.manage.speaker import mark as mark_speaker
    mark_speaker(conn, session_id, [r[0] for r in native_records if r[1] in ('user', 'attachment')])

    if new_chunks:
        number_branches(conn, session_id, since=last_num + 1)

    # Projection maintenance happens after tool/content/SOMA writes so the row
    # is a committed observation, not an early guess from the message chunk.
    from flex.modules.claude_code.manage.observations import upsert_observation
    for chunk_id in {c['id'] for c in new_chunks} | {c for c, _ in soma_items}:
        try:
            upsert_observation(conn, chunk_id)
        except Exception as e:
            print(f"[worker] Observation upsert error for {chunk_id}: {e}", file=sys.stderr)

    # Clean up empty source stubs — if we parsed the JSONL but produced zero
    # chunks (e.g. file-history-snapshot only), remove the source row so it
    # doesn't pollute session counts and graph coverage metrics.
    if inserted == 0 and last_num == 0:
        cur.execute("""
            DELETE FROM _raw_sources
            WHERE source_id = ? AND message_count = 0
        """, (session_id,))

    from flex.modules.claude_code.source_visibility import refresh_source_visibility_for_source
    refresh_source_visibility_for_source(conn, session_id)

    if (inserted and skip_embed) or fb_items:
        try:
            cur.execute(
                "INSERT OR REPLACE INTO _meta(key,value) "
                "VALUES('semantic_status','pending')"
            )
            cur.execute(
                "INSERT OR REPLACE INTO _meta(key,value) "
                "VALUES('semantic_pending','1')"
            )
        except sqlite3.OperationalError:
            pass  # minimal legacy/test cells may not carry metadata

    return inserted


def _ensure_session_file_state(conn: sqlite3.Connection) -> None:
    """The size of each session file when it was last synced, kept in the cell.

    Every route that syncs a session (the periodic reconcile, path events, the
    daemon loop) runs in a process whose in-memory size cache may be empty, as
    the lifecycle worker's child processes always are. Without a stored size,
    each of them re-read every session file.
    """
    ensure_ingest_debt(conn)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS _session_file_state ("
        "session_id TEXT PRIMARY KEY, path TEXT, size INTEGER NOT NULL, synced_at INTEGER, "
        "resume_line INTEGER, resume_byte INTEGER)"
    )
    if "resume_byte" not in {r[1] for r in conn.execute("PRAGMA table_info(_session_file_state)")}:
        conn.execute("ALTER TABLE _session_file_state ADD COLUMN resume_line INTEGER")
        conn.execute("ALTER TABLE _session_file_state ADD COLUMN resume_byte INTEGER")


def _starts_with(longer, shorter) -> bool:
    """Whether one file begins with everything another holds."""
    try:
        with open(shorter, 'rb') as a, open(longer, 'rb') as b:
            while piece := a.read(1 << 20):
                if b.read(len(piece)) != piece:
                    return False
        return True
    except OSError:
        return False


def _same_session_file(known: str | None, jsonl) -> bool:
    """Whether this file may be read as the session already known from another path.

    A session id can name two files, most often a copy in another project
    folder. Lines are known by number, so only one is read. The other takes over
    when the first is gone, or when it starts with all the first one holds.
    """
    if not known or known == str(jsonl) or not Path(known).exists():
        return True
    return _starts_with(jsonl, known)


def _note_unread(conn, session_id: str, stage: str, jsonl, reason: str) -> None:
    """Record once that a session's file is not read, for the coverage check to tell."""
    if not conn.execute("SELECT 1 FROM _ingest_debt WHERE source_id = ? AND stage = ? AND ref = ?",
                        (session_id, stage, str(jsonl))).fetchone():
        record_ingest_debt_reason(conn, session_id, stage, str(jsonl), reason)
        print(f"[worker] {session_id}: {reason}", file=sys.stderr)


def _session_file_shrank(conn, session_id: str, jsonl, last_size: int, size: int) -> bool:
    """Whether a session's file was cut short since it was last read.

    Claude Code can replace a session file with a shorter one.
    Lines are known here by their number, so reading on would skip or mix them.
    What is stored stays, the fact is recorded once in _ingest_debt, and the
    session is read no further until that row is removed.
    """
    stage = 'claude_code.session_file_shrank'
    if size < last_size:
        _note_unread(conn, session_id, stage, jsonl,
                     f"file was {last_size} bytes when last read and is now {size}")
        return True
    return conn.execute("SELECT 1 FROM _ingest_debt WHERE source_id = ? AND stage = ?",
                        (session_id, stage)).fetchone() is not None


class LetOthersIn:
    """Leaves the write lock free for a moment, now and then, in a long load.

    A waiting writer looks again after at most 0.1 s, so a shorter gap can be
    missed for ever: a new message would wait for the whole load.
    """
    WORK_S, GAP_S = 0.5, 0.12

    def __init__(self):
        self.since = time.monotonic()

    def __call__(self):
        if time.monotonic() - self.since > self.WORK_S:
            time.sleep(self.GAP_S)
            self.since = time.monotonic()


def _sync_one_jsonl(
    conn: sqlite3.Connection,
    jsonl: Path,
    size_cache: dict,
    error_cache: dict,
    now: float,
    let_in=lambda: None,
) -> tuple[int, int, int, float | None]:
    """Shared per-path sync primitive. ``let_in`` is called after each commit.

    Both the full-tree reconciliation scan (scan_sessions) and the
    path-targeted event sync (sync_session_paths) call this — identical
    size-cache and error-backoff semantics on both routes. Symlinks are
    rejected here so neither route can be tricked into following one.

    Returns (synced_delta, chunks, failed_delta, retry_after). The final value
    is non-None only when an earlier failure is still in backoff; it is debt,
    but not a new attempt failure.
    """
    if jsonl.is_symlink() or not is_session_file(jsonl):
        return (0, 0, 0, None)
    try:
        current_size = jsonl.stat().st_size
    except (FileNotFoundError, OSError):
        return (0, 0, 0, None)

    session_id = jsonl.stem
    error_state = error_cache.get(session_id)
    if size_cache.get(session_id) == current_size:
        return (0, 0, 0, None)  # unchanged — skip
    if (
        error_state
        and error_state.get("size") == current_size
        and now < error_state.get("retry_after", 0)
    ):
        # Backoff is deliberately not success. Surface it separately so both
        # event and reconciliation callers retain debt without pretending a
        # new attempt failed on every daemon heartbeat.
        return (0, 0, 0, error_state["retry_after"])

    def stored():
        return conn.execute("SELECT size, path FROM _session_file_state WHERE session_id = ?",
                            (session_id,)).fetchone()

    row = stored()
    if row and row[0] == current_size:
        size_cache[session_id] = current_size
        return (0, 0, 0, None)

    # New or grown file — sync it. Parse only: the chunks land with embedding=NULL
    # and the tick's bounded sweep embeds them. Capture must never block the loop.
    try:
        count, progress = 0, {}
        while True:
            # Decide under the write lock: another process may have read further
            # since the look above, which would make this size an old one.
            conn.execute("BEGIN IMMEDIATE")
            row = stored()
            current_size = jsonl.stat().st_size
            if row and not _same_session_file(row[1], jsonl):
                if not _starts_with(row[1], jsonl):
                    _note_unread(conn, session_id, 'claude_code.session_copy_differs', jsonl,
                                 f"this file and {row[1]} each hold lines the other lacks; the other is read, "
                                 "this one is kept whole in _raw_session_files")
                    ensure_session_files(conn)
                    known = conn.execute("SELECT size, mtime_ns FROM _raw_session_files WHERE path = ?",
                                         (str(jsonl),)).fetchone()
                    store_file(conn, jsonl, session_id, known)
                conn.commit()
                return (0, 0, 0, None)
            if _session_file_shrank(conn, session_id, jsonl, row[0] if row else 0, current_size):
                conn.commit()
                return (0, 0, 0, None)
            count += sync_session_messages(
                session_id, conn, skip_embed=not CAPTURE_INLINE_EMBED, path=jsonl, progress=progress)
            more = progress.get('more')
            line, byte = progress.get('resume') or (None, None)
            # An unfinished last line is not counted, so the file is looked at again.
            size = byte if more else current_size - progress.get('held', 0)
            conn.execute(
                "INSERT INTO _session_file_state (session_id, path, size, synced_at, resume_line, resume_byte) "
                "VALUES (?,?,?,?,?,?) ON CONFLICT(session_id) DO UPDATE SET path=excluded.path, "
                "size=excluded.size, synced_at=excluded.synced_at, "
                "resume_line=excluded.resume_line, resume_byte=excluded.resume_byte",
                (session_id, str(jsonl), size, int(time.time()), line, byte),
            )
            if not more:
                break
            conn.commit()       # a slice: what is stored is whole up to its resume point
            let_in()
        _update_warmup(conn, session_id)
        conn.commit()       # one session, one transaction: no lock is held between files
        let_in()
        size_cache[session_id] = size
        error_cache.pop(session_id, None)
        return (1 if count > 0 else 0, count, 0, None)
    except Exception as e:
        # Half a session must not be kept: the resume point would pass its lost half.
        if conn.in_transaction:
            conn.rollback()
        size_cache.pop(session_id, None)
        failures = int(error_state.get("failures", 0)) + 1 if error_state else 1
        delay = min(300, 5 * (2 ** min(failures - 1, 6)))
        error_cache[session_id] = {
            "size": current_size,
            "failures": failures,
            "retry_after": now + delay,
        }
        print(
            f"[worker] sync error {session_id[:12]}: {e} "
            f"(retry in {delay}s)",
            file=sys.stderr,
        )
        return (0, 0, 1, None)


def _session_files() -> list[Path]:
    """Every .jsonl of every home, the last changed first."""
    found = []
    for path in chain.from_iterable(root.rglob("*.jsonl") for root in _project_roots()):
        try:
            found.append((path.stat().st_mtime, path))
        except OSError:
            continue        # gone, or a link to nothing
    found.sort(key=lambda f: f[0], reverse=True)
    return [path for _, path in found]


def scan_sessions(conn: sqlite3.Connection, size_cache: dict, error_cache: dict | None = None,
                  deadline: float | None = None) -> dict:
    """Scan all JSONLs by file size, sync only those that grew, newest first.

    A long history is more than one job can load. Past ``deadline`` (time.time())
    it stops after the file it is on and says so with 'deadline_hit'; what is
    stored stays, and the next pass goes on with the newest file still owed.

    Pure stat()-based polling. Also serves as the periodic reconciliation
    pass when filesystem events are enabled: same full-tree scan, just run on
    a slower cadence instead of every tick.

    Args:
        conn: Open cell connection.
        size_cache: Mutable dict {session_id: last_synced_size}. Persisted in
                    memory across ticks. On first call, empty dict triggers
                    full initial scan.

    Returns:
        dict with 'synced' (sessions touched), 'chunks' (new chunks inserted),
        'failed' (new attempt errors), and delayed backoff debt fields.
    """
    synced = 0
    chunks = 0
    failed = 0
    backoff_pending = 0
    next_retry_after = float('inf')
    error_cache = error_cache if error_cache is not None else {}
    now = time.monotonic()
    _ensure_session_file_state(conn)
    last_commit = time.time()
    let_in, late = LetOthersIn(), False

    for jsonl in _session_files():
        s, c, f, retry_after = _sync_one_jsonl(
            conn, jsonl, size_cache, error_cache, now, let_in,
        )
        synced += s
        chunks += c
        failed += f
        if retry_after is not None:
            backoff_pending += 1
            next_retry_after = min(next_retry_after, retry_after)
        if s:
            # Chunked commit. On a cold start the size_cache is empty, so
            # the first tick syncs the entire backlog. In one transaction
            # that would be invisible until done, grow the WAL without
            # bound, and lose everything on a kill. Commit every 50 synced
            # sessions so catch-up is incremental, crash-safe, and
            # observable. Steady-state ticks sync 1-2 files and hit the
            # end-of-loop commit.
            if synced % 50 == 0:
                conn.commit()
                last_commit = time.time()
        # Stored sizes are committed every few seconds too, so a pass that is
        # stopped part way keeps what it confirmed and the next one goes on.
        if time.time() - last_commit > 5:
            conn.commit()
            last_commit = time.time()
        if s and deadline is not None and time.time() >= deadline:
            late = True
            break

    conn.commit()

    result = {'synced': synced, 'chunks': chunks, 'failed': failed}
    if late:
        result['deadline_hit'] = 1
    if backoff_pending:
        result.update(
            backoff_pending=backoff_pending,
            next_retry_after=next_retry_after,
        )
    return result


def sync_session_paths(
    conn: sqlite3.Connection,
    paths,
    size_cache: dict,
    error_cache: dict | None = None,
) -> dict:
    """Path-targeted Claude Code sync — the event-driven counterpart to
    scan_sessions(). Calls the same _sync_one_jsonl() primitive, so event
    delivery and full reconciliation share identical size-cache and
    error-backoff semantics.

    Re-validates every path itself (regular file, non-symlink, .jsonl,
    resolved beneath CLAUDE_PROJECTS) rather than trusting the caller —
    this function rejects paths outside CLAUDE_PROJECTS even if an
    invalidation was forged or a registration/pattern check upstream had a
    bug.

    Args:
        paths: iterable of candidate JSONL paths (str or Path).

    Returns:
        Same result shape as scan_sessions(), including delayed backoff debt.
    """
    synced = 0
    chunks = 0
    failed = 0
    backoff_pending = 0
    next_retry_after = float('inf')
    error_cache = error_cache if error_cache is not None else {}
    now = time.monotonic()

    try:
        claude_root = CLAUDE_PROJECTS.resolve()
    except OSError:
        return {'synced': 0, 'chunks': 0, 'failed': 0}
    _ensure_session_file_state(conn)
    ensure_session_files(conn)

    for raw_path in paths:
        jsonl = Path(raw_path)
        if jsonl.suffix != '.jsonl':
            continue
        if jsonl.is_symlink():
            continue
        try:
            resolved = jsonl.resolve()
        except OSError:
            continue
        try:
            resolved.relative_to(claude_root)
        except ValueError:
            continue  # escapes CLAUDE_PROJECTS — reject even if it was "invalidated"
        if not resolved.is_file():
            continue  # deleted/moved away before we got to it — reconciliation will notice

        s, c, f, retry_after = _sync_one_jsonl(
            conn, resolved, size_cache, error_cache, now,
        )
        if is_session_file(resolved):
            try:
                store_beside(conn, resolved)
            except Exception as e:
                # The lines above are stored already; the periodic pass takes these.
                conn.rollback()
                print(f"[worker] files beside {resolved.stem[:12]}: {e}", file=sys.stderr)
            conn.commit()
        synced += s
        chunks += c
        failed += f
        if retry_after is not None:
            backoff_pending += 1
            next_retry_after = min(next_retry_after, retry_after)
        if s:
            # Same chunked-commit safety net as scan_sessions: a large event
            # backlog must not hold one unbounded uncommitted transaction.
            # Commit every 50 synced so catch-up is incremental and crash-safe.
            if synced % 50 == 0:
                conn.commit()

    conn.commit()

    result = {'synced': synced, 'chunks': chunks, 'failed': failed}
    if backoff_pending:
        result.update(
            backoff_pending=backoff_pending,
            next_retry_after=next_retry_after,
        )
    return result


# Global size cache for background-indexer callers.
_global_size_cache: dict = {}


_DEFAULT_CC_DESCRIPTION = (
    'Claude Code session provenance. Each doc is a session, '
    'each chunk is a tool call/prompt/response.'
)


def bootstrap_claude_code_cell(
    name: str = 'claude_code',
    cell_type: str = 'claude-code',
    description: str | None = None,
) -> Path:
    """Create a coding-agent cell with the CC canonical schema. Idempotent.

    Defaults preserve the original behavior — existing CC callers pass
    nothing and get a cell named 'claude_code' / cell_type='claude-code'.
    Compatible coding-agent modules pass their own name/cell_type to reuse
    the same substrate.
    """
    desc = description or _DEFAULT_CC_DESCRIPTION
    existing = resolve_cell(name)
    if existing and existing.exists():
        return existing

    cell_uuid = str(_uuid.uuid4())
    cells_dir = FLEX_HOME / "cells"
    cells_dir.mkdir(parents=True, exist_ok=True)
    db_path = cells_dir / f"{cell_uuid}.db"

    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    if soma_ensure_tables:
        soma_ensure_tables(conn)
    # Whole before it is registered: a worker that is already running loads into
    # it within seconds, and fails on a table that setup would add later.
    from flex.modules.claude_code import ENRICHMENT_STUBS
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    if cell_type in ('claude-code', 'claude_code'):
        ensure_raw_entries(conn)
    from flex.modules.claude_code.source_visibility import ensure_hidden_rows, ensure_source_visibility_schema
    ensure_source_visibility_schema(conn)
    conn.commit()
    ensure_hidden_rows(conn)

    conn.execute("INSERT OR IGNORE INTO _meta VALUES ('description', ?)", (desc,))
    conn.execute("INSERT OR IGNORE INTO _meta VALUES ('cell_type', ?)", (cell_type,))
    conn.commit()
    conn.close()

    register_cell(name, str(db_path), cell_type=cell_type, description=desc, publish=True)
    return db_path


def _count(tally: dict | None, texts) -> None:
    if tally is not None:
        tally['texts'] = tally.get('texts', 0) + len(texts)
        tally['chars'] = tally.get('chars', 0) + sum(map(len, texts))


def _embed_long_texts(conn, deadline: float, group: str = "1", params: tuple = (), tally: dict | None = None) -> int:
    """Go on with the long texts of one group until the deadline; how many were finished.

    One already begun comes first, then the shortest, so that most are done soon.
    """
    from flex.compile.windows import PROGRESS_TABLE, embed_long_text
    from flex.limits import cell_window_tokens
    from flex.semantic_client import encode_window_range
    waiting = "SELECT id FROM _raw_chunks WHERE embedding IS NULL AND content IS NOT NULL"
    begun = conn.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (PROGRESS_TABLE,)).fetchone()
    if begun:       # the nightly fill may have finished one
        conn.execute(f"DELETE FROM {PROGRESS_TABLE} WHERE chunk_id NOT IN ({waiting})")
        conn.commit()
    tag, window, done = _peek_vector_contract(conn), cell_window_tokens(conn), 0

    def encode_range(text, start, count):
        return encode_window_range(text, start, count, model=tag, dim=768, window_tokens=window)

    while time.time() < deadline:
        first = f"id IN (SELECT chunk_id FROM {PROGRESS_TABLE}) DESC, " if begun else ""
        row = conn.execute(
            "SELECT id, content FROM _raw_chunks WHERE embedding IS NULL AND content IS NOT NULL "
            f"AND length(content) > {LONG_TEXT_CHARS} AND {group} "
            f"ORDER BY {first}length(content), id LIMIT 1", params).fetchone()
        if row is None:
            break
        if embed_long_text(conn, row[0], row[1], encode_range, LONG_TEXT_WINDOWS):
            done += 1
            _count(tally, [row[1]])
        begun = True
    return done


def _batch_embed_chunks(conn, batch_size: int = 500, quiet: bool = False,
                        progress_cb=None, embedder=None,
                        max_chunks: int | None = None,
                        deadline: float | None = None,
                        tally: dict | None = None) -> int:
    """Phase 2 of decoupled backfill: batch embed NULL-embedding chunks.

    SELECT content WHERE embedding IS NULL → encode(batch) → UPDATE.
    Commits after each batch. Returns total embedded count.

    batch_size defaults to 500 for local ONNX (GPU-friendly).
    Overridden automatically if embedder exposes ._batch_size (e.g. NomicEmbedder=64).

    Args:
        progress_cb: Optional callback(done, total) called after each batch.
        embedder: Optional embedder instance (e.g. NomicEmbedder). If None,
                  uses the default ONNX singleton via encode().
        max_chunks: Optional cap on chunks embedded in this call. None (the
                    default) preserves full-drain behavior for one-shot callers
                    (initial_backfill, CLI recompile) where draining the whole
                    backlog IS the job.
        deadline: Optional time.time()-style wall-clock deadline. None means
                  no time limit.
        tally: Optional dict; 'texts' and 'chars' embedded are added to it.

    They are taken in the order of flex.compile.embed.embedding_order: what was
    written since the database was made, then history, the newest month first.

    ANY CALLER ON THE DAEMON TICK MUST PASS `deadline`. The tick is a single
    serial loop: an unbounded call here does not slow one phase, it stops every
    phase behind it, and the process looks alive and silent while it happens.

    `max_chunks` is NOT a substitute: a count is not a clock, because per-chunk
    cost varies with sequence length. The deadline is also only tested BETWEEN
    batches, so batch_size is the granularity of the bound — pass 64, not the
    500 default, on the tick.
    """
    _enc = embedder.encode if embedder is not None else None
    from flex.semantic_client import service_only_enabled
    long_apart = (deadline is not None and _enc is None and service_only_enabled()
                  and str(_peek_vector_contract(conn) or "").startswith("nomic"))
    from flex.compile.windows import in_parts, join_parts, parts_of
    parted = in_parts(conn)
    long_apart = long_apart and not parted      # such texts are notes, none of them huge
    short_only = f"AND length(content) <= {LONG_TEXT_CHARS} " if long_apart else ""
    from flex.compile.embed import embedding_order
    groups = embedding_order(conn)
    group = next(groups, None)
    # Use embedder's preferred batch size if it exposes one (e.g. NomicEmbedder=64)
    if embedder is not None and hasattr(embedder, '_batch_size'):
        batch_size = embedder._batch_size
    done = 0
    t0 = time.time()
    _rate: float | None = None   # measured chunks/s (EMA); sizes batches to the deadline

    # The full count scans every NULL row; only pay for it when someone reports it.
    total = 0
    if progress_cb or not quiet:
        total = conn.execute(
            "SELECT count(*) FROM _raw_chunks WHERE embedding IS NULL AND content IS NOT NULL"
        ).fetchone()[0]
        # Bounded calls report against the selected work allowance, not the
        # global backlog — a capped sweep must never claim it will finish the
        # whole backlog in this call.
        if max_chunks is not None:
            total = min(total, max_chunks)

    if progress_cb:
        progress_cb(0, total)

    while group is not None:
        if max_chunks is not None and done >= max_chunks:
            break
        if deadline is not None and time.time() >= deadline:
            break

        limit = batch_size
        if max_chunks is not None:
            limit = min(limit, max_chunks - done)
            if limit <= 0:
                break

        # Size the batch to the time LEFT, not to a constant.
        #
        # The deadline is only tested here, between batches — so batch_size is the
        # granularity of the bound, and a batch that overruns cannot be stopped.
        # Per-chunk cost varies a lot with sequence length, so a fixed batch can
        # run far past the budget. Measure the rate and take only what fits.
        if deadline is not None:
            _left = deadline - time.time()
            if _left <= 0:
                break
            if _rate is None:
                # No estimate yet, and the first batch cannot be sized by a rate it
                # has not measured. A full batch here can overrun the whole budget
                # before learning anything. Probe small, then adapt: the seeding
                # batch is the one cost this bound cannot avoid, so make it the
                # cheapest one.
                limit = min(limit, _EMBED_PROBE_BATCH)
            else:
                _fits = int(_rate * _left)
                if _fits < 1:
                    break      # not even one chunk fits: yield, resume next tick
                limit = min(limit, _fits)

        # The WHERE must match idx_raw_chunks_null_embedding exactly (see
        # lifecycle_jobs._semantic) for the planner to use the partial index.
        rows = conn.execute(f"""
            SELECT id, content FROM _raw_chunks
            WHERE embedding IS NULL AND content IS NOT NULL {short_only}
              AND {group[0]}
            ORDER BY timestamp DESC
            LIMIT ?
        """, (*group[1], limit)).fetchall()

        if not rows:
            # The short texts of this group are done: its long ones, then the next.
            if long_apart:
                done += _embed_long_texts(conn, deadline, *group, tally=tally)
            group = next(groups, None)
            continue

        cut = [parts_of(r[1]) if parted else [r[1]] for r in rows]
        texts = [part for parts in cut for part in parts]
        _batch_t0 = time.time()
        if _enc is not None:
            from flex.compile.windows import embed_with_windows
            embeddings, _windows = embed_with_windows(_enc, texts)
        else:
            embeddings, _windows = _encode_for_cell(conn, texts, return_windows=True)
        if parted:
            embeddings, _windows = join_parts(cut, embeddings, _windows)
        _batch_s = time.time() - _batch_t0

        if _enc is None:
            # Stamp the contract after the encode, in the write transaction only.
            from flex.compile.embed import ensure_initial_vector_contract
            ensure_initial_vector_contract(conn)
        # Publish only into the row as selected: one replaced or embedded by
        # another writer during the encode keeps its own state.
        from flex.compile.windows import ensure_window_table, store_windows
        ensure_window_table(conn)
        _written = 0
        for emb, wins, r in zip(embeddings, _windows, rows):
            _upd = conn.execute(
                "UPDATE _raw_chunks SET embedding = ? "
                "WHERE id = ? AND embedding IS NULL AND content = ?",
                (serialize_f32(emb), r[0], r[1])).rowcount
            if _upd:
                store_windows(conn, r[0], wins)
                _written += _upd
                _count(tally, [r[1]])
        from flex.retrieve.vector_generation import bump_vector_generation
        bump_vector_generation(conn, "_raw_chunks")
        conn.commit()
        done += _written if _written is not None and _written >= 0 else len(rows)

        # Track throughput so the NEXT batch can be sized to the time left. EMA,
        # not last-batch: one atypically long chunk should bias the estimate, not
        # define it. Seeded from the first real batch — there is no useful prior.
        if _batch_s > 0:
            _observed = len(rows) / _batch_s
            _rate = _observed if _rate is None else (0.7 * _rate + 0.3 * _observed)

        if progress_cb:
            progress_cb(done, total)
        elif not quiet:
            elapsed = time.time() - t0
            rate = done / elapsed if elapsed > 0 else 0
            remaining = (total - done) / rate if rate > 0 else 0
            sys.stdout.write(
                f"\r  ~ {done:,}/{total:,} chunks embedded  ({rate:.0f}/s, ~{remaining:.0f}s left)    "
            )
            sys.stdout.flush()

    if not quiet and not progress_cb:
        elapsed = time.time() - t0
        if done > 0:
            rate = done / elapsed if elapsed > 0 else 0
            sys.stdout.write("\r" + " " * 70 + "\r")  # clear progress line
            print(f"  [ok] {done:,} chunks embedded in {elapsed:.0f}s ({rate:.0f}/s)")
    return done


def initial_backfill(conn, progress_cb=None, phase2_cb=None,
                     commit_every: int = 50, quiet_embed: bool = False,
                     embed_progress_cb=None, embedder_ref=None,
                     skip_embed: bool = False) -> dict:
    """Backfill all sessions with batched commits and progress.

    Decoupled two-phase approach:
      Phase 1 — parse all sessions, insert chunks with embedding=NULL (I/O bound)
      Phase 2 — batch embed all NULL chunks in one pass (CPU bound)

    Args:
        conn: Open SQLite connection to the cell.
        progress_cb: Optional callback(files_done, files_total, sessions, chunks, elapsed).
        phase2_cb: Optional callback(sessions, chunks, elapsed) fired just before Phase 2
                   begins — lets the caller stop the Phase 1 spinner and print a header.
        commit_every: Commit after this many sessions (default 50). Higher = fewer fsyncs,
                      faster on overlay2/Docker. All inserts use INSERT OR IGNORE so
                      re-parsing uncommitted sessions on crash is safe.
        skip_embed: If True, publish structural rows and leave Phase 2 as
                    durable semantic debt (or because the model is unavailable).

    Returns:
        dict with sessions, chunks, elapsed, embed_ok.
    """
    jsonls = list(CLAUDE_PROJECTS.rglob("*.jsonl"))

    # Skip already-indexed sessions — avoids re-parsing on resume after crash/cancel.
    already = {row[0] for row in conn.execute("SELECT source_id FROM _raw_sources").fetchall()}
    pending = [j for j in jsonls if j.stem not in already]
    total = len(pending)
    # Seed counters from existing cell so progress display is cumulative.
    sessions = len(already)
    chunks = conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
    t0 = time.time()

    # Phase 1: parse pending sessions without embedding
    for i, jsonl in enumerate(pending, 1):
        session_id = jsonl.stem
        try:
            count = sync_session_messages(session_id, conn, skip_embed=True)
            if count > 0:
                chunks += count
                sessions += 1
        except Exception as e:
            print(f"[init] Error syncing {session_id[:8]}: {e}", file=sys.stderr)

        # Batch commits: amortise fsync cost across N sessions.
        # Safe because all inserts are INSERT OR IGNORE — re-parse on crash is idempotent.
        if i % commit_every == 0 or i == total:
            conn.commit()

        if progress_cb:
            progress_cb(i, total, sessions, chunks, time.time() - t0)

    # Phase 2: batch embed all NULL-embedding chunks (non-fatal)
    embed_ok = True
    if phase2_cb:
        phase2_cb(sessions, chunks, time.time() - t0)

    if skip_embed:
        embed_ok = False
    else:
        try:
            _embedder = embedder_ref[0] if embedder_ref is not None else None
            _batch_embed_chunks(conn, quiet=quiet_embed, progress_cb=embed_progress_cb,
                                embedder=_embedder)
        except Exception as e:
            print(f"[init] Embedding failed: {e}", file=sys.stderr)
            print("[init] Chunks saved. vec_ops disabled until re-embedded.", file=sys.stderr)
            conn.commit()  # persist whatever embeds landed
            embed_ok = False

    return {'sessions': sessions, 'chunks': chunks, 'elapsed': time.time() - t0,
            'embed_ok': embed_ok}


def ensure_raw_entries(conn: sqlite3.Connection) -> None:
    """Create the table that keeps every line of a Claude Code session file."""
    new = conn.execute("SELECT 1 FROM sqlite_master WHERE name = '_raw_entries'").fetchone() is None
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _raw_entries (
            source_id TEXT NOT NULL,
            line_number INTEGER NOT NULL,
            entry_type TEXT,
            entry_uuid TEXT,
            parent_uuid TEXT,
            timestamp INTEGER,
            content TEXT NOT NULL,
            PRIMARY KEY (source_id, line_number)
        )""")
    from flex.modules.claude_code.manage.repeats import ensure as ensure_repeats
    ensure_repeats(conn)
    ensure_session_files(conn)
    # Only with a new table: on a full one the build holds the write lock for
    # minutes, and is run by hand (manage/index_raw_entries.py).
    if new:
        from flex.modules.claude_code.manage.index_raw_entries import INDEX_SQL
        conn.execute(INDEX_SQL)


def scan_beside_sessions(conn: sqlite3.Connection, deadline: float | None = None) -> dict:
    """What Claude Code wrote beside its session files, in every home it uses."""
    return scan_session_files(conn, [CLAUDE_PROJECTS.parent, *other_claude_homes()], deadline)


def install_native_views(conn: sqlite3.Connection, force: bool = False) -> bool:
    """Install the views over Claude Code's own records when a file of theirs
    is newer than their last install. Logged under its own operation name, so
    the install_views cutoff above is not moved. Returns whether it installed."""
    if not _NATIVE_VIEW_DIR.exists():
        return False
    # Only a database that keeps Claude Code's lines; codex and pi
    # share claude_code's other views and must not get these.
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_raw_entries'"
    ).fetchone():
        return False
    from flex.core import ensure_ops_table
    from flex.modules.claude_code.manage.repeats import ensure as ensure_repeats
    ensure_ops_table(conn)
    from flex.modules.claude_code.manage.speaker import fill as fill_speaker
    ensure_repeats(conn)  # transcript and tool_uses read it
    fill_speaker(conn)    # transcript reads it, so it is whole before the view is
    row = conn.execute(
        "SELECT MAX(timestamp) FROM _ops WHERE operation = 'install_native_views'"
    ).fetchone()
    last_install = row[0] if row and row[0] else 0
    files, queries = sorted(_NATIVE_VIEW_DIR.glob('*.sql')), _NATIVE_VIEW_DIR.with_name('native-presets')
    if not files or not (force or any(f.stat().st_mtime > last_install for f in [*files, *queries.glob('*.sql')])):
        return False
    install_views(conn, _NATIVE_VIEW_DIR, prepare_provider_state=False, record_operation=False)
    from flex.registry import FLEX_HOME
    if (own := FLEX_HOME / 'views' / 'claude_code').is_dir():       # a computer's own views go on top
        install_views(conn, own, prepare_provider_state=False, record_operation=False)
    conn.commit()
    from flex.manage.install_presets import install_native_presets
    install_native_presets(conn, queries)
    log_op(conn, 'install_native_views', '_views',
           params={'views': [f.stem for f in files], 'source_dir': str(_NATIVE_VIEW_DIR)},
           rows_affected=len(files), source='worker.py')
    conn.commit()
    print(f"[worker] Installed native views from {_NATIVE_VIEW_DIR}", file=sys.stderr)
    return True


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--daemon", action="store_true", help="Run as daemon")
    parser.add_argument("--interval", type=int, default=2, help="Scan interval")
    args = parser.parse_args()

    if args.daemon:
        # Retired provider daemon spelling delegates to the single owner and
        # its FLEX_HOME instance lock; it cannot launch a second aggregate loop.
        from flex.daemon import main
        sys.argv = [sys.argv[0], "--no-refresh", "--no-background",
                    "--interval", str(args.interval)]
        main()
    else:
        from flex.lifecycle_jobs import execute_job
        try:
            stats = execute_job('claude_code')
        except Exception as exc:
            print(f"[worker] {exc}", file=sys.stderr)
            sys.exit(1)
        print(f"[worker] Done: {stats}")
        sys.exit(75 if stats.get('deferred') else 0)
