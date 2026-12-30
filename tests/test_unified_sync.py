"""
Tests for the unified write path (sync_session_messages).

Verifies: tool_ops extraction, thinking blocks, file-history-snapshots,
is_sidechain, entry_uuid, single ID format, no truncation, tool-only chunks,
idempotency, stat-scan compatibility wrapper.
"""

import json
import sqlite3
import struct
import tempfile
import os
import pytest
from pathlib import Path


def _can_import():
    try:
        import flex.modules.claude_code.compile.worker
        return True
    except ImportError:
        return False


pytestmark = [
    pytest.mark.skipif(not _can_import(), reason="flex not importable"),
    pytest.mark.unit,
    pytest.mark.sync,
]

from flex.onnx.embed import STORE_DIM

EMBED_DIM = STORE_DIM


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _make_embedding(dim=EMBED_DIM):
    return struct.pack(f'{dim}f', *([0.1] * dim))


def _make_cell(tmp_path):
    """Create a minimal chunk-atom cell for testing sync."""
    db_path = tmp_path / "test.db"
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE _raw_chunks (
            id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER
        );
        CREATE TABLE _raw_sources (
            source_id TEXT PRIMARY KEY, source TEXT, project TEXT,
            git_root TEXT, start_time INTEGER, primary_cwd TEXT,
            message_count INTEGER DEFAULT 0, episode_count INTEGER DEFAULT 0,
            fork_count INTEGER DEFAULT 0,
            end_time INTEGER, duration_minutes INTEGER,
            title TEXT, embedding BLOB
        );
        CREATE TABLE _edges_source (
            chunk_id TEXT NOT NULL, source_id TEXT NOT NULL,
            source_type TEXT DEFAULT 'claude-code', position INTEGER
        );
        CREATE TABLE _types_message (
            chunk_id TEXT PRIMARY KEY, type TEXT, role TEXT,
            chunk_number INTEGER, parent_uuid TEXT,
            is_sidechain INTEGER, entry_uuid TEXT,
            branch_id INTEGER DEFAULT 0
        );
        CREATE TABLE _edges_tool_ops (
            chunk_id TEXT NOT NULL, tool_name TEXT, target_file TEXT,
            success INTEGER, cwd TEXT, git_branch TEXT
        );
        CREATE TABLE _edges_delegations (
            id INTEGER PRIMARY KEY, chunk_id TEXT, child_session_id TEXT,
            agent_type TEXT, created_at INTEGER, parent_source_id TEXT
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_deleg_chunk_child
            ON _edges_delegations(chunk_id, child_session_id);
        CREATE TABLE _edges_soft_ops (
            id INTEGER PRIMARY KEY, chunk_id TEXT, file_path TEXT,
            file_uuid TEXT, inferred_op TEXT, confidence TEXT
        );
        CREATE TABLE _raw_content (
            hash TEXT PRIMARY KEY, content TEXT NOT NULL,
            tool_name TEXT, byte_length INTEGER, first_seen INTEGER
        );
        CREATE TABLE _edges_raw_content (
            chunk_id TEXT NOT NULL, content_hash TEXT NOT NULL,
            PRIMARY KEY (chunk_id, content_hash)
        );
        CREATE TABLE _file_body_index (
            target_file TEXT PRIMARY KEY,
            content_hash TEXT NOT NULL,
            parent_chunk_id TEXT NOT NULL,
            chunk_count INTEGER,
            updated_at INTEGER
        );
        CREATE TABLE _types_file_body (
            chunk_id TEXT PRIMARY KEY,
            target_file TEXT NOT NULL,
            title TEXT,
            position INTEGER
        );
        CREATE TABLE _types_source_warmup (
            source_id TEXT PRIMARY KEY, is_warmup_only INTEGER
        );
    """)
    conn.commit()
    return conn


def _write_jsonl(tmp_path, session_id, entries):
    """Write JSONL entries to a mock session file."""
    # Create nested structure matching CLAUDE_PROJECTS glob
    session_dir = tmp_path / "claude" / "projects" / "test"
    session_dir.mkdir(parents=True, exist_ok=True)
    jsonl_path = session_dir / f"{session_id}.jsonl"
    with open(jsonl_path, 'w') as f:
        for entry in entries:
            f.write(json.dumps(entry) + '\n')
    return jsonl_path


# ─────────────────────────────────────────────────────────────────────────────
# Sample JSONL entries
# ─────────────────────────────────────────────────────────────────────────────

def _user_entry(text, uuid="uuid-001", sidechain=False):
    entry = {
        "type": "user",
        "uuid": uuid,
        "timestamp": "2026-02-19T15:00:00Z",
        "message": {"role": "user", "content": text},
        "cwd": "/home/test/projects/myapp",
        "parentUuid": "parent-001",
    }
    if sidechain:
        entry["isSidechain"] = True
    return entry


def _assistant_text_entry(text, uuid="uuid-002"):
    return {
        "type": "assistant",
        "uuid": uuid,
        "timestamp": "2026-02-19T15:01:00Z",
        "message": {"role": "assistant", "content": [
            {"type": "text", "text": text}
        ]},
        "cwd": "/home/test/projects/myapp",
    }


def _assistant_tool_entry(tools, text=None, uuid="uuid-003", thinking=None):
    """Build an assistant entry with tool_use items.

    tools: list of (tool_name, tool_input_dict) tuples
    """
    content_items = []
    if text:
        content_items.append({"type": "text", "text": text})
    if thinking:
        content_items.append({"type": "thinking", "thinking": thinking})
    for i, (name, inp) in enumerate(tools):
        content_items.append({
            "type": "tool_use",
            "id": f"toolu_{i:04d}",
            "name": name,
            "input": inp,
        })
        content_items.append({
            "type": "tool_result",
            "tool_use_id": f"toolu_{i:04d}",
            "content": f"Result of {name}",
        })
    entry = {
        "type": "assistant",
        "uuid": uuid,
        "timestamp": "2026-02-19T15:02:00Z",
        "message": {"role": "assistant", "content": content_items},
        "cwd": "/home/test/projects/myapp",
    }
    return entry


def _snapshot_entry():
    return {
        "type": "file-history-snapshot",
        "timestamp": "2026-02-19T15:03:00Z",
        "snapshot": {"/home/test/file.py": "old content here"},
        "messageId": "msg-001",
    }


# ─────────────────────────────────────────────────────────────────────────────
# Tests
# ─────────────────────────────────────────────────────────────────────────────

class TestSingleIDFormat:
    """All chunks from sync have {session}_{line_num} format."""

    def test_chunk_ids_are_session_linenum(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-aaa"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("Hello"),
            _assistant_text_entry("Hi there"),
        ])

        # Patch find_jsonl to return our test file
        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        # Disable SOMA
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        inserted = w.sync_session_messages(session_id, conn)
        assert inserted == 2

        chunk_ids = [r[0] for r in conn.execute("SELECT id FROM _raw_chunks").fetchall()]
        for cid in chunk_ids:
            assert cid.startswith(f"{session_id}_")
            parts = cid.split('_')
            # Last part should be a line number (integer)
            assert parts[-1].isdigit()


class TestNoTruncation:
    """Content is stored without truncation."""

    def test_long_content_not_truncated(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-bbb"
        long_text = "A" * 5000  # >2000 chars
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry(long_text),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        w.sync_session_messages(session_id, conn)
        content = conn.execute("SELECT content FROM _raw_chunks").fetchone()[0]
        assert len(content) == 5000


class TestToolOpsExtraction:
    """Tool_use items produce _edges_tool_ops rows."""

    def test_tool_ops_from_jsonl(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-ccc"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("read the file"),
            _assistant_tool_entry([
                ("Read", {"file_path": "/home/test/app.py"}),
                ("Grep", {"pattern": "def main", "path": "/home/test"}),
            ], text="Let me check"),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        w.sync_session_messages(session_id, conn)

        tool_ops = conn.execute(
            "SELECT chunk_id, tool_name, target_file FROM _edges_tool_ops ORDER BY tool_name"
        ).fetchall()
        assert len(tool_ops) == 2
        tools = {r[1] for r in tool_ops}
        assert tools == {'Read', 'Grep'}
        # Read should have target_file
        read_op = [r for r in tool_ops if r[1] == 'Read'][0]
        assert read_op[2] == '/home/test/app.py'


class TestToolOnlyChunks:
    """Assistant lines with tool_use but no text still produce chunks."""

    def test_tool_only_creates_chunk(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-ddd"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("do it"),
            _assistant_tool_entry([
                ("Write", {"file_path": "/tmp/test.py", "content": "print('hello')"}),
            ]),  # No text= argument → tool-only
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        inserted = w.sync_session_messages(session_id, conn)
        assert inserted == 2  # user + tool-only assistant

        # Tool-only chunk should have type='tool_call'
        tool_chunk = conn.execute(
            "SELECT type FROM _types_message WHERE type = 'tool_call'"
        ).fetchone()
        assert tool_chunk is not None

        # Content should contain tool info
        chunk_content = conn.execute(
            "SELECT rc.content FROM _raw_chunks rc "
            "JOIN _types_message tm ON rc.id = tm.chunk_id "
            "WHERE tm.type = 'tool_call'"
        ).fetchone()
        assert chunk_content is not None
        assert "Write" in chunk_content[0]


class TestThinkingBlocks:
    """Thinking content stored in _raw_content with _thinking discriminator."""

    def test_thinking_stored(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-eee"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("think about this"),
            _assistant_tool_entry(
                [("Read", {"file_path": "/tmp/x.py"})],
                text="Here's my analysis",
                thinking="I need to carefully consider the architecture...",
            ),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        w.sync_session_messages(session_id, conn)

        thinking = conn.execute(
            "SELECT content FROM _raw_content WHERE tool_name = '_thinking'"
        ).fetchone()
        assert thinking is not None
        assert "architecture" in thinking[0]


class TestFileHistorySnapshot:
    """file-history-snapshot entries go to _raw_content, no chunk created."""

    def test_snapshot_with_unresolved_message_id_is_skipped(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-fff"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("edit the file"),
            _snapshot_entry(),
            _assistant_text_entry("Done editing"),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        inserted = w.sync_session_messages(session_id, conn)
        # Only user + assistant text, not the snapshot
        assert inserted == 2

        assert conn.execute(
            "SELECT COUNT(*) FROM _raw_content WHERE tool_name = '_file_snapshot'"
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM _edges_raw_content erc "
            "LEFT JOIN _raw_chunks c ON c.id = erc.chunk_id "
            "WHERE c.id IS NULL"
        ).fetchone()[0] == 0

    def test_snapshot_content_anchors_to_resolved_owner_in_current_pass(
        self, tmp_path, monkeypatch
    ):
        conn = _make_cell(tmp_path)
        session_id = "test-session-snap-current"
        owner_uuid = "uuid-snap-current"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("edit the file", uuid=owner_uuid),
            {
                "type": "file-history-snapshot",
                "timestamp": "2026-02-19T15:03:00Z",
                "messageId": owner_uuid,
                "snapshot": {
                    "messageId": owner_uuid,
                    "trackedFileBackups": {},
                    "note": "current owner snapshot",
                },
            },
        ])

        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)

        inserted = w.sync_session_messages(session_id, conn)

        assert inserted == 1
        row = conn.execute(
            "SELECT erc.chunk_id, erc.role, rc.tool_name, rc.content "
            "FROM _edges_raw_content erc "
            "JOIN _raw_content rc ON rc.hash = erc.content_hash "
            "WHERE rc.tool_name = '_file_snapshot'"
        ).fetchone()
        assert row["chunk_id"] == f"{session_id}_1"
        assert row["role"] == "backup"
        assert "current owner snapshot" in row["content"]

    def test_snapshot_content_anchors_to_prior_synced_owner(
        self, tmp_path, monkeypatch
    ):
        conn = _make_cell(tmp_path)
        session_id = "test-session-snap-prior"
        owner_uuid = "uuid-snap-prior"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("edit the file", uuid=owner_uuid),
        ])

        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)

        assert w.sync_session_messages(session_id, conn) == 1
        conn.commit()

        jsonl_path.write_text(
            json.dumps(_user_entry("edit the file", uuid=owner_uuid)) + "\n" +
            json.dumps({
                "type": "file-history-snapshot",
                "timestamp": "2026-02-19T15:03:00Z",
                "messageId": owner_uuid,
                "snapshot": {
                    "messageId": owner_uuid,
                    "trackedFileBackups": {},
                    "note": "prior owner snapshot",
                },
            }) + "\n"
        )

        assert w.sync_session_messages(session_id, conn) == 0
        row = conn.execute(
            "SELECT erc.chunk_id, rc.content "
            "FROM _edges_raw_content erc "
            "JOIN _raw_content rc ON rc.hash = erc.content_hash "
            "WHERE rc.tool_name = '_file_snapshot'"
        ).fetchone()
        assert row["chunk_id"] == f"{session_id}_1"
        assert "prior owner snapshot" in row["content"]


class TestMetadataFields:
    """is_sidechain and entry_uuid populated on _types_message."""

    def test_sidechain_and_uuid(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-ggg"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("sidechain msg", uuid="uuid-sc", sidechain=True),
            _assistant_text_entry("response", uuid="uuid-resp"),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        w.sync_session_messages(session_id, conn)

        rows = conn.execute(
            "SELECT chunk_id, is_sidechain, entry_uuid FROM _types_message ORDER BY chunk_number"
        ).fetchall()
        assert len(rows) == 2

        # User entry is sidechain
        assert rows[0][1] == 1
        assert rows[0][2] == "uuid-sc"

        # Assistant entry is not sidechain
        assert rows[1][1] == 0
        assert rows[1][2] == "uuid-resp"


class TestIdempotency:
    """Calling sync twice on the same session produces same result."""

    def test_idempotent_sync(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-iii"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("first"),
            _assistant_text_entry("second"),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        first = w.sync_session_messages(session_id, conn)
        conn.commit()
        second = w.sync_session_messages(session_id, conn)

        assert first == 2
        assert second == 0  # Already synced

        count = conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
        assert count == 2


class TestToolContentBridge:
    """Tool content in _raw_content bridges to chunks via _edges_raw_content."""

    def test_tool_content_joinable(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-jjj"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("read it"),
            _assistant_tool_entry([
                ("Read", {"file_path": "/home/test/main.py"}),
            ], text="Reading the file"),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        w.sync_session_messages(session_id, conn)

        # The key test: tool_ops chunk_ids match raw_content chunk_ids
        ops_ids = {r[0] for r in conn.execute(
            "SELECT chunk_id FROM _edges_tool_ops"
        ).fetchall()}
        content_ids = {r[0] for r in conn.execute(
            "SELECT chunk_id FROM _edges_raw_content"
        ).fetchall()}
        # Tool ops chunks should have corresponding content entries
        assert ops_ids.issubset(content_ids)

    def test_tool_content_roles_and_ordinals_are_exact(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-roles"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            {
                "type": "assistant",
                "uuid": "uuid-bash-call",
                "timestamp": "2026-02-19T15:02:00Z",
                "message": {"role": "assistant", "content": [
                    {"type": "text", "text": "Running command"},
                    {
                        "type": "tool_use",
                        "id": "toolu_0000",
                        "name": "Bash",
                        "input": {"command": "printf hello"},
                    },
                ]},
                "cwd": "/home/test/projects/myapp",
            },
            {
                "type": "user",
                "uuid": "uuid-result",
                "timestamp": "2026-02-19T15:03:00Z",
                "message": {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": "toolu_0000",
                        "content": "hello from stdout",
                    }],
                },
                "cwd": "/home/test/projects/myapp",
            },
        ])

        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)

        w.sync_session_messages(session_id, conn)

        rows = conn.execute(
            "SELECT erc.ordinal, erc.role, rc.tool_name, rc.content "
            "FROM _edges_raw_content erc "
            "JOIN _raw_content rc ON rc.hash = erc.content_hash "
            "WHERE erc.chunk_id = ? "
            "ORDER BY erc.ordinal",
            (f"{session_id}_1:1",),   # beside text the call has an id of its own
        ).fetchall()

        assert [(r["ordinal"], r["role"], r["tool_name"]) for r in rows] == [
            (0, "input", "Bash"),
            (1, "output", "Bash"),
        ]
        assert rows[0]["content"] == '{"command": "printf hello"}'
        assert rows[1]["content"] == "hello from stdout"
        assert conn.execute(
            "SELECT COUNT(*) FROM _edges_raw_content erc "
            "LEFT JOIN _raw_chunks c ON c.id = erc.chunk_id "
            "WHERE c.id IS NULL"
        ).fetchone()[0] == 0

    def test_read_result_file_body_subchunks_use_existing_tool_parent(
        self, tmp_path, monkeypatch
    ):
        conn = _make_cell(tmp_path)
        session_id = "test-session-read-fb"
        body = "\n".join(f"{i}\tprint('line {i}')" for i in range(1, 120))
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            {
                "type": "assistant",
                "uuid": "uuid-read-call",
                "timestamp": "2026-02-19T15:02:00Z",
                "message": {"role": "assistant", "content": [{
                    "type": "tool_use",
                    "id": "toolu_read",
                    "name": "Read",
                    "input": {"file_path": "/home/test/main.py"},
                }]},
                "cwd": "/home/test/projects/myapp",
            },
            {
                "type": "user",
                "uuid": "uuid-read-result",
                "timestamp": "2026-02-19T15:03:00Z",
                "message": {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": "toolu_read",
                        "content": body,
                    }],
                },
                "cwd": "/home/test/projects/myapp",
            },
        ])

        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)

        w.sync_session_messages(session_id, conn, skip_embed=True)

        parent = conn.execute(
            "SELECT parent_chunk_id FROM _file_body_index WHERE target_file = ?",
            ("/home/test/main.py",),
        ).fetchone()
        assert parent is not None
        assert parent["parent_chunk_id"] == f"{session_id}_1"
        assert conn.execute(
            "SELECT COUNT(*) FROM _types_file_body WHERE chunk_id GLOB ?",
            (f"{session_id}_1:fb:*",),
        ).fetchone()[0] > 0
        assert conn.execute(
            "SELECT COUNT(*) FROM _types_file_body WHERE chunk_id GLOB ?",
            (f"{session_id}_2:fb:*",),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM _types_file_body fb "
            "LEFT JOIN _raw_chunks c ON c.id = fb.chunk_id "
            "WHERE c.id IS NULL"
        ).fetchone()[0] == 0


class TestProcessEventDeleted:
    """process_event no longer exists."""

    def test_no_process_event(self):
        import flex.modules.claude_code.compile.worker as w
        assert not hasattr(w, 'process_event')


class TestOldBlobHashFromSnapshot:
    """file-history-snapshot backup files produce old_blob_hash on SOMA edges."""

    def test_snapshot_populates_old_blob_hash(self, tmp_path, monkeypatch):
        import hashlib
        conn = _make_cell(tmp_path)
        session_id = "test-session-snap"
        target_file = "/home/test/projects/myapp/main.py"
        assistant_uuid = "assist-uuid-snap"
        backup_name = "abc123@v1"

        # Create file-history backup on disk
        fh_dir = tmp_path / ".claude" / "file-history" / session_id
        fh_dir.mkdir(parents=True)
        backup_content = b"def hello():\n    return 'world'\n"
        (fh_dir / backup_name).write_bytes(backup_content)

        # Expected git blob hash
        header = f"blob {len(backup_content)}\0".encode()
        expected_hash = hashlib.sha1(header + backup_content).hexdigest()

        # Build JSONL with snapshot → assistant Edit
        entries = [
            _user_entry("edit the file"),
            {
                "type": "file-history-snapshot",
                "messageId": assistant_uuid,
                "timestamp": "2026-02-19T15:02:00Z",
                "snapshot": {
                    "messageId": assistant_uuid,
                    "trackedFileBackups": {
                        target_file: {
                            "backupFileName": backup_name,
                            "version": 1,
                            "backupTime": "2026-02-19T15:02:00Z",
                        }
                    },
                    "timestamp": "2026-02-19T15:02:00Z",
                },
            },
            _assistant_tool_entry(
                [("Edit", {"file_path": target_file, "old_string": "x", "new_string": "y"})],
                uuid=assistant_uuid,
            ),
        ]
        jsonl_path = _write_jsonl(tmp_path, session_id, entries)

        import flex.modules.claude_code.compile.worker as w
        from pathlib import Path
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(Path, 'home', classmethod(lambda cls: tmp_path))

        # Mock SOMA: capture enrichment dicts to verify old_blob_hash
        captured = []

        def mock_enrich(chunk):
            return chunk  # pass through

        def mock_insert(conn, chunk):
            captured.append(dict(chunk))

        monkeypatch.setattr(w, 'soma_enrich', mock_enrich)
        monkeypatch.setattr(w, 'soma_insert_edges', mock_insert)

        w.sync_session_messages(session_id, conn)

        # Verify old_blob_hash was set from backup file
        edits = [c for c in captured if c.get('old_blob_hash')]
        assert len(edits) >= 1
        assert edits[0]['old_blob_hash'] == expected_hash

    def test_snapshot_update_merges(self, tmp_path, monkeypatch):
        """isSnapshotUpdate=True snapshots merge file hashes."""
        conn = _make_cell(tmp_path)
        session_id = "test-session-merge"
        assistant_uuid = "assist-uuid-merge"
        file_a = "/home/test/a.py"
        file_b = "/home/test/b.py"

        fh_dir = tmp_path / ".claude" / "file-history" / session_id
        fh_dir.mkdir(parents=True)
        (fh_dir / "aaa@v1").write_bytes(b"content a")
        (fh_dir / "bbb@v1").write_bytes(b"content b")

        entries = [
            _user_entry("edit both"),
            {
                "type": "file-history-snapshot",
                "messageId": assistant_uuid,
                "timestamp": "2026-02-19T15:02:00Z",
                "snapshot": {
                    "messageId": assistant_uuid,
                    "trackedFileBackups": {
                        file_a: {"backupFileName": "aaa@v1", "version": 1, "backupTime": "..."},
                    },
                    "timestamp": "2026-02-19T15:02:00Z",
                },
            },
            {
                "type": "file-history-snapshot",
                "messageId": assistant_uuid,
                "isSnapshotUpdate": True,
                "timestamp": "2026-02-19T15:02:01Z",
                "snapshot": {
                    "messageId": assistant_uuid,
                    "trackedFileBackups": {
                        file_b: {"backupFileName": "bbb@v1", "version": 1, "backupTime": "..."},
                    },
                    "timestamp": "2026-02-19T15:02:01Z",
                },
            },
            _assistant_tool_entry(
                [
                    ("Edit", {"file_path": file_a, "old_string": "x", "new_string": "y"}),
                    ("Edit", {"file_path": file_b, "old_string": "x", "new_string": "y"}),
                ],
                uuid=assistant_uuid,
            ),
        ]
        jsonl_path = _write_jsonl(tmp_path, session_id, entries)

        import flex.modules.claude_code.compile.worker as w
        from pathlib import Path
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(Path, 'home', classmethod(lambda cls: tmp_path))

        captured = []
        monkeypatch.setattr(w, 'soma_enrich', lambda chunk: chunk)
        monkeypatch.setattr(w, 'soma_insert_edges', lambda conn, chunk: captured.append(dict(chunk)))

        w.sync_session_messages(session_id, conn)

        # Both files should have old_blob_hash
        hashes = [c for c in captured if c.get('old_blob_hash')]
        assert len(hashes) >= 2


class TestProgressAndSystemSkipped:
    """progress and system entries produce no chunks."""

    def test_progress_skipped(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-kkk"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("hello"),
            {"type": "progress", "content": "streaming..."},
            {"type": "system", "subtype": "init", "duration": 5},
            _assistant_text_entry("done"),
        ])

        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
        monkeypatch.setattr(w, 'soma_enrich', None)
        monkeypatch.setattr(w, 'soma_insert_edges', None)

        inserted = w.sync_session_messages(session_id, conn)
        # Only user + assistant, not progress or system
        assert inserted == 2


# ─────────────────────────────────────────────────────────────────────────────
# sync_session_paths — path-targeted event-driven sync, and its shared
# primitive with scan_sessions() (the reconciliation route).
# ─────────────────────────────────────────────────────────────────────────────

def _patch_common(monkeypatch, w, jsonl_path, session_id):
    monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)
    monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * EMBED_DIM for _ in texts])
    monkeypatch.setattr(w, 'serialize_f32', lambda v: _make_embedding())
    monkeypatch.setattr(w, 'soma_enrich', None)
    monkeypatch.setattr(w, 'soma_insert_edges', None)


class TestSyncSessionPathsBasic:
    """Path-targeted sync inserts chunks and returns the documented shape."""

    def test_sync_new_session_via_path(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-path-a"
        jsonl_path = _write_jsonl(tmp_path, session_id, [
            _user_entry("hello"), _assistant_text_entry("hi"),
        ])
        import flex.modules.claude_code.compile.worker as w
        from flex.envelope import install_envelope
        _patch_common(monkeypatch, w, jsonl_path, session_id)
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', jsonl_path.parent.parent.parent)
        install_envelope(conn, tree=False)

        stats = w.sync_session_paths(conn, [jsonl_path], {}, {})
        assert stats == {'synced': 1, 'chunks': 2, 'failed': 0}
        count = conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
        assert count == 2
        assert conn.execute(
            "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
        ).fetchone()[0] == 2
        assert conn.execute(
            "SELECT COUNT(*) FROM chunks_fts WHERE chunks_fts MATCH 'hello'"
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM _edges_source WHERE source_id=?",
            (session_id,),
        ).fetchone()[0] == 2

    def test_duplicate_event_is_idempotent(self, tmp_path, monkeypatch):
        """Two invalidations for an unchanged file only sync once."""
        conn = _make_cell(tmp_path)
        session_id = "test-session-path-b"
        jsonl_path = _write_jsonl(tmp_path, session_id, [_user_entry("hello")])
        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', jsonl_path.parent.parent.parent)

        size_cache, error_cache = {}, {}
        first = w.sync_session_paths(conn, [jsonl_path], size_cache, error_cache)
        conn.commit()
        second = w.sync_session_paths(conn, [jsonl_path], size_cache, error_cache)

        assert first['synced'] == 1
        assert second == {'synced': 0, 'chunks': 0, 'failed': 0}

    def test_rejects_path_outside_claude_root(self, tmp_path, monkeypatch):
        """A forged invalidation pointing outside CLAUDE_PROJECTS is rejected."""
        conn = _make_cell(tmp_path)
        session_id = "test-session-path-c"
        jsonl_path = _write_jsonl(tmp_path, session_id, [_user_entry("hello")])
        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)
        # CLAUDE_PROJECTS points elsewhere — jsonl_path is outside it.
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', tmp_path / "somewhere-else")
        (tmp_path / "somewhere-else").mkdir()

        stats = w.sync_session_paths(conn, [jsonl_path], {}, {})
        assert stats == {'synced': 0, 'chunks': 0, 'failed': 0}
        assert conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0] == 0

    def test_rejects_non_jsonl_suffix(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', tmp_path)
        bogus = tmp_path / "notes.txt"
        bogus.write_text("not a session")

        stats = w.sync_session_paths(conn, [bogus], {}, {})
        assert stats == {'synced': 0, 'chunks': 0, 'failed': 0}

    def test_rejects_symlink(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-path-d"
        jsonl_path = _write_jsonl(tmp_path, session_id, [_user_entry("hello")])
        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', jsonl_path.parent.parent.parent)

        link = jsonl_path.parent / "link.jsonl"
        link.symlink_to(jsonl_path)

        stats = w.sync_session_paths(conn, [link], {}, {})
        assert stats == {'synced': 0, 'chunks': 0, 'failed': 0}

    def test_deleted_path_skipped_without_error(self, tmp_path, monkeypatch):
        """A path deleted between invalidation and drain is skipped, not fatal."""
        conn = _make_cell(tmp_path)
        import flex.modules.claude_code.compile.worker as w
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', tmp_path)
        gone = tmp_path / "gone.jsonl"  # never created

        stats = w.sync_session_paths(conn, [gone], {}, {})
        assert stats == {'synced': 0, 'chunks': 0, 'failed': 0}


class TestSharedPrimitiveWithReconciliation:
    """sync_session_paths (event route) and scan_sessions (reconciliation
    route) share size-cache and error-backoff state identically."""

    def test_size_cache_shared_between_event_and_reconcile_routes(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-shared-a"
        jsonl_path = _write_jsonl(tmp_path, session_id, [_user_entry("hello")])
        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)
        claude_root = jsonl_path.parent.parent.parent
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', claude_root)

        size_cache, error_cache = {}, {}
        # Event route syncs it first.
        stats = w.sync_session_paths(conn, [jsonl_path], size_cache, error_cache)
        conn.commit()
        assert stats['synced'] == 1

        # Reconciliation route (full-tree scan) must see it as unchanged —
        # same size cache, no re-sync of untouched content.
        recon_stats = w.scan_sessions(conn, size_cache, error_cache)
        assert recon_stats['synced'] == 0
        assert recon_stats['chunks'] == 0

    def test_error_backoff_shared_between_routes(self, tmp_path, monkeypatch):
        conn = _make_cell(tmp_path)
        session_id = "test-session-shared-b"
        jsonl_path = _write_jsonl(tmp_path, session_id, [_user_entry("hello")])
        import flex.modules.claude_code.compile.worker as w
        claude_root = jsonl_path.parent.parent.parent
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', claude_root)
        monkeypatch.setattr(w, 'find_jsonl', lambda sid: jsonl_path if sid == session_id else None)

        def _boom(sid, conn, skip_embed=False):
            raise RuntimeError("simulated sync failure")

        monkeypatch.setattr(w, 'sync_session_messages', _boom)

        size_cache, error_cache = {}, {}
        stats = w.sync_session_paths(conn, [jsonl_path], size_cache, error_cache)
        assert stats['failed'] == 1
        assert session_id in error_cache
        assert error_cache[session_id]['size'] == jsonl_path.stat().st_size

        # Reconciliation route respects the same backoff — still in the
        # retry window, so it must not attempt the failing session again.
        recon_stats = w.scan_sessions(conn, size_cache, error_cache)
        assert recon_stats['failed'] == 0  # skipped, not retried yet

    def test_reconciliation_repairs_after_backoff_window(self, tmp_path, monkeypatch):
        """Once the retry_after deadline passes, reconciliation retries and
        succeeds — recovering from a transient failure."""
        conn = _make_cell(tmp_path)
        session_id = "test-session-shared-c"
        jsonl_path = _write_jsonl(tmp_path, session_id, [_user_entry("hello")])
        import flex.modules.claude_code.compile.worker as w
        claude_root = jsonl_path.parent.parent.parent
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', claude_root)

        size_cache = {}
        error_cache = {
            session_id: {
                "size": jsonl_path.stat().st_size,
                "failures": 1,
                "retry_after": 0.0,  # already elapsed
            }
        }
        _patch_common(monkeypatch, w, jsonl_path, session_id)

        recon_stats = w.scan_sessions(conn, size_cache, error_cache)
        assert recon_stats['synced'] == 1
        assert session_id not in error_cache  # cleared on success


class TestPartialFinalRecord:
    """A JSONL's last line mid-write is never committed as a complete chunk."""

    def test_incomplete_final_line_not_counted_and_retried_on_next_write(
        self, tmp_path, monkeypatch
    ):
        conn = _make_cell(tmp_path)
        session_id = "test-session-partial"
        session_dir = tmp_path / "claude" / "projects" / "test"
        session_dir.mkdir(parents=True)
        jsonl_path = session_dir / f"{session_id}.jsonl"

        complete_entry = json.dumps(_user_entry("first line"))
        with open(jsonl_path, 'w') as f:
            f.write(complete_entry + '\n')
            f.write('{"type": "user", "uuid": "trunc')  # mid-write, no newline

        import flex.modules.claude_code.compile.worker as w
        _patch_common(monkeypatch, w, jsonl_path, session_id)
        monkeypatch.setattr(w, 'CLAUDE_PROJECTS', tmp_path / "claude" / "projects")

        stats = w.sync_session_paths(conn, [jsonl_path], {}, {})
        conn.commit()
        # Only the complete first line becomes a chunk; the partial second
        # line produces no chunk and is not marked as processed.
        assert stats['synced'] == 1
        assert stats['chunks'] == 1
        count = conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
        assert count == 1

        # Later write completes the second line (the real writer finishes
        # the record and appends the trailing newline) — it must still be
        # picked up, not permanently skipped because a partial version of
        # it was already "seen".
        second_entry = json.dumps(_assistant_text_entry("now complete"))
        jsonl_path.write_text(complete_entry + '\n' + second_entry + '\n')

        stats2 = w.sync_session_paths(conn, [jsonl_path], {}, {})
        assert stats2['synced'] == 1
        assert stats2['chunks'] == 1
        count2 = conn.execute("SELECT COUNT(*) FROM _raw_chunks").fetchone()[0]
        assert count2 == 2


# ─────────────────────────────────────────────────────────────────────────────
# _batch_embed_chunks — bounded per-call budget (max_chunks / deadline)
# ─────────────────────────────────────────────────────────────────────────────

def _make_embed_cell(tmp_path, n_null=10):
    """Minimal cell with N chunks whose embedding is NULL."""
    db_path = tmp_path / "embed.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, "
        "embedding BLOB, timestamp INTEGER)"
    )
    for i in range(n_null):
        conn.execute(
            "INSERT INTO _raw_chunks VALUES (?, ?, NULL, 0)",
            (f"c{i:03d}", f"content {i}"),
        )
    conn.commit()
    return conn


class TestBatchEmbedBounded:
    def test_explicit_nomic_tag_uses_shared_native_width_resolver(
        self, tmp_path, monkeypatch
    ):
        import flex.compile.embed as shared_embed
        import flex.modules.claude_code.compile.worker as w

        conn = _make_embed_cell(tmp_path, n_null=3)
        conn.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute(
            "INSERT INTO _meta VALUES ('vec:model', 'nomic-v1.5-fp32')"
        )
        conn.commit()

        def _doc(texts, **_kwargs):
            return [[0.1] * 768 for _ in texts]

        monkeypatch.setattr(
            shared_embed,
            '_resolve_ingest_target',
            lambda _db: (_doc, 768, 'nomic-v1.5-fp32'),
        )
        monkeypatch.setattr(
            w, 'encode', lambda _texts: pytest.fail('MiniLM path was used')
        )

        assert w._batch_embed_chunks(conn, quiet=True) == 3
        assert conn.execute(
            "SELECT DISTINCT length(embedding) FROM _raw_chunks"
        ).fetchall() == [(3072,)]

    def test_default_none_drains_full_backlog(self, tmp_path, monkeypatch):
        """A fresh cell declares its vector contract before first ingest."""
        import flex.compile.embed as shared_embed
        import flex.modules.claude_code.compile.worker as w
        conn = _make_embed_cell(tmp_path, n_null=25)
        conn.execute("CREATE TABLE _metadata (key TEXT PRIMARY KEY, value TEXT)")
        conn.commit()

        def _doc(texts, **_kwargs):
            return [[0.1] * 768 for _ in texts]

        monkeypatch.setattr(
            shared_embed, '_resolve_ingest_target',
            lambda _db: (_doc, 768, 'nomic-v1.5-fp32'),
        )
        monkeypatch.setattr(w, 'encode', lambda _texts: pytest.fail('MiniLM path was used'))

        done = w._batch_embed_chunks(conn, batch_size=10, quiet=True)

        assert done == 25
        assert conn.execute(
            "SELECT value FROM _metadata WHERE key='vec:model'"
        ).fetchone() == ('nomic-v1.5-fp32',)
        assert conn.execute(
            "SELECT value FROM _metadata WHERE key='vec:serve_dim'"
        ).fetchone() == ('256',)
        assert conn.execute(
            "SELECT DISTINCT length(embedding) FROM _raw_chunks"
        ).fetchall() == [(3072,)]
        remaining = conn.execute(
            "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
        ).fetchone()[0]
        assert remaining == 0

    def test_existing_untagged_vectors_stay_on_legacy_contract(self, tmp_path, monkeypatch):
        """A partially populated old cell must not become a mixed vector space."""
        import flex.modules.claude_code.compile.worker as w

        conn = _make_embed_cell(tmp_path, n_null=2)
        conn.execute("UPDATE _raw_chunks SET embedding = x'00000000' WHERE id = 'c000'")
        conn.commit()
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * 8 for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: b'x' * 32)

        assert w._batch_embed_chunks(conn, quiet=True) == 1
        assert conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='_metadata'"
        ).fetchone() is None

    def test_initial_contract_participates_in_caller_savepoint(self, tmp_path):
        """A failed publication cannot leave a contract without its vectors."""
        from flex.compile.embed import ensure_initial_vector_contract

        conn = _make_embed_cell(tmp_path, n_null=1)
        conn.execute("CREATE TABLE _metadata (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute("SAVEPOINT candidate")
        assert ensure_initial_vector_contract(conn) == "nomic-v1.5-fp32"
        conn.execute("ROLLBACK TO candidate")
        conn.execute("RELEASE candidate")

        assert conn.execute("SELECT * FROM _metadata").fetchall() == []

    def test_max_chunks_caps_a_single_call(self, tmp_path, monkeypatch):
        import flex.modules.claude_code.compile.worker as w
        conn = _make_embed_cell(tmp_path, n_null=25)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * 8 for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: b'x' * 32)

        done = w._batch_embed_chunks(conn, batch_size=10, quiet=True, max_chunks=7)

        assert done == 7
        remaining = conn.execute(
            "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
        ).fetchone()[0]
        assert remaining == 18

    def test_deadline_stops_mid_backlog(self, tmp_path, monkeypatch):
        import flex.modules.claude_code.compile.worker as w
        conn = _make_embed_cell(tmp_path, n_null=25)

        calls = {"n": 0}

        def _encode(texts):
            calls["n"] += 1
            return [[0.1] * 8 for _ in texts]

        monkeypatch.setattr(w, 'encode', _encode)
        monkeypatch.setattr(w, 'serialize_f32', lambda v: b'x' * 32)

        # Deadline already in the past — must stop before the first batch's
        # work, embedding at most one batch of progress rather than the
        # full backlog.
        done = w._batch_embed_chunks(
            conn, batch_size=5, quiet=True, deadline=w.time.time() - 1,
        )

        assert done == 0
        remaining = conn.execute(
            "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
        ).fetchone()[0]
        assert remaining == 25

    def test_repeated_bounded_calls_eventually_drain_backlog(self, tmp_path, monkeypatch):
        """The daemon's per-tick bounded sweep, called repeatedly, must still
        converge on a fully-embedded backlog — nothing gets permanently
        stuck just because one call was capped."""
        import flex.modules.claude_code.compile.worker as w
        conn = _make_embed_cell(tmp_path, n_null=25)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * 8 for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: b'x' * 32)

        total_done = 0
        for _ in range(10):  # 10 ticks * max_chunks=5 >= 25 backlog
            total_done += w._batch_embed_chunks(conn, batch_size=5, quiet=True, max_chunks=5)

        assert total_done == 25
        remaining = conn.execute(
            "SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL"
        ).fetchone()[0]
        assert remaining == 0

    def test_bounded_progress_report_does_not_overclaim_total_backlog(self, tmp_path, monkeypatch):
        """Progress reporting for a capped call must reflect the selected
        work allowance, not falsely claim the whole backlog will finish."""
        import flex.modules.claude_code.compile.worker as w
        conn = _make_embed_cell(tmp_path, n_null=25)
        monkeypatch.setattr(w, 'encode', lambda texts: [[0.1] * 8 for _ in texts])
        monkeypatch.setattr(w, 'serialize_f32', lambda v: b'x' * 32)

        seen_totals = []

        def _progress(done, total):
            seen_totals.append(total)

        w._batch_embed_chunks(conn, batch_size=5, max_chunks=5, progress_cb=_progress)

        assert seen_totals[0] == 5  # bounded allowance, not the 25-row global backlog
