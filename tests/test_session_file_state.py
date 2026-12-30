"""A session file's synced size is kept in the cell, so a pass whose in-memory
size cache is empty, such as the lifecycle worker's reconcile, skips unchanged
files instead of syncing every one again."""
import json
import sqlite3


def _setup(tmp_path, monkeypatch, n=3):
    from flex.modules.claude_code.compile import worker as w

    root = tmp_path / "projects" / "-p"
    root.mkdir(parents=True)
    for i in range(n):
        (root / f"s{i}.jsonl").write_text(json.dumps({
            "type": "user", "uuid": f"u{i}", "timestamp": "2026-02-19T15:00:00Z", "cwd": "/p",
            "message": {"role": "user", "content": f"hello {i}"}}) + "\n")
    monkeypatch.setattr(w, "CLAUDE_PROJECTS", tmp_path / "projects")
    monkeypatch.setattr(w, "find_jsonl", lambda sid: root / f"{sid}.jsonl")
    monkeypatch.setattr(w, "soma_enrich", None)
    monkeypatch.setattr(w, "soma_insert_edges", None)
    monkeypatch.setattr(w, "_update_warmup", lambda conn, sid: None)
    conn = sqlite3.connect(tmp_path / "cc.db")
    w._ensure_core_tables(conn)
    w._ensure_content_tables(conn)
    return w, root, conn


def test_a_fresh_pass_skips_unchanged_files(tmp_path, monkeypatch):
    w, root, conn = _setup(tmp_path, monkeypatch)
    assert w.scan_sessions(conn, {}, {})["synced"] == 3

    calls = []
    real = w.sync_session_messages
    monkeypatch.setattr(w, "sync_session_messages", lambda sid, c, **k: (calls.append(sid), real(sid, c, **k))[1])
    assert w.scan_sessions(conn, {}, {})["synced"] == 0     # empty cache, as in a new process
    assert calls == []


def test_a_grown_file_is_synced_by_a_fresh_pass(tmp_path, monkeypatch):
    w, root, conn = _setup(tmp_path, monkeypatch)
    w.scan_sessions(conn, {}, {})
    with open(root / "s1.jsonl", "a") as f:
        f.write(json.dumps({"type": "user", "uuid": "u9", "timestamp": "2026-02-19T15:05:00Z",
                            "message": {"role": "user", "content": "later"}}) + "\n")
    stats = w.scan_sessions(conn, {}, {})
    assert stats["synced"] == 1
    assert conn.execute("SELECT COUNT(*) FROM _raw_chunks WHERE id = 's1_2'").fetchone()[0] == 1


def test_stored_size_survives_the_connection(tmp_path, monkeypatch):
    w, root, conn = _setup(tmp_path, monkeypatch)
    w.sync_session_paths(conn, [root / "s0.jsonl"], {}, {})
    conn.close()
    again = sqlite3.connect(tmp_path / "cc.db")
    size = again.execute("SELECT size FROM _session_file_state WHERE session_id = 's0'").fetchone()[0]
    assert size == (root / "s0.jsonl").stat().st_size
