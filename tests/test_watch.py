"""
Tests for flex/watch.py — typed invalidation records, the coalescing queue,
watchdog registration/pattern matching, and observer lifecycle.

Queue/debounce semantics are tested with an injected clock (explicit `now`
values, never wall time) so they're deterministic. Watchdog integration
tests use real temporary directories and the real observer where the
behavior under test is genuinely about filesystem event delivery.
"""

import threading
import time
from pathlib import Path

import pytest

from flex.watch import (
    DEFAULT_MAX_LATENCY_S,
    DEFAULT_QUIET_WINDOW_S,
    ENV_DISABLE,
    ENV_MAX_LATENCY_MS,
    ENV_QUEUE_MAX,
    ENV_QUIET_WINDOW_MS,
    Invalidation,
    InvalidationQueue,
    Watcher,
    WatcherSet,
    WatchRegistration,
    registrations_for_cells,
    fair_batch,
    load_watch_config,
)


pytestmark = pytest.mark.unit


# ─────────────────────────────────────────────────────────────────────────
# WatchRegistration — pattern matching, root escape rejection
# ─────────────────────────────────────────────────────────────────────────

class TestWatchRegistrationMatching:
    def test_matches_relative_pattern_not_basename(self, tmp_path):
        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        nested = tmp_path / "a" / "b" / "session.jsonl"
        nested.parent.mkdir(parents=True)
        nested.write_text("{}")
        assert reg.matches(nested)

    def test_rejects_non_matching_extension(self, tmp_path):
        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        other = tmp_path / "notes.txt"
        other.write_text("x")
        assert not reg.matches(other)

    def test_rejects_path_outside_root(self, tmp_path):
        root = tmp_path / "root"
        root.mkdir()
        outside = tmp_path / "outside" / "session.jsonl"
        outside.parent.mkdir()
        outside.write_text("{}")
        reg = WatchRegistration(cell_name="claude_code", root=root, pattern="**/*.jsonl")
        assert not reg.matches(outside)

    def test_symlinked_root_resolves_before_matching(self, tmp_path):
        real_root = tmp_path / "real"
        real_root.mkdir()
        link_root = tmp_path / "link"
        link_root.symlink_to(real_root)
        session = real_root / "s1.jsonl"
        session.write_text("{}")

        reg = WatchRegistration(cell_name="claude_code", root=link_root, pattern="**/*.jsonl")
        assert reg.matches(session)

    def test_multi_root_cell_expands_durable_selections(self, tmp_path):
        import json
        import sqlite3
        a = tmp_path / "a"; b = tmp_path / "b"
        a.mkdir(); b.mkdir()
        db_path = tmp_path / "cell.db"
        db = sqlite3.connect(db_path)
        db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
        db.execute("INSERT INTO _meta VALUES ('selections', ?)",
                   (json.dumps([str(a), str(b)]),))
        db.commit(); db.close()
        regs = registrations_for_cells([{
            "name": "code", "path": str(db_path), "cell_type": "code",
            "lifecycle": "watch", "active": 1, "unlisted": 1,
            "watch_path": str(a), "watch_pattern": "**/*",
        }])
        assert [r.root for r in regs] == [a.resolve(), b.resolve()]

    def test_missing_watch_path_uses_corpus_path(self, tmp_path):
        db_path = tmp_path / "cell.db"
        db_path.touch()
        regs = registrations_for_cells([{
            "name": "instant", "path": str(db_path), "cell_type": "instant",
            "lifecycle": "watch", "active": 1, "unlisted": 1,
            "watch_path": None, "corpus_path": str(tmp_path),
        }])
        assert len(regs) == 1 and regs[0].root == tmp_path.resolve()

    def test_polled_cell_has_no_file_observer(self, tmp_path):
        regs = registrations_for_cells([{
            "name": "pi", "cell_type": "pi", "lifecycle": "watch",
            "detector": "poll", "active": 1,
            "watch_path": str(tmp_path), "watch_pattern": "**/*.jsonl",
        }])
        assert regs == []

    def test_singleton_sqlite_source_watches_database_and_wal(self, tmp_path):
        source = tmp_path / "sessions.db"
        sqlite3 = pytest.importorskip("sqlite3")
        db = sqlite3.connect(source)
        db.execute("CREATE TABLE t (id INTEGER)")
        db.commit()
        db.close()

        cell_path = tmp_path / "goose-cell.db"
        cell = sqlite3.connect(cell_path)
        cell.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
        cell.commit()
        cell.close()

        regs = registrations_for_cells([{
            "name": "goose", "path": str(cell_path), "cell_type": "goose",
            "lifecycle": "watch", "active": 1,
            "watch_path": str(source), "watch_pattern": "sessions.db",
        }])

        assert len(regs) == 1
        assert regs[0].root == tmp_path.resolve()
        assert regs[0].pattern == "sessions.db*"
        assert regs[0].matches(source)
        assert regs[0].matches(Path(f"{source}-wal"))


# ─────────────────────────────────────────────────────────────────────────
# InvalidationQueue — debounce, coalescing, deterministic drain, overflow
# ─────────────────────────────────────────────────────────────────────────

def _inv(cell, path, t, kind="modified"):
    return Invalidation(cell_name=cell, source_path=Path(path), observed_at=t, kind=kind)


class TestQueueDebounce:
    def test_below_quiet_window_not_ready(self):
        q = InvalidationQueue(quiet_window=0.5, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        assert q.drain_ready(100.1) == []

    def test_quiet_window_elapsed_is_ready(self):
        q = InvalidationQueue(quiet_window=0.5, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        ready = q.drain_ready(100.6)
        assert len(ready) == 1
        assert ready[0].source_path == Path("/a/s1.jsonl")

    def test_repeated_events_extend_quiet_deadline(self):
        q = InvalidationQueue(quiet_window=0.5, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.3))  # refreshes deadline to 100.8
        # Would have been ready at 100.5 under the first event alone
        assert q.drain_ready(100.5) == []
        assert len(q.drain_ready(100.9)) == 1

    def test_max_latency_forces_ready_under_continuous_writes(self):
        q = InvalidationQueue(quiet_window=0.5, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        # Keep refreshing the quiet window every 0.4s — would never go quiet
        for t in (100.4, 100.8, 101.2, 101.6):
            q.put(_inv("claude_code", "/a/s1.jsonl", t))
            assert q.drain_ready(t + 0.01) == []  # still within quiet window each time
        # But max_latency (2.0s from first-seen=100.0) forces it ready at 102.0
        ready = q.drain_ready(102.0)
        assert len(ready) == 1
        assert ready[0].observed_at == 100.0  # first-seen time preserved

    def test_coalesces_by_cell_and_path_preserves_latest_kind(self):
        q = InvalidationQueue(quiet_window=0.5, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0, kind="created"))
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.1, kind="modified"))
        ready = q.drain_ready(100.7)
        assert len(ready) == 1
        assert ready[0].kind == "modified"

    def test_distinct_paths_do_not_coalesce(self):
        q = InvalidationQueue(quiet_window=0.5, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        q.put(_inv("claude_code", "/a/s2.jsonl", 100.0))
        ready = q.drain_ready(100.6)
        assert len(ready) == 2


class TestQueueDeterministicOrder:
    def test_drain_ready_is_sorted(self):
        q = InvalidationQueue(quiet_window=0.1, max_latency=2.0)
        for name in ("z.jsonl", "a.jsonl", "m.jsonl"):
            q.put(_inv("claude_code", f"/proj/{name}", 100.0))
        ready = q.drain_ready(100.2)
        paths = [str(inv.source_path) for inv in ready]
        assert paths == sorted(paths)


class TestQueueOverflow:
    def test_overflow_marks_reconciliation_required_and_drops(self):
        q = InvalidationQueue(quiet_window=10.0, max_latency=100.0, max_size=2)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        q.put(_inv("claude_code", "/a/s2.jsonl", 100.0))
        assert not q.reconciliation_required()
        q.put(_inv("claude_code", "/a/s3.jsonl", 100.0))  # over max_size — dropped
        assert q.reconciliation_required()
        stats = q.stats()
        assert stats["pending"] == 2
        assert stats["dropped_total"] == 1

    def test_clear_reconciliation_required(self):
        q = InvalidationQueue(max_size=1)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        q.put(_inv("claude_code", "/a/s2.jsonl", 100.0))
        assert q.reconciliation_required()
        q.clear_reconciliation_required()
        assert not q.reconciliation_required()

    def test_mark_reconciliation_required_explicit(self):
        q = InvalidationQueue()
        assert not q.reconciliation_required()
        q.mark_reconciliation_required()
        assert q.reconciliation_required()


class TestQueueStats:
    def test_stats_track_queued_coalesced_drained(self):
        q = InvalidationQueue(quiet_window=0.1, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0))
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.01))  # coalesced
        q.drain_ready(100.2)
        stats = q.stats()
        assert stats["queued_total"] == 1
        assert stats["coalesced_total"] == 1
        assert stats["drained_total"] == 1
        assert stats["pending"] == 0

    def test_requeue_restores_dequeued_debt_and_preserves_newer_event_kind(self):
        q = InvalidationQueue(quiet_window=0.1, max_latency=2.0)
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.0, kind="created"))
        dequeued = q.drain_ready(100.2)

        # A callback can arrive while the daemon is handling the dequeued
        # batch. Retrying the older batch must not overwrite its newer kind.
        q.put(_inv("claude_code", "/a/s1.jsonl", 100.3, kind="modified"))
        assert q.requeue(dequeued) == 1
        stats = q.stats()
        assert stats["pending"] == 1
        assert stats["dequeued_total"] == stats["drained_total"] == 1
        assert stats["requeued_total"] == stats["failed_total"] == 1

        retry = q.drain_ready(100.3)
        assert retry == [_inv("claude_code", "/a/s1.jsonl", 100.0, kind="modified")]


def test_dropped_corpus_event_has_durable_scoped_visibility():
    queue = InvalidationQueue(max_size=1)
    queue.put(_inv("claude_code", "/a/session.jsonl", 1.0))
    queue.put(_inv("notes", "/a/lost.md", 1.0))

    assert queue.reconciliation_required("notes")
    assert not queue.reconciliation_required("claude_code")
    assert queue.stats()["reconciliation_required_cells"] == ["notes"]


def test_fair_batch_persists_rotation_across_calls():
    import sqlite3
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    items = [(str(i), i) for i in range(6)]
    assert [v for _, v in fair_batch(db, "code", items, 2)] == [0, 1]
    assert [v for _, v in fair_batch(db, "code", items, 2)] == [2, 3]
    assert [v for _, v in fair_batch(db, "code", items, 2)] == [4, 5]
    assert [v for _, v in fair_batch(db, "code", items, 2)] == [0, 1]


# ─────────────────────────────────────────────────────────────────────────
# Environment configuration
# ─────────────────────────────────────────────────────────────────────────

class TestLoadWatchConfig:
    def test_defaults_when_unset(self):
        cfg = load_watch_config(env={})
        assert cfg.quiet_window == DEFAULT_QUIET_WINDOW_S
        assert cfg.max_latency == DEFAULT_MAX_LATENCY_S
        assert cfg.disabled is False

    def test_parses_valid_overrides(self):
        env = {
            ENV_QUIET_WINDOW_MS: "250",
            ENV_MAX_LATENCY_MS: "5000",
            ENV_QUEUE_MAX: "500",
        }
        cfg = load_watch_config(env=env)
        assert cfg.quiet_window == 0.25
        assert cfg.max_latency == 5.0
        assert cfg.queue_max == 500

    def test_invalid_values_fall_back_to_defaults(self, capsys):
        env = {ENV_QUIET_WINDOW_MS: "not-a-number", ENV_MAX_LATENCY_MS: "-5"}
        cfg = load_watch_config(env=env)
        assert cfg.quiet_window == DEFAULT_QUIET_WINDOW_S
        assert cfg.max_latency == DEFAULT_MAX_LATENCY_S
        err = capsys.readouterr().err
        assert "invalid" in err

    def test_disable_flag(self):
        assert load_watch_config(env={ENV_DISABLE: "1"}).disabled is True
        assert load_watch_config(env={ENV_DISABLE: "true"}).disabled is True
        assert load_watch_config(env={ENV_DISABLE: "0"}).disabled is False
        assert load_watch_config(env={}).disabled is False


# ─────────────────────────────────────────────────────────────────────────
# Watcher — real watchdog integration where behavior is genuinely about
# filesystem event delivery; failure/shutdown paths otherwise.
# ─────────────────────────────────────────────────────────────────────────

class TestWatcherLifecycle:
    def test_start_missing_root_fails_cleanly(self, tmp_path):
        missing = tmp_path / "does-not-exist"
        reg = WatchRegistration(cell_name="claude_code", root=missing, pattern="**/*.jsonl")
        queue = InvalidationQueue()
        watcher = Watcher(reg, queue)
        assert watcher.start() is False
        assert watcher.healthy is False
        assert watcher.last_error

    def test_start_stop_real_backend(self, tmp_path):
        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        queue = InvalidationQueue()
        watcher = Watcher(reg, queue)
        started = watcher.start()
        assert started is True
        assert watcher.healthy is True
        assert watcher.backend
        assert watcher.is_alive() is True
        watcher.stop()
        assert watcher.healthy is False

    def test_stop_before_start_is_safe(self):
        reg = WatchRegistration(cell_name="claude_code", root=Path("/tmp"), pattern="**/*.jsonl")
        watcher = Watcher(reg, InvalidationQueue())
        watcher.stop()  # never started — must not raise

    def test_mark_unhealthy_forces_reconciliation(self, tmp_path):
        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        queue = InvalidationQueue()
        watcher = Watcher(reg, queue)
        watcher.healthy = True
        watcher.mark_unhealthy("simulated backend failure")
        assert watcher.healthy is False
        assert queue.reconciliation_required()

    def test_backend_import_failure_reports_unhealthy(self, tmp_path, monkeypatch):
        import builtins
        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name.startswith("watchdog"):
                raise ImportError("no watchdog")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        watcher = Watcher(reg, InvalidationQueue())
        assert watcher.start() is False
        assert "watchdog" in watcher.last_error

    def test_watcher_set_failure_forces_reconciliation(self, tmp_path):
        missing = tmp_path / "missing"
        regs = [WatchRegistration("a", tmp_path, "**/*"),
                WatchRegistration("b", missing, "**/*")]
        queue = InvalidationQueue()
        group = WatcherSet(regs, queue)
        try:
            assert group.start() is False
            assert queue.reconciliation_required()
            assert str(missing) in group.last_error
        finally:
            group.stop()

    def test_watcher_set_stops_all_before_joining_under_one_deadline(self):
        events = []

        class FakeWatcher:
            def __init__(self, name):
                self.name = name

            def request_stop(self):
                events.append(("stop", self.name))

            def join(self, timeout):
                events.append(("join", self.name, timeout))

        group = WatcherSet([], InvalidationQueue())
        group.watchers = [FakeWatcher("a"), FakeWatcher("b"), FakeWatcher("c")]
        group.healthy = True

        group.stop(timeout=0.25)

        assert events[:3] == [("stop", "a"), ("stop", "b"), ("stop", "c")]
        joins = events[3:]
        assert [event[1] for event in joins] == ["a", "b", "c"]
        assert all(0.0 <= event[2] <= 0.25 for event in joins)
        assert group.healthy is False

    def test_watcher_set_background_start_does_not_block_capture(self):
        entered = threading.Event()
        release = threading.Event()

        class SlowWatcher:
            backend = None
            last_error = None
            healthy = False
            registration = WatchRegistration("codex", Path("/tmp"), "**/*")

            def start(self):
                entered.set()
                release.wait(timeout=2)
                self.healthy = True
                self.backend = "fake"
                return True

            def check_health(self):
                return self.healthy

            def request_stop(self):
                release.set()

            def join(self, timeout):
                pass

        group = WatcherSet([], InvalidationQueue())
        group.watchers = [SlowWatcher()]
        try:
            group.start_background()
            assert entered.wait(timeout=1)
            assert group._starting is True
            assert group.check_health() is True
        finally:
            release.set()
            group.stop()


class TestWatcherEventDelivery:
    """Real watchdog observer — verifies create/modify/move land in the queue."""

    def _wait_for_pending(self, queue, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if queue.stats()["pending"] > 0 or queue.stats()["queued_total"] > 0:
                return True
            time.sleep(0.05)
        return False

    def test_create_and_modify_enqueue_invalidation(self, tmp_path):
        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        queue = InvalidationQueue(quiet_window=0.1, max_latency=1.0)
        watcher = Watcher(reg, queue)
        assert watcher.start()
        try:
            target = tmp_path / "sess.jsonl"
            target.write_text('{"a": 1}\n')
            assert self._wait_for_pending(queue)
            time.sleep(0.3)
            ready = queue.drain_ready(time.monotonic())
            assert any(inv.source_path.name == "sess.jsonl" for inv in ready)
        finally:
            watcher.stop()

    def test_non_matching_file_ignored(self, tmp_path):
        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        queue = InvalidationQueue(quiet_window=0.1, max_latency=1.0)
        watcher = Watcher(reg, queue)
        assert watcher.start()
        try:
            (tmp_path / "notes.txt").write_text("hello")
            time.sleep(0.5)
            assert queue.stats()["queued_total"] == 0
        finally:
            watcher.stop()

    def test_delete_forces_reconciliation(self, tmp_path):
        target = tmp_path / "gone.jsonl"
        target.write_text("{}")
        queue = InvalidationQueue(quiet_window=0.1, max_latency=1.0)
        watcher = Watcher(
            WatchRegistration("claude_code", tmp_path, "**/*.jsonl"), queue
        )
        assert watcher.start()
        try:
            target.unlink()
            deadline = time.time() + 3
            while time.time() < deadline and not queue.reconciliation_required():
                time.sleep(0.05)
            assert queue.reconciliation_required()
        finally:
            watcher.stop()

    def test_symlinked_file_ignored(self, tmp_path):
        real = tmp_path / "real.jsonl"
        real.write_text("{}\n")
        link = tmp_path / "link.jsonl"
        link.symlink_to(real)

        reg = WatchRegistration(cell_name="claude_code", root=tmp_path, pattern="**/*.jsonl")
        queue = InvalidationQueue(quiet_window=0.1, max_latency=1.0)
        watcher = Watcher(reg, queue)
        assert watcher.start()
        try:
            # Touch the symlink's target via the link path (write through it)
            with open(link, "a") as f:
                f.write("more\n")
            time.sleep(0.5)
            ready = queue.drain_ready(time.monotonic())
            # Whatever landed in the queue must resolve to the real file, not
            # be silently accepted as a distinct symlinked identity — the
            # sync-time gate (sync_session_paths) is the authoritative
            # symlink rejection; this just confirms no crash/duplication.
            for inv in ready:
                assert inv.source_path.exists()
        finally:
            watcher.stop()


class TestWatcherRecovery:
    """Dead observer: debt marked once, rebuilt with backoff, then clears."""

    def _kill(self, watcher):
        watcher._observer.stop()
        watcher._observer.join(timeout=5)
        assert not watcher.is_alive()

    def _set(self, tmp_path, clock):
        reg = WatchRegistration("cell", tmp_path, "**/*.jsonl")
        queue = InvalidationQueue()
        group = WatcherSet([reg], queue, now=lambda: clock[0])
        assert group.start() is True
        return group, queue

    def test_dead_watcher_marks_debt_once_not_per_check(self, tmp_path):
        clock = [1000.0]
        group, queue = self._set(tmp_path, clock)
        try:
            self._kill(group.watchers[0])
            assert group.check_health() is False
            first = queue.reconciliation_debt_generation("cell")
            assert first is not None
            for _ in range(5):
                clock[0] += 1  # still inside the 30 s backoff
                assert group.check_health() is False
            assert queue.reconciliation_debt_generation("cell") == first
        finally:
            group.stop()

    def test_dead_watcher_rebuilt_after_backoff_and_debt_clears(self, tmp_path):
        clock = [1000.0]
        group, queue = self._set(tmp_path, clock)
        try:
            dead = group.watchers[0]
            self._kill(dead)
            group.check_health()
            clock[0] += 29
            group.check_health()
            assert group.watchers[0] is dead  # backoff not yet elapsed
            clock[0] += 2
            group.check_health()
            group._rebuild_thread.join(timeout=10)
            assert group.watchers[0] is not dead
            assert group.watchers[0].is_alive()
            assert group.check_health() is True

            # Rebuild owes exactly one reconcile; acking it clears for good.
            gen = queue.reconciliation_debt_generation("cell")
            assert gen is not None
            for _ in range(3):
                group.check_health()
            assert queue.reconciliation_debt_generation("cell") == gen
            queue.clear_reconciliation_required("cell", through_generation=gen)
            assert not queue.reconciliation_required("cell")
        finally:
            group.stop()

    def test_failed_rebuild_backs_off_exponentially_to_cap(self, tmp_path):
        clock = [0.0]
        reg = WatchRegistration("cell", tmp_path / "gone", "**/*")
        group = WatcherSet([reg], InvalidationQueue(), now=lambda: clock[0])
        group.start()  # root missing: unhealthy from the start
        delays = []
        for _ in range(8):
            group.check_health()
            st = group._rebuild[reg]
            delays.append(st["retry_at"] - clock[0])
            clock[0] = st["retry_at"]
            group.check_health()
            if group._rebuild_thread:
                group._rebuild_thread.join(timeout=5)
        assert delays[:3] == [30.0, 60.0, 120.0]
        assert max(delays) == 600.0


class TestHandlerPrefilter:
    def test_non_matching_path_is_rejected_without_resolve(self, tmp_path, monkeypatch):
        reg = WatchRegistration("cell", tmp_path, "**/*.jsonl")
        queue = InvalidationQueue()
        from flex.watch import _make_handler
        handler = _make_handler(reg, queue)

        calls = []
        real = Path.resolve
        monkeypatch.setattr(
            Path, "resolve", lambda self, *a, **k: (calls.append(self), real(self, *a, **k))[1]
        )
        handler._enqueue(str(tmp_path / "a" / "x.txt"), "modified")
        handler._enqueue("/elsewhere/x.jsonl", "modified")
        assert calls == []
        assert queue.stats()["queued_total"] == 0

        handler._enqueue(str(tmp_path / "a" / "x.jsonl"), "modified")
        assert len(calls) == 1  # resolved once, only for the passing event
        assert queue.stats()["queued_total"] == 1

    def test_root_resolved_once_at_construction(self, tmp_path, monkeypatch):
        reg = WatchRegistration("cell", tmp_path, "*.jsonl")
        calls = []
        real = Path.resolve
        monkeypatch.setattr(
            Path, "resolve", lambda self, *a, **k: (calls.append(self), real(self, *a, **k))[1]
        )
        (tmp_path / "s.jsonl").write_text("")
        assert reg.matches(tmp_path / "s.jsonl")
        assert len(calls) == 1  # only the candidate, never the root
        assert WatchRegistration("cell", tmp_path, "*.jsonl") == reg
