import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest


pytestmark = pytest.mark.unit


def _make_cell_with_watch_health(tmp_path, payload=None):
    """Minimal cell db with a _meta table, optionally carrying a watch_health
    blob — mirrors what the worker daemon writes via _snapshot_watch_health().
    """
    path = tmp_path / "claude_code.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)")
    if payload is not None:
        conn.execute(
            "INSERT INTO _meta VALUES ('watch_health', ?)", (json.dumps(payload),)
        )
    conn.commit()
    conn.close()
    return path


class TestClaudeWatchState:
    def test_no_cell_returns_unknown_compatible_shape(self, tmp_path):
        from flex.health import claude_watch_state

        state = claude_watch_state(cell_path=tmp_path / "missing.db")
        assert state["known"] is False
        assert state["enabled"] is None

    def test_cell_without_watch_health_meta_returns_unknown(self, tmp_path):
        """Older worker / polling-only install — no watch_health key at all."""
        from flex.health import claude_watch_state

        path = _make_cell_with_watch_health(tmp_path, payload=None)
        state = claude_watch_state(cell_path=path)
        assert state["known"] is False

    def test_healthy_watcher_state_read_back(self, tmp_path):
        from flex.health import claude_watch_state

        path = _make_cell_with_watch_health(tmp_path, payload={
            "enabled": True,
            "healthy": True,
            "backend": "InotifyObserver",
            "last_error": None,
            "last_reconcile_ts": 1000.0,
            "reconciliation_required": False,
            "queue": {"pending": 0, "queued_total": 3, "coalesced_total": 1,
                      "drained_total": 3, "dropped_total": 0},
            "phase_durations_s": {"targeted_sync_s": 0.01},
            # A current snapshot: one older than ten minutes is reported stale.
            "updated_at": __import__("time").time(),
        })
        state = claude_watch_state(cell_path=path)
        assert state["known"] is True
        assert state["healthy"] is True
        assert state["backend"] == "InotifyObserver"


class TestWatcherSummary:
    def test_polling_when_no_telemetry(self, tmp_path):
        from flex.health import claude_watch_state, watcher_summary

        state = claude_watch_state(cell_path=tmp_path / "missing.db")
        summary = watcher_summary(state)
        assert summary["status"] == "polling"
        assert summary["enabled"] is False

    def test_polling_when_explicitly_disabled(self):
        from flex.health import watcher_summary

        state = {"known": True, "enabled": False, "healthy": None, "backend": None,
                 "last_error": None, "last_reconcile_ts": None,
                 "reconciliation_required": None, "queue": None,
                 "phase_durations_s": None, "updated_at": None}
        summary = watcher_summary(state)
        assert summary["status"] == "polling"
        assert summary["enabled"] is False

    def test_degraded_when_backend_unhealthy(self):
        from flex.health import watcher_summary

        state = {"known": True, "enabled": True, "healthy": False, "backend": None,
                 "last_error": "watchdog not installed", "last_reconcile_ts": 1000.0,
                 "reconciliation_required": True, "queue": {"pending": 2},
                 "phase_durations_s": {}, "updated_at": 1000.0}
        summary = watcher_summary(state, now=1010.0)
        assert summary["status"] == "degraded"
        assert "watchdog not installed" in summary["reason"]
        assert summary["pending"] == 2

    def test_degraded_when_reconciliation_stale(self):
        from flex.health import watcher_summary

        state = {"known": True, "enabled": True, "healthy": True,
                 "backend": "InotifyObserver", "last_error": None,
                 "last_reconcile_ts": 1000.0, "reconciliation_required": False,
                 "queue": {"pending": 0}, "phase_durations_s": {}, "updated_at": 1000.0}
        # now is 400s after last reconcile — well past the 180s default staleness bound
        summary = watcher_summary(state, now=1400.0, stale_after=180.0)
        assert summary["status"] == "degraded"
        assert "stale" in summary["reason"]
        assert summary["reconcile_age_s"] == 400.0

    def test_degraded_when_snapshot_requires_reconciliation(self):
        from flex.health import watcher_summary

        state = {"known": True, "enabled": True, "healthy": True,
                 "backend": "InotifyObserver", "last_error": None,
                 "last_reconcile_ts": 1000.0, "reconciliation_required": True,
                 "queue": {"pending": 1, "reconciliation_required_cells": ["notes"]},
                 "phase_durations_s": {}, "updated_at": 1000.0}
        summary = watcher_summary(state, now=1010.0, stale_after=180.0)
        assert summary["status"] == "degraded"
        assert "reconciliation required" in summary["reason"]
        assert summary["pending"] == 1
        assert summary["reconciliation_cells"] == ["notes"]

    def test_ok_when_healthy_and_reconcile_recent(self):
        from flex.health import watcher_summary

        state = {"known": True, "enabled": True, "healthy": True,
                 "backend": "InotifyObserver", "last_error": None,
                 "last_reconcile_ts": 1000.0, "reconciliation_required": False,
                 "queue": {"pending": 1}, "phase_durations_s": {}, "updated_at": 1000.0}
        summary = watcher_summary(state, now=1010.0, stale_after=180.0)
        assert summary["status"] == "ok"
        assert summary["pending"] == 1
        assert summary["reconcile_age_s"] == 10.0

    def test_pending_invalidations_surfaced_even_when_ok(self):
        from flex.health import watcher_summary

        state = {"known": True, "enabled": True, "healthy": True,
                 "backend": "InotifyObserver", "last_error": None,
                 "last_reconcile_ts": 1000.0, "reconciliation_required": False,
                 "queue": {"pending": 7}, "phase_durations_s": {}, "updated_at": 1000.0}
        summary = watcher_summary(state, now=1005.0)
        assert summary["status"] == "ok"
        assert summary["pending"] == 7


def test_refresh_summary_counts_problem_states():
    from flex.health import refresh_problems, refresh_summary

    now = datetime.now(timezone.utc)
    cells = [
        {
            "name": "stale",
            "cell_type": "x",
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "running",
            "refresh_stale_after_s": 600,  # staleness is declared by the cell
            "last_refresh_at": (now - timedelta(hours=2)).isoformat(),
        },
        {
            "name": "late",
            "cell_type": "reddit",
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "ok",
            "last_refresh_at": (now - timedelta(hours=3)).isoformat(),
        },
        {
            "name": "fresh",
            "cell_type": "hn",
            "lifecycle": "refresh",
            "refresh_interval": 1800,
            "refresh_status": "ok",
            "last_refresh_at": (now - timedelta(minutes=5)).isoformat(),
        },
    ]

    problems = refresh_problems(cells, include_unlisted=True)
    summary = refresh_summary(cells, include_unlisted=True)

    assert [p["cell"] for p in problems] == ["stale", "late"]
    assert summary["status"] == "degraded"
    assert summary["problems"] == 2
    assert summary["stale_running"] == 1
    assert summary["overdue"] == 1


def test_watch_summary_degrades_when_worker_dead():
    from flex.health import watch_problems, watch_summary

    cells = [
        {
            "name": "codex",
            "cell_type": "codex",
            "lifecycle": "watch",
            "watch_path": "/tmp/codex",
            "watch_pattern": "**/rollout-*.jsonl",
            "refresh_status": "ok",
            "active": 1,
            "unlisted": 0,
        },
        {
            "name": "reddit",
            "cell_type": "reddit",
            "lifecycle": "refresh",
            "active": 1,
            "unlisted": 0,
        },
    ]
    worker = {
        "known": True,
        "active": False,
        "state": "inactive",
        "manager": "systemd",
        "service": "flex-worker.service",
        "next": "systemctl --user restart flex-worker.service",
    }

    summary = watch_summary(cells, include_unlisted=True, worker_state=worker)
    problems = watch_problems(cells, include_unlisted=True, worker_state=worker)

    assert summary["status"] == "degraded"
    assert summary["watch_cells"] == 1
    assert summary["counts"] == {"worker-dead": 1}
    assert summary["affected_by_worker"] == ["codex"]
    assert problems[0]["problem"] == "worker-dead"
    assert problems[0]["affected"] == ["codex"]


def test_watch_summary_reports_stale_running_watch_cell():
    from flex.health import watch_problems, watch_summary

    now = datetime.now(timezone.utc)
    cells = [{
        "name": "codex",
        "cell_type": "codex",
        "lifecycle": "watch",
        "watch_path": "/tmp/codex",
        "watch_pattern": "**/rollout-*.jsonl",
        "refresh_status": "running",
        "refresh_stale_after_s": 600,  # staleness is declared by the cell
        "last_refresh_at": (now - timedelta(hours=2)).isoformat(),
        "active": 1,
        "unlisted": 0,
    }]
    worker = {
        "known": True,
        "active": True,
        "state": "active",
        "manager": "systemd",
        "service": "flex-worker.service",
        "next": "",
    }

    summary = watch_summary(cells, include_unlisted=True, worker_state=worker)
    problems = watch_problems(cells, include_unlisted=True, worker_state=worker)

    assert summary["status"] == "degraded"
    assert summary["stale_running"] == 1
    assert summary["counts"] == {"watch-stale-running": 1}
    assert problems[0]["cell"] == "codex"
    assert problems[0]["problem"] == "watch-stale-running"


def test_watch_summary_distinguishes_fresh_stale_and_unknown():
    from flex.health import watch_summary

    cells = [
        {"name": "fresh", "lifecycle": "watch", "refresh_status": "ok",
         "refresh_finished_at": "2026-07-13T10:00:00+00:00", "active": 1},
        {"name": "stale", "lifecycle": "watch", "refresh_status": "running",
         "refresh_started_at": "2026-07-13T10:00:00+00:00",
         "refresh_finished_at": "2026-07-13T09:00:00+00:00", "active": 1},
        {"name": "unknown", "lifecycle": "watch", "refresh_status": None,
         "active": 1},
    ]
    worker = {"known": True, "active": True, "state": "active", "next": ""}
    summary = watch_summary(cells, include_unlisted=True, worker_state=worker)
    assert summary["freshness"] == {"fresh": 1, "stale": 1, "unknown": 1}
    assert summary["status"] == "degraded"


def test_a_stale_legacy_snapshot_is_not_reported_healthy(tmp_path, monkeypatch):
    """Only the legacy daemon_loop writes _meta.watch_health; one not rewritten
    for a while describes a loop that is no longer running."""
    import time as _time
    from flex.health import claude_watch_state
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "home"))       # no lifecycle status
    path = _make_cell_with_watch_health(tmp_path, {"enabled": True, "healthy": True,
                                                   "updated_at": _time.time() - 86400})
    state = claude_watch_state(cell_path=path)
    assert state["healthy"] is False
    assert "stale" in state["last_error"]


def test_a_fresh_legacy_snapshot_is_reported_as_written(tmp_path, monkeypatch):
    import time as _time
    from flex.health import claude_watch_state
    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "home"))
    path = _make_cell_with_watch_health(tmp_path, {"enabled": True, "healthy": True,
                                                   "updated_at": _time.time()})
    assert claude_watch_state(cell_path=path)["healthy"] is True
