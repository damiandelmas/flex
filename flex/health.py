"""Operational health summaries for flex services and cells."""

from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from pathlib import Path
import subprocess
from typing import Iterable

from flex.registry import classify_refresh_state, list_cells

_UNKNOWN_WATCH_STATE = {
    "known": False,
    "enabled": None,
    "healthy": None,
    "backend": None,
    "last_error": None,
    "last_reconcile_ts": None,
    "reconciliation_required": None,
    "queue": None,
    "phase_durations_s": None,
    "updated_at": None,
}


def _fmt_age(seconds: int | None) -> str:
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h"
    return f"{seconds // 86400}d"


def server_state(port: int = 7134) -> dict:
    """Whether the server that agents talk to answers. A database can be fresh while nobody is able to ask it."""
    import urllib.request

    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=10) as reply:
            reply.read()
        return {"answers": True}
    except OSError as error:            # an answer that says no, such as 500, is an HTTPError and so one of these
        return {"answers": False, "why": str(getattr(error, "reason", error)),
                "next": "flex setup start starts it again; its log is in " + str(Path(os.environ.get("FLEX_HOME", Path.home() / ".flex")) / "logs")
                + (" or in journalctl --user -u flex-mcp" if sys.platform == "linux" else "")}


def not_followed() -> list[str]:
    """What the worker says about each folder it could not watch, and what that means for a person."""
    status = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex")) / "lifecycle-status.json"
    try:
        entries = json.loads(status.read_text()).get("not_followed") or []
    except (OSError, ValueError, AttributeError):
        return []
    return list(dict.fromkeys(entry["message"] for entry in entries if isinstance(entry, dict) and entry.get("message")))


def refresh_problem(cell: dict, state: dict | None = None) -> dict | None:
    """Return a problem record for a refreshable cell, or None when healthy."""
    state = state or classify_refresh_state(cell)
    status = state["effective_refresh_status"]
    raw_status = cell.get("refresh_status") or ""
    age_s = state.get("refresh_age_s")

    if raw_status.startswith("error"):
        severity = "error"
        reason = raw_status
        next_step = f"{sys.executable} -P -m flex.refresh --databases {cell['name']}"
    elif status == "stale-running":
        severity = "error"
        reason = "running marker exceeded stale window"
        next_step = f"{sys.executable} -P -m flex.refresh --databases {cell['name']}"
    elif status == "never-run":
        severity = "warning"
        reason = "registered refresh has never completed"
        next_step = f"{sys.executable} -P -m flex.refresh --databases {cell['name']}"
    elif status == "overdue":
        severity = "warning"
        reason = "last refresh is older than interval"
        next_step = f"{sys.executable} -P -m flex.refresh --databases {cell['name']}"
    else:
        return None

    return {
        "cell": cell["name"],
        "cell_type": cell.get("cell_type"),
        "status": status,
        "severity": severity,
        "reason": reason,
        "next": next_step,
        "age_s": age_s,
        "age": _fmt_age(age_s),
        "last_refresh_at": cell.get("last_refresh_at"),
        "refresh_interval": cell.get("refresh_interval"),
        "refresh_status": cell.get("refresh_status"),
        "active": bool(cell.get("active", 1)),
        "unlisted": bool(cell.get("unlisted", 0)),
    }


def refresh_problems(
    cells: Iterable[dict] | None = None,
    *,
    include_unlisted: bool = False,
) -> list[dict]:
    """Return refresh lifecycle problems for registered cells."""
    selected = list(cells) if cells is not None else list_cells()
    if not include_unlisted:
        selected = [c for c in selected if not c.get("unlisted")]

    problems = []
    for cell in selected:
        if cell.get("lifecycle") not in {"refresh", "watch"}:
            continue
        problem = refresh_problem(cell)
        if problem:
            problems.append(problem)

    severity_rank = {"error": 0, "warning": 1}
    problems.sort(key=lambda p: (severity_rank.get(p["severity"], 9), p["cell"]))
    return problems


def refresh_summary(
    cells: Iterable[dict] | None = None,
    *,
    include_unlisted: bool = False,
) -> dict:
    """Return aggregate refresh health for status and HTTP health endpoints."""
    selected = list(cells) if cells is not None else list_cells()
    if not include_unlisted:
        selected = [c for c in selected if not c.get("unlisted")]

    states = []
    for cell in selected:
        if cell.get("lifecycle") in {"refresh", "watch"}:
            states.append((cell, classify_refresh_state(cell)))

    problems = [
        problem for cell, state in states
        if (problem := refresh_problem(cell, state))
    ]
    counts = Counter(problem["status"] for problem in problems)
    severity = Counter(problem["severity"] for problem in problems)

    return {
        "status": "degraded" if problems else "ok",
        "refresh_cells": len(states),
        "problems": len(problems),
        "counts": dict(counts),
        "severity": dict(severity),
        "due": sum(1 for _, state in states if state["refresh_due"]),
        "overdue": sum(1 for _, state in states if state["refresh_overdue"]),
        "stale_running": sum(1 for _, state in states if state["refresh_stale"]),
        "never_run": sum(1 for _, state in states if state["refresh_never_run"]),
        "errors": sum(
            1 for cell, _ in states
            if (cell.get("refresh_status") or "").startswith("error")
        ),
        "problem_cells": [problem["cell"] for problem in problems],
    }


def local_worker_state() -> dict:
    """Best-effort local worker service state for watch-cell diagnostics."""
    if sys.platform == "darwin":
        target = f"gui/{os.getuid()}/dev.getflex.worker"
        try:
            result = subprocess.run(
                ["launchctl", "print", target], capture_output=True, text=True, timeout=2,
            )
            return {
                "known": True,
                "active": result.returncode == 0,
                "state": "active" if result.returncode == 0 else "inactive",
                "manager": "launchd",
                "service": "dev.getflex.worker",
                "next": f"launchctl kickstart -k {target}",
            }
        except Exception:
            return {
                "known": False,
                "active": None,
                "state": "unknown",
                "manager": "launchd",
                "service": "dev.getflex.worker",
                "next": f"launchctl print {target}",
            }
    try:
        result = subprocess.run(
            ["systemctl", "--user", "is-active", "flex-worker.service"],
            capture_output=True,
            text=True,
            timeout=2,
        )
        state = result.stdout.strip() or result.stderr.strip() or "unknown"
        return {
            "known": True,
            "active": result.returncode == 0 and state == "active",
            "state": state,
            "manager": "systemd",
            "service": "flex-worker.service",
            "next": "systemctl --user restart flex-worker.service",
        }
    except Exception:
        return {
            "known": False,
            "active": None,
            "state": "unknown",
            "manager": None,
            "service": "flex-worker.service",
            "next": "check flex-worker service",
        }


def watch_problem(cell: dict, worker: dict | None = None, state: dict | None = None) -> dict | None:
    """Return a stable watch-cell problem record, or None when healthy."""
    if cell.get("lifecycle") != "watch":
        return None
    state = state or classify_refresh_state(cell)
    worker = worker or local_worker_state()
    name = cell["name"]
    age_s = state.get("refresh_age_s")

    def record(problem: str, reason: str, next_step: str) -> dict:
        return {
            "cell": name,
            "cell_type": cell.get("cell_type"),
            "status": problem,
            "problem": problem,
            "severity": "error",
            "reason": reason,
            "next": next_step,
            "affected": [name],
            "age_s": age_s,
            "age": _fmt_age(age_s),
            "watch_path": cell.get("watch_path"),
            "refresh_status": cell.get("refresh_status"),
            "last_refresh_at": cell.get("last_refresh_at"),
            "refresh_started_at": cell.get("refresh_started_at"),
            "refresh_finished_at": cell.get("refresh_finished_at"),
            "refresh_error": cell.get("refresh_error"),
            "refresh_generation": cell.get("refresh_generation", 0),
            "refresh_pending": cell.get("refresh_pending", 0),
            "freshness": state.get("freshness", "unknown"),
            "active": bool(cell.get("active", 1)),
            "unlisted": bool(cell.get("unlisted", 0)),
        }

    if state["effective_refresh_status"] == "stale-running":
        return record(
            "watch-stale-running",
            "watch refresh running marker exceeded stale window",
            f"{sys.executable} -P -m flex.refresh --databases {name}",
        )
    if worker.get("known") and worker.get("active") is False:
        return record(
            "worker-dead",
            "local worker service is not active",
            worker.get("next") or "check flex-worker service",
        )
    raw_status = cell.get("refresh_status") or ""
    if raw_status.startswith("error"):
        return record(
            "watch-refresh-error",
            raw_status,
            f"{sys.executable} -P -m flex.refresh --databases {name}",
        )
    return None


def watch_problems(
    cells: Iterable[dict] | None = None,
    *,
    include_unlisted: bool = False,
    worker: dict | None = None,
    worker_state: dict | None = None,
) -> list[dict]:
    selected = list(cells) if cells is not None else list_cells()
    if not include_unlisted:
        selected = [c for c in selected if not c.get("unlisted")]
    worker_state = worker_state or worker or local_worker_state()
    problems = []
    for cell in selected:
        if cell.get("lifecycle") != "watch":
            continue
        problem = watch_problem(cell, worker_state)
        if problem:
            problems.append(problem)
    return problems


def claude_watch_state(cell_name: str = 'claude_code', *, cell_path=None) -> dict:
    """Read the local Claude Code filesystem-watcher telemetry.

    The worker daemon's daemon_loop() (flex/modules/claude_code/compile/
    worker.py) persists a `watch_health` blob into the cell's own _meta
    table so a separate process (this one — `flex health` / `/health`) can
    read it without talking to the running daemon directly.

    Best-effort and forward/backward compatible: a cell with no watcher
    telemetry (older worker, or filesystem events never wired up) returns
    the same shape with known=False rather than raising, so callers can't
    tell "polling-only install" apart from "error" by an exception.

    Args:
        cell_path: Explicit path to the claude_code cell db, when the
            caller already resolved it (e.g. from a `list_cells()` result
            it's already working with). Falls back to `resolve_cell()`
            only when not given.
    """
    from flex.core import get_meta, open_cell_readonly

    # The shared lifecycle owner supersedes provider-local daemon telemetry.
    # Exact paths prevent a scratch-cell query from inheriting live health.
    status_path = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex")) / "lifecycle-status.json"
    try:
        status = json.loads(status_path.read_text())
        scoped = status.get("cells", {}).get(cell_name)
        if scoped and (cell_path is None or Path(scoped["path"]).resolve() == Path(cell_path).resolve()):
            result = dict(_UNKNOWN_WATCH_STATE)
            result.update({k: v for k, v in status.items() if k != "cells"})
            result.update(known=True, last_reconcile_ts=scoped.get("last_reconcile_ts"))
            if time.time() - float(status.get("updated_at") or 0) > 30:
                result.update(healthy=False, last_error="local lifecycle heartbeat stale")
            elif status.get("initializing"):
                result.update(healthy=False, last_error="event detector initializing; reconciliation independent")
            result["reconciliation_required"] = bool(scoped.get("retry_at"))
            return result
    except (OSError, ValueError, TypeError, KeyError):
        pass

    path = cell_path
    if path is None:
        from flex.registry import resolve_cell
        path = resolve_cell(cell_name)
    if not path or not Path(path).exists():
        return dict(_UNKNOWN_WATCH_STATE)

    raw = None
    try:
        conn = open_cell_readonly(path)
        try:
            raw = get_meta(conn, 'watch_health')
        finally:
            conn.close()
    except Exception:
        raw = None

    if not raw:
        return dict(_UNKNOWN_WATCH_STATE)

    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return dict(_UNKNOWN_WATCH_STATE)

    result = dict(_UNKNOWN_WATCH_STATE)
    result.update(data)
    result["known"] = True
    # Only the legacy daemon_loop writes this snapshot. One that has not been
    # rewritten for a while describes a loop that is no longer running, not
    # the watcher now; reporting it as current would show an old failure.
    written = data.get("updated_at")
    if written and time.time() - float(written) > 600:
        result.update(healthy=False, last_error=(
            "watcher telemetry stale: last written "
            + time.strftime("%Y-%m-%d %H:%M", time.localtime(float(written)))))
    return result


def watcher_summary(
    state: dict | None = None,
    *,
    cell_name: str = 'claude_code',
    cell_path=None,
    now: float | None = None,
    stale_after: float = 180.0,
) -> dict:
    """Classify local filesystem-watcher state into a stable summary.

    Statuses:
      "polling"  — no telemetry (older/polling-only worker) or events
                   explicitly disabled. Not an error.
      "degraded" — backend unhealthy, or reconciliation hasn't run recently
                   enough to trust event delivery alone.
      "ok"       — healthy backend, recent reconciliation.
    """
    state = state if state is not None else claude_watch_state(cell_name, cell_path=cell_path)
    now = now if now is not None else time.time()

    if not state.get("known") or state.get("enabled") is False:
        return {
            "status": "polling",
            "reason": (
                "filesystem events disabled" if state.get("enabled") is False
                else "no watcher telemetry — polling fallback or older worker"
            ),
            "enabled": bool(state.get("enabled")) if state.get("known") else False,
            "healthy": None,
            "backend": None,
            "pending": None,
            "reconcile_age_s": None,
        }

    if not state.get("healthy"):
        return {
            "status": "degraded",
            "reason": state.get("last_error") or "watcher backend unhealthy",
            "enabled": True,
            "healthy": False,
            "backend": state.get("backend"),
            "pending": (state.get("queue") or {}).get("pending"),
            "reconcile_age_s": None,
        }

    last_reconcile = state.get("last_reconcile_ts")
    age = (now - last_reconcile) if last_reconcile else None
    queue = state.get("queue") or {}
    pending = queue.get("pending") if isinstance(queue, dict) else None
    debt_cells = (
        queue.get("reconciliation_required_cells", [])
        if isinstance(queue, dict) else []
    )

    # This flag is persisted by the worker whenever an event batch could not
    # be fully acknowledged. A live backend and a recent *previous* scan do
    # not make that active correctness debt healthy.
    if state.get("reconciliation_required"):
        return {
            "status": "degraded",
            "reason": "reconciliation required after event processing debt",
            "enabled": True,
            "healthy": True,
            "backend": state.get("backend"),
            "pending": pending,
            "reconciliation_cells": debt_cells,
            "reconcile_age_s": age,
        }

    # Never reconciled is NOT healthy — it is unproven. `age` is None here, and the
    # staleness check below is guarded on `age is not None`, so without this a watcher
    # that has never completed a single reconciliation falls straight through to "ok"
    # while every database behind a blocked tick goes stale.
    if last_reconcile is None:
        return {
            "status": "degraded",
            "reason": "watcher has never completed a reconciliation",
            "enabled": True,
            "healthy": False,
            "backend": state.get("backend"),
            "pending": pending,
            "reconcile_age_s": None,
        }

    if age is not None and age > stale_after:
        return {
            "status": "degraded",
            "reason": f"reconciliation stale ({int(age)}s > {int(stale_after)}s)",
            "enabled": True,
            "healthy": True,
            "backend": state.get("backend"),
            "pending": pending,
            "reconcile_age_s": age,
        }

    return {
        "status": "ok",
        "reason": None,
        "enabled": True,
        "healthy": True,
        "backend": state.get("backend"),
        "pending": pending,
        "reconcile_age_s": age,
    }


def watch_summary(
    cells: Iterable[dict] | None = None,
    *,
    include_unlisted: bool = False,
    worker: dict | None = None,
    worker_state: dict | None = None,
) -> dict:
    selected = list(cells) if cells is not None else list_cells()
    if not include_unlisted:
        selected = [c for c in selected if not c.get("unlisted")]
    watch_cells = [c for c in selected if c.get("lifecycle") == "watch"]
    worker_state = worker_state or worker or local_worker_state()
    problems = watch_problems(watch_cells, include_unlisted=True, worker=worker_state)
    counts = Counter(problem["problem"] for problem in problems)
    freshness = Counter(
        classify_refresh_state(cell).get("freshness", "unknown")
        for cell in watch_cells
    )
    status = ("degraded" if problems or freshness.get("stale", 0)
              else "unknown" if freshness.get("unknown", 0) else "ok")
    return {
        "status": status,
        "watch_cells": len(watch_cells),
        "problems": len(problems),
        "counts": dict(counts),
        "freshness": dict(freshness),
        "stale_running": counts.get("watch-stale-running", 0),
        "worker_dead": counts.get("worker-dead", 0),
        "affected_by_worker": [
            problem["cell"] for problem in problems
            if problem["problem"] == "worker-dead"
        ],
        "worker": worker_state,
        "problem_cells": [problem["cell"] for problem in problems],
    }


def module_problems(root: Path | None = None) -> list[dict]:
    """Installed module copies that are not the code their source now holds.

    ``flex module install`` copies a folder and notes its repository and commit in
    .flex-module.json, so a later change at the source is not run until it is
    installed again. A linked module is always its source and is passed over.
    """
    from flex.modules.specs import user_modules_root

    def git(folder: Path, *args: str) -> str | None:
        try:
            done = subprocess.run(["git", *args], cwd=folder, capture_output=True, text=True, timeout=5)
        except (OSError, subprocess.TimeoutExpired):
            return None
        return done.stdout.strip() if done.returncode == 0 else None

    problems = []
    for note in sorted((root or user_modules_root()).glob("*/.flex-module.json")):
        if note.parent.is_symlink():
            continue
        try:
            meta = json.loads(note.read_text(encoding="utf-8"))
            source, head = Path(meta["source_path"]), meta.get("git_head")
        except (OSError, ValueError, KeyError, TypeError):
            problems.append({"module": note.parent.name, "reason": "its record of where it came from cannot be read"})
            continue
        reason = None
        if not source.is_dir():
            reason = f"its source is gone: {source}"
        elif head:
            behind = git(source, "rev-list", "--count", f"{head}..HEAD", "--", ".")
            if behind is None:
                reason = f"commit {head[:12]}, which it was copied from, is not found in {source}"
            elif behind != "0":
                reason = f"{behind} commit{'' if behind == '1' else 's'} behind {source}"
            elif git(source, "status", "--porcelain", "--", "."):
                reason = f"uncommitted changes in {source}"
        if reason:
            problems.append({"module": note.parent.name, "reason": reason})
    return problems
