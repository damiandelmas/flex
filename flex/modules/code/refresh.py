"""Signature-gated staged refresh for canonical exact Flex Code."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path


def refresh(cell_path: str, graph: bool = False, dry_run: bool = False) -> dict:
    del graph
    from .manifest import declarations_root
    from .unified import (
        links_due, projection_signature, refresh_in_place, repository_paths, source_plan,
    )

    cell = Path(cell_path).expanduser().resolve()
    metadata = _read_metadata(cell)
    if not (
        (metadata.get("manifest_root") or repository_paths(cell))
        and metadata.get("projection_version", "").startswith("flex-code@")
    ):
        raise RuntimeError(
            "canonical code refresh only supports the unified flex-code database"
        )

    if dry_run:
        current = projection_signature(
            declarations_root(metadata.get("manifest_root")), repository_paths(cell))
        return {"dry_run": True, "changed": current != metadata.get("projection_signature"),
                "projection_signature": current, "source_signature": current}

    with _refresh_lock(cell):
        latest = _read_metadata(cell)
        latest_root = declarations_root(latest.get("manifest_root"))
        plan = source_plan(latest_root, repository_paths(cell))
        latest_signature = plan["projection_signature"]
        with sqlite3.connect(f"file:{cell}?mode=ro", uri=True) as db:
            due = links_due(db, plan)
        if latest_signature == latest.get("projection_signature") and not due:
            return {
                "changed": False,
                "projection_signature": latest_signature,
                "source_signature": latest_signature,
            }
        attempt = cell.with_suffix(cell.suffix + ".refresh-attempt.json")
        # A hard timeout cannot run provider finally blocks. Persist the input
        # before starting, so the next disposable process recognizes that failure.
        fingerprint = _implementation_signature()
        previous_attempt = json.loads(attempt.read_text()) if attempt.exists() else {}
        same_attempt = (
            previous_attempt.get("source_signature") == latest_signature
            and previous_attempt.get("implementation_signature") == fingerprint
        )
        previous_count = int(previous_attempt.get("attempt_count", 1)) if same_attempt else 0
        if same_attempt and previous_attempt.get("state") == "building":
            # The refresh lease is now ours, so this is an interrupted child,
            # not an active publisher. Start its cooldown once, across restarts.
            previous_attempt.update(
                state="interrupted", retry_after=time.time() + _retry_delay(previous_count)
            )
            _write_attempt(attempt, previous_attempt)
        if same_attempt and time.time() < previous_attempt.get("retry_after", 0):
            raise RuntimeError(
                "Flex Code previous build failed or was interrupted for these inputs; "
                "retaining last-good index during retry backoff"
            )
        attempt_count = previous_count + 1
        receipt = {
            "source_signature": latest_signature,
            "implementation_signature": fingerprint,
            "state": "building",
            "attempt_count": attempt_count,
            "started_at": time.time(),
        }
        _write_attempt(attempt, receipt)
        try:
            # one repository at a time, each committed on its own: a failure stays
            # with its repository, and work stops between repositories before the
            # caller's time limit, so the next refresh carries on from there
            stats = refresh_in_place(latest_root, cell, plan=plan, budget_s=_refresh_budget())
        except BaseException as exc:
            _write_attempt(attempt, {**receipt, "state": "failed", "error": str(exc)[:1000],
                                     "retry_after": time.time() + _retry_delay(attempt_count)})
            raise
        attempt.unlink(missing_ok=True)
    return {
        "changed": True,
        "projection_signature": stats["projection_signature"],
        "source_signature": stats["projection_signature"],
        **stats,
    }


def _read_metadata(cell: Path) -> dict[str, str]:
    with sqlite3.connect(f"file:{cell}?mode=ro", uri=True) as db:
        for relation in ("_metadata", "_meta"):
            try:
                return dict(db.execute(f"SELECT key,value FROM {relation}"))
            except sqlite3.OperationalError:
                continue
    raise RuntimeError(f"Flex Code database has no metadata relation: {cell}")


@contextmanager
def _refresh_lock(cell: Path):
    lock = cell.with_suffix(cell.suffix + ".refresh.lock")
    lock.parent.mkdir(parents=True, exist_ok=True)
    with lock.open("a+") as handle:
        try:
            from flex.portable import lock
            lock(handle, wait=True)
        except ImportError:
            pass
        yield


def _implementation_signature() -> str:
    """Compiler fixes permit an automatic retry without changing repository data."""
    from flex.compile import code

    from . import files, unified

    digest = hashlib.sha256()
    for filename in (__file__, unified.__file__, files.__file__, code.__file__):
        digest.update(Path(filename).read_bytes())
    return digest.hexdigest()


def _write_attempt(path: Path, receipt: dict) -> None:
    temporary = path.with_name(path.name + "." + uuid.uuid4().hex)
    try:
        temporary.write_text(json.dumps(receipt))
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _retry_delay(attempt_count: int) -> int:
    """Persist a bounded cooldown; transient faults must recover without an edit."""
    return min(3600, 60 * 2 ** min(max(0, attempt_count - 1), 6))


def _refresh_budget() -> float:
    """Most of the caller's refresh timeout, leaving room to finish a repository."""
    try:
        timeout = float(os.environ.get("FLEX_REFRESH_TIMEOUT_SEC", "") or 1800)
    except ValueError:
        timeout = 1800
    return max(60.0, timeout * 0.6)
