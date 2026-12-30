"""
Flex watch — typed filesystem invalidation machinery.

Owns the Invalidation/WatchRegistration records, a thread-safe debounced
coalescing queue, and a watchdog-backed observer adapter. Contains no
SQLite, embedding, or module-specific ingestion logic.

Observer callbacks may ONLY validate cheap event properties (path, pattern,
root containment) and enqueue. All I/O, parsing, and database work happens
on the daemon thread that drains the queue via drain_ready() — never in a
watchdog callback thread. This keeps the single writer-thread invariant
(flex/modules/claude_code/compile/worker.py owns the only connection that
writes to the cell) intact.

The event adapter currently registers the coding-session JSONL source.
Other registered watch cells stay on their polling/signature paths until
typed dispatch for their cell types exists.
"""

from __future__ import annotations

import bisect
import errno
import fnmatch
import json
import os
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, Optional

from flex.skip import names as skip_names, skipped

# ─────────────────────────────────────────────────────────────────────────
# Defaults + environment configuration
# ─────────────────────────────────────────────────────────────────────────

DEFAULT_QUIET_WINDOW_S = 0.5
DEFAULT_MAX_LATENCY_S = 2.0
DEFAULT_QUEUE_MAX = 10_000
REBUILD_BACKOFF_MIN_S = 30.0
REBUILD_BACKOFF_MAX_S = 600.0
_UNKNOWN_DEBT_CELL = "__unknown__"

ENV_QUIET_WINDOW_MS = "FLEX_WATCH_QUIET_WINDOW_MS"
ENV_MAX_LATENCY_MS = "FLEX_WATCH_MAX_LATENCY_MS"
ENV_QUEUE_MAX = "FLEX_WATCH_QUEUE_MAX"
ENV_DISABLE = "FLEX_WATCH_DISABLE"


@dataclass(frozen=True)
class WatchConfig:
    quiet_window: float = DEFAULT_QUIET_WINDOW_S
    max_latency: float = DEFAULT_MAX_LATENCY_S
    queue_max: int = DEFAULT_QUEUE_MAX
    disabled: bool = False


def _env_positive(env, name: str, cast, default):
    """Parse a positive numeric env var. Falls back to the documented
    default (with a stderr warning) on anything invalid — a malformed
    timing knob must never crash daemon startup."""
    raw = env.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        val = cast(raw)
        if val <= 0:
            raise ValueError("must be positive")
        return val
    except (TypeError, ValueError):
        print(
            f"[watch] invalid {name}={raw!r} — using default {default}",
            file=sys.stderr,
        )
        return default


def _env_bool(env, name: str, default: bool = False) -> bool:
    raw = env.get(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def load_watch_config(env=None) -> WatchConfig:
    """Parse and validate the watch subsystem's environment configuration.

    Invalid values fall back to documented defaults rather than raising —
    a background daemon should not fail to start over a bad env var.
    """
    env = env if env is not None else os.environ
    quiet_ms = _env_positive(env, ENV_QUIET_WINDOW_MS, float, DEFAULT_QUIET_WINDOW_S * 1000)
    latency_ms = _env_positive(env, ENV_MAX_LATENCY_MS, float, DEFAULT_MAX_LATENCY_S * 1000)
    queue_max = _env_positive(env, ENV_QUEUE_MAX, int, DEFAULT_QUEUE_MAX)
    disabled = _env_bool(env, ENV_DISABLE, False)

    return WatchConfig(
        quiet_window=quiet_ms / 1000.0,
        max_latency=latency_ms / 1000.0,
        queue_max=int(queue_max),
        disabled=disabled,
    )


# ─────────────────────────────────────────────────────────────────────────
# Records
# ─────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Invalidation:
    """A notification that a source path changed. Not ingestion truth —
    the daemon validates and re-derives everything it needs at sync time.
    """
    cell_name: str
    source_path: Path
    observed_at: float  # time.monotonic(), process-local
    kind: Literal["created", "modified", "moved"]


@dataclass(frozen=True)
class WatchRegistration:
    """One watched root + relative pattern for one cell.

    The current adapter creates one registration for coding-session JSONLs. Pattern
    matching always uses the path relative to `root` — never the basename
    — so relative patterns like `**/*.jsonl` are matched correctly.
    """
    cell_name: str
    root: Path
    pattern: str
    recursive: bool = True
    reconcile_only: bool = False
    skip: tuple = ()            # names flex does not read (flex/skip.py)
    # Root resolved once at construction; excluded from equality/hash so the
    # registration signature is unchanged. None means resolution failed.
    _root_resolved: Optional[Path] = field(
        default=None, init=False, repr=False, compare=False)
    _root_prefixes: tuple = field(
        default=(), init=False, repr=False, compare=False)

    def __post_init__(self):
        try:
            resolved = Path(self.root).resolve()
        except OSError:
            resolved = None
        object.__setattr__(self, "_root_resolved", resolved)
        prefixes = {str(self.root)}
        if resolved is not None:
            prefixes.add(str(resolved))
        object.__setattr__(
            self, "_root_prefixes", tuple(p.rstrip(os.sep) + os.sep for p in prefixes))

    def prefilter(self, path_str: str) -> bool:
        """Cheap, syscall-free rejection test on the raw event path string.

        Observer paths are rooted at the scheduled root, so a path that is
        not lexically under the root (raw or resolved spelling) or whose
        root-relative name fails the pattern cannot match. Passing this is
        necessary, not sufficient: confirm with `matches_resolved`.
        """
        if self._root_resolved is None:
            return False
        for prefix in self._root_prefixes:
            if path_str.startswith(prefix):
                rel_str = path_str[len(prefix):]
                if os.sep != "/":
                    rel_str = rel_str.replace(os.sep, "/")
                return self._pattern_ok(rel_str)
        return False

    def matches(self, path: Path) -> bool:
        """True if `path` falls under `root` (after resolution — a
        registration cannot escape its root) and matches `pattern` against
        the root-relative path, not the basename.
        """
        try:
            candidate = Path(path).resolve()
        except OSError:
            candidate = Path(path)
        return self.matches_resolved(candidate)

    def matches_resolved(self, candidate: Path) -> bool:
        """`matches` for a path the caller has already resolved."""
        root = self._root_resolved
        if root is None:
            return False
        try:
            rel = candidate.relative_to(root)
        except ValueError:
            return False
        return self._pattern_ok(rel.as_posix())

    def _pattern_ok(self, rel_str: str) -> bool:
        if self.skip and skipped(rel_str, self.skip):
            return False
        if fnmatch.fnmatch(rel_str, self.pattern):
            return True
        # fnmatch's translation of a leading '**/' requires a literal '/',
        # so it never matches a file directly under root (zero leading
        # directories). Glob semantics say '**' matches zero or more
        # directories — fall back to the pattern with that prefix stripped.
        if self.pattern.startswith("**/"):
            return fnmatch.fnmatch(rel_str, self.pattern[3:])
        return False


def registrations_for_cells(cells) -> list[WatchRegistration]:
    """Expand active watch cells into one registration per declared root.

    ``registry.watch_path`` is a compatibility projection for single-root
    consumers.  Multi-root local cells carry their complete recipe in
    ``_meta.selections``; events must cover that whole durable set.
    """
    registrations = []
    seen = set()
    for cell in cells:
        if (cell.get("lifecycle") != "watch" or not cell.get("active", 1)
                or cell.get("detector") == "poll"):
            continue
        roots = []
        path = cell.get("path")
        if path:
            try:
                uri = f"file:{Path(path).resolve()}?mode=ro"
                db = sqlite3.connect(uri, uri=True, timeout=2)
                row = db.execute(
                    "SELECT value FROM _meta WHERE key='selections'"
                ).fetchone()
                db.close()
                value = json.loads(row[0]) if row and row[0] else []
                if isinstance(value, list):
                    roots.extend(value)
            except (OSError, sqlite3.Error, TypeError, ValueError):
                pass
        if not roots:
            roots.extend(x for x in (cell.get("watch_path"), cell.get("corpus_path")) if x)
        pattern = cell.get("watch_pattern") or "**/*"
        for raw_root in roots:
            root_pattern = pattern
            try:
                root = Path(raw_root).expanduser().resolve()
            except (OSError, TypeError, ValueError):
                # A malformed declaration is provider reconciliation debt,
                # not permission to crash detection for every other cell.
                continue
            # A registered singleton SQLite source historically used the file
            # itself as watch_path.  Watchdog schedules directories, and WAL
            # mode publishes authored changes through `<database>-wal`, so
            # normalize that durable declaration into a parent-directory
            # registration covering the database and its sidecars.
            if root.is_file():
                source_name = root.name
                if root_pattern in ("**/*", source_name):
                    root_pattern = f"{source_name}*"
                root = root.parent
            key = (cell["name"], root, root_pattern)
            if key in seen or not root.is_dir():
                continue
            seen.add(key)
            registrations.append(WatchRegistration(
                cell_name=cell["name"], root=root, pattern=root_pattern, recursive=True,
                skip=skip_names() if cell.get("cell_type") == "filesystem"
                else skip_names("code") if cell.get("cell_type") == "flex-code" else (),
            ))
            # Git publication is a tiny, lossless wake-up surface for a large
            # authored tree. A branch-ref change does not identify the complete
            # changed path set, so it never enters the per-file writer; it marks
            # this exact cell as owing a full reconciliation instead.
            git_refs = root / ".git" / "refs"
            if cell.get("cell_type") == "filesystem" and git_refs.is_dir():
                git_key = (cell["name"], git_refs, "**/*", True)
                if git_key not in seen:
                    seen.add(git_key)
                    registrations.append(WatchRegistration(
                        cell_name=cell["name"],
                        root=git_refs,
                        pattern="**/*",
                        recursive=True,
                        reconcile_only=True,
                    ))
    # Session runtimes are the latency-sensitive source plane. After them,
    # install native filesystem authorities in coverage order: one accepted
    # event at a broad authority root can keep the complete authored world
    # current while narrower and derived observers are still initializing.
    session_cells = {"claude_code", "codex", "goose", "pi"}
    cell_types = {cell.get("name"): cell.get("cell_type") for cell in cells}

    def coverage(registration):
        return sum(
            1 for candidate in registrations
            if candidate.root == registration.root
            or candidate.root.is_relative_to(registration.root)
        )

    return sorted(
        registrations,
        key=lambda r: (
            -1 if r.reconcile_only
            else 0 if r.cell_name in session_cells
            else 1 if cell_types.get(r.cell_name) == "filesystem"
            else 2,
            -coverage(r),
            len(r.root.parts),
            r.cell_name,
            str(r.root),
        ),
    )


def fair_batch(conn: sqlite3.Connection, lane: str, items, limit: int):
    """Return a persisted round-robin slice of keyed work items.

    ``items`` is ``[(stable_key, payload), ...]``. The cursor lives in the
    cell's existing `_meta` table, so a daemon restart cannot send the largest
    corpus back to the front of the line.
    """
    ordered = sorted(items, key=lambda item: item[0])
    if not ordered or limit <= 0:
        return []
    meta_key = f"drain_cursor:{lane}"
    try:
        row = conn.execute("SELECT value FROM _meta WHERE key=?", (meta_key,)).fetchone()
        cursor = row[0] if row else ""
    except sqlite3.OperationalError:
        return ordered[:limit]
    keys = [item[0] for item in ordered]
    start = bisect.bisect(keys, cursor)
    rotated = ordered[start:] + ordered[:start]
    batch = rotated[:limit]
    conn.execute(
        "INSERT OR REPLACE INTO _meta (key,value) VALUES (?,?)",
        (meta_key, batch[-1][0]),
    )
    return batch


# ─────────────────────────────────────────────────────────────────────────
# Coalescing queue
# ─────────────────────────────────────────────────────────────────────────

class InvalidationQueue:
    """Thread-safe, debounced, coalescing invalidation queue.

    Identity is (cell_name, source_path). Repeated events update the
    quiet-window deadline while preserving the first-seen time used for
    maximum latency, so a continuously written session cannot starve
    indefinitely. `drain_ready(now)` is deterministic — callers (the
    daemon thread) get a stable order across calls with the same clock.

    Crossing `max_size` marks reconciliation required and stops admitting
    new distinct keys until the queue drains — bounded memory instead of
    unbounded growth; reconciliation is the correctness backstop either way.
    """

    def __init__(
        self,
        *,
        quiet_window: float = DEFAULT_QUIET_WINDOW_S,
        max_latency: float = DEFAULT_MAX_LATENCY_S,
        max_size: int = DEFAULT_QUEUE_MAX,
    ):
        self.quiet_window = quiet_window
        self.max_latency = max_latency
        self.max_size = max_size

        self._lock = threading.Lock()
        self._entries: dict[tuple, dict] = {}
        # Debt is scoped and versioned by cell. A clean Claude session scan
        # must never acknowledge an unrelated corpus overflow, nor erase new
        # debt that arrived while that scan was running.
        self._reconciliation_debt: dict[str, int] = {}
        self._debt_epoch = 0
        self._queued_total = 0
        self._coalesced_total = 0
        self._drained_total = 0
        self._requeued_total = 0
        self._deferred_total = 0
        self._backoff_total = 0
        self._failed_total = 0
        self._dropped_total = 0

    def put(self, inv: Invalidation) -> None:
        key = (inv.cell_name, inv.source_path)
        with self._lock:
            existing = self._entries.get(key)
            if existing is None:
                if len(self._entries) >= self.max_size:
                    self._mark_reconciliation_required_locked({inv.cell_name})
                    self._dropped_total += 1
                    return
                self._entries[key] = {
                    "first": inv.observed_at,
                    "deadline": inv.observed_at + self.quiet_window,
                    "kind": inv.kind,
                }
                self._queued_total += 1
            else:
                existing["deadline"] = inv.observed_at + self.quiet_window
                existing["kind"] = inv.kind
                self._coalesced_total += 1

    def drain_ready(self, now: float, *, only: str | None = None, skip: str | None = None,
                    quiet: float | None = None, max_latency: float | None = None) -> list:
        """Return invalidations whose quiet window elapsed or that hit
        maximum latency, removing them from the queue. This is a dequeue,
        rather than an acknowledgement of successful processing: callers must
        requeue a batch if their handler fails. Deterministically ordered by
        (cell_name, source_path) for stable, testable behavior.

        `only` takes one cell's events and `skip` leaves one cell's for its own
        lane. That lane may name a shorter quiet window and maximum latency.
        """
        early = 0 if quiet is None else self.quiet_window - quiet
        latest = self.max_latency if max_latency is None else max_latency
        ready = []
        with self._lock:
            for key, meta in list(self._entries.items()):
                if (only is not None and key[0] != only) or (skip is not None and key[0] == skip):
                    continue
                quiet_elapsed = now >= meta["deadline"] - early
                max_hit = (now - meta["first"]) >= latest
                if quiet_elapsed or max_hit:
                    cell_name, source_path = key
                    ready.append(Invalidation(cell_name, source_path, meta["first"], meta["kind"]))
                    del self._entries[key]
            self._drained_total += len(ready)
        ready.sort(key=lambda inv: (inv.cell_name, str(inv.source_path)))
        return ready

    def requeue(self, invalidations, *, reason: str = "handler_failure") -> int:
        """Restore a dequeued batch after a handler failure or deferral.

        The original observation time is retained, so a retry is immediately
        eligible when its quiet window already elapsed. If a newer callback
        has already enqueued the same key, retain that newer event's kind but
        make the combined entry eligible at the earlier deadline. Capacity
        overflow still requires reconciliation, which remains the durable
        correctness backstop when a retry cannot fit in memory.

        ``reason`` controls observability only: ``handler_failure`` increments
        ``failed_total``; ``deferred`` and ``backoff`` have separate counters.
        Returns the number of entries restored or merged back into the queue.
        """
        if reason not in {"handler_failure", "deferred", "backoff"}:
            raise ValueError(f"unknown invalidation requeue reason: {reason}")
        restored = 0
        failed = 0
        with self._lock:
            for inv in invalidations:
                failed += 1
                key = (inv.cell_name, inv.source_path)
                existing = self._entries.get(key)
                if existing is None:
                    if len(self._entries) >= self.max_size:
                        self._mark_reconciliation_required_locked({inv.cell_name})
                        self._dropped_total += 1
                        continue
                    self._entries[key] = {
                        "first": inv.observed_at,
                        "deadline": inv.observed_at + self.quiet_window,
                        "kind": inv.kind,
                    }
                else:
                    existing["first"] = min(existing["first"], inv.observed_at)
                    existing["deadline"] = min(
                        existing["deadline"], inv.observed_at + self.quiet_window,
                    )
                restored += 1
            self._requeued_total += restored
            if reason == "handler_failure":
                # Count every affected invalidation, including one that could
                # only fall back to full reconciliation because the queue was
                # full.
                self._failed_total += failed
            elif reason == "deferred":
                self._deferred_total += failed
            else:
                self._backoff_total += failed
        return restored

    @staticmethod
    def _debt_cells(cell_names) -> set[str]:
        if cell_names is None:
            return {_UNKNOWN_DEBT_CELL}
        if isinstance(cell_names, str):
            return {cell_names}
        return {str(name) for name in cell_names}

    def _mark_reconciliation_required_locked(self, cells: set[str]) -> None:
        if not cells:
            return
        self._debt_epoch += 1
        for cell in cells:
            self._reconciliation_debt[cell] = self._debt_epoch

    def reconciliation_required(self, cell_name: str | None = None) -> bool:
        """Return any debt, or debt relevant to one cell when named."""
        with self._lock:
            if cell_name is None:
                return bool(self._reconciliation_debt)
            return cell_name in self._reconciliation_debt

    def reconciliation_debt_generation(self, cell_name: str) -> int | None:
        """Return the current debt generation for compare-and-clear acks."""
        with self._lock:
            return self._reconciliation_debt.get(cell_name)

    def reconciliation_debt_cells(self) -> tuple[str, ...]:
        """Return the named debt scopes for health and authority routing."""
        with self._lock:
            return tuple(sorted(self._reconciliation_debt))

    def mark_reconciliation_required(self, cell_names=None) -> None:
        """Record reconciliation debt for one or more cells.

        Omitting scope preserves the legacy conservative behavior and marks
        unknown/global debt. Callers that know the invalidation's cell should
        always pass it so another cell cannot falsely acknowledge the debt.
        """
        with self._lock:
            self._mark_reconciliation_required_locked(self._debt_cells(cell_names))

    def clear_reconciliation_required(self, cell_names=None, *,
                                      through_generation: int | None = None) -> None:
        """Clear all legacy debt, or only a proven named generation.

        ``through_generation`` is a compare-and-clear guard: debt created
        after an authority started its scan remains owed.
        """
        with self._lock:
            if cell_names is None:
                self._reconciliation_debt.clear()
            else:
                for cell in self._debt_cells(cell_names):
                    generation = self._reconciliation_debt.get(cell)
                    if generation is not None and (
                        through_generation is None or generation <= through_generation
                    ):
                        del self._reconciliation_debt[cell]

    def stats(self) -> dict:
        with self._lock:
            return {
                "pending": len(self._entries),
                "queued_total": self._queued_total,
                "coalesced_total": self._coalesced_total,
                # `drained_total` is the legacy name for dequeues. It does
                # not imply the handler acknowledged the work successfully.
                "drained_total": self._drained_total,
                "dequeued_total": self._drained_total,
                "requeued_total": self._requeued_total,
                "deferred_total": self._deferred_total,
                "backoff_total": self._backoff_total,
                "failed_total": self._failed_total,
                "dropped_total": self._dropped_total,
                "reconciliation_required": bool(self._reconciliation_debt),
                "reconciliation_required_cells": sorted(self._reconciliation_debt),
            }


# ─────────────────────────────────────────────────────────────────────────
# Watchdog observer adapter
# ─────────────────────────────────────────────────────────────────────────

def _make_handler(registration: WatchRegistration, queue: InvalidationQueue):
    """Build a watchdog FileSystemEventHandler bound to one registration
    and queue. Deferred import — watchdog is a runtime dependency but the
    rest of this module (queue, records, config) must stay importable even
    if the package is somehow absent (e.g. isolated unit tests).
    """
    from watchdog.events import FileSystemEventHandler

    class _Handler(FileSystemEventHandler):
        def _enqueue(self, path_str, kind):
            if not path_str:
                return
            # Observer thread: reject by string/pattern first, then resolve
            # exactly once for events that survive.
            if not registration.prefilter(str(path_str)):
                return
            path = Path(path_str)
            try:
                canonical = path.resolve()
            except OSError:
                canonical = path
            if not registration.matches_resolved(canonical):
                return
            if registration.reconcile_only:
                queue.mark_reconciliation_required(registration.cell_name)
                print(
                    f"[watch] publication changed: {registration.cell_name}",
                    file=sys.stderr,
                )
                return
            queue.put(Invalidation(registration.cell_name, canonical, time.monotonic(), kind))

        def on_created(self, event):
            if event.is_directory:
                return
            self._enqueue(event.src_path, "created")

        def on_modified(self, event):
            if event.is_directory:
                return
            self._enqueue(event.src_path, "modified")

        def on_moved(self, event):
            if event.is_directory:
                return
            self._enqueue(event.dest_path, "moved")
            self._gone(event.src_path)  # old path may be stale

        # Deletes carry no content to validate or sync — reconciliation
        # (and _raw_sources staying put) is the correctness path for
        # removals, not the event queue.
        def on_deleted(self, event):
            if not event.is_directory:
                self._gone(event.src_path)

        def _gone(self, path_str):
            # Only a file this database could hold: a tool's temporary files
            # come and go all day, and each would cost a full reconciliation.
            if path_str and registration.prefilter(str(path_str)):
                queue.mark_reconciliation_required(registration.cell_name)

    return _Handler()


def _close_leaked(error) -> None:
    """Give back the inotify instance of a watch that was refused half-way.

    watchdog opens the instance, then adds one watch for each folder; when the
    system refuses one of those it raises and leaves the instance open. Every
    later try would take another, until none is left for any program.
    """
    trace = error.__traceback__
    while trace is not None:
        owner = trace.tb_frame.f_locals.get("self")
        if type(owner).__name__ == "Inotify" and hasattr(owner, "_inotify_fd") and not owner._closed:
            owner._closed = True
            for name in ("_inotify_fd", "_kill_r", "_kill_w"):
                try:
                    os.close(getattr(owner, name))
                except (AttributeError, OSError):
                    pass
        trace = trace.tb_next


def _limit(name: str) -> str:
    """What Linux allows one person's programs together; the lower of its two settings."""
    values = []
    for path in (f"/proc/sys/fs/inotify/max_user_{name}", f"/proc/sys/user/max_inotify_{name}"):
        try:
            values.append(int(Path(path).read_text()))
        except (OSError, ValueError):
            pass
    return f"{min(values):,}" if values else "a limited number of"


def refusal_words(root, error: str | None, code: int | None, documents_every: float | None = None) -> str:
    """What a person is told when a folder cannot be followed. ``documents_every`` is
    the seconds between whole checks of a document folder; None is a session folder."""
    late = ("New messages are found within 30 seconds, not at once.\n" if documents_every is None else
            f"Changes in {root} are found within {max(1, round(documents_every / 60))} min, not at once.\n")
    if sys.platform == "linux" and code in (errno.EMFILE, errno.ENOSPC):
        what = (f"{_limit('instances')} file watchers" if code == errno.EMFILE
                else f"{_limit('watches')} watched folders")
        return (late +
                f"Linux allows your programs {what} together, and all are taken.\n"
                "Nothing is lost, and there is nothing you must do. flex goes back to instant updates\n"
                "when one is free. Closing programs you no longer need, such as old agents, frees some.")
    return (late +
            f"The system does not report changes in {root}: {error or 'unknown reason'}.\n"
            "Nothing is lost. flex tries again by itself.")


class Watcher:
    """Owns a watchdog Observer bound to one WatchRegistration + queue.

    `healthy` reflects whether the backend is currently expected to be
    delivering events. It goes False on start failure, backend thread
    death, or an explicit mark_unhealthy() call (e.g. queue overflow) —
    callers should force reconciliation whenever this is False.
    """

    def __init__(self, registration: WatchRegistration, queue: InvalidationQueue):
        self.registration = registration
        self.queue = queue
        self._observer = None
        self.backend: Optional[str] = None
        self.healthy: bool = False
        self.last_error: Optional[str] = None
        self.last_errno: Optional[int] = None

    def start(self) -> bool:
        try:
            from watchdog.observers import Observer
        except ImportError as e:
            self.last_error = f"watchdog not installed: {e}"
            self.healthy = False
            return False

        if not Path(self.registration.root).exists():
            self.last_error = f"watch root does not exist: {self.registration.root}"
            self.healthy = False
            return False

        try:
            observer = Observer()
            handler = _make_handler(self.registration, self.queue)
            observer.schedule(
                handler, str(self.registration.root), recursive=self.registration.recursive
            )
            # Publish the backend before start() so a concurrent service stop
            # can interrupt an expensive recursive watch initialization.
            self._observer = observer
            observer.start()
        except Exception as e:
            self.last_error = str(e)
            self.last_errno = getattr(e, "errno", None)
            self.healthy = False
            _close_leaked(e)
            try:
                observer.stop()
            except Exception:
                pass
            self._observer = None
            return False

        self.backend = type(observer).__name__
        self.healthy = True
        self.last_error = self.last_errno = None
        if self.registration.reconcile_only:
            print(
                f"[watch] publication observer ready: "
                f"{self.registration.cell_name} ({self.registration.root})",
                file=sys.stderr,
            )
        return True

    def is_alive(self) -> bool:
        if self._observer is None:
            return False
        try:
            return bool(self._observer.is_alive())
        except Exception:
            return False

    def check_health(self) -> bool:
        """Re-check backend liveness; flips healthy False (and records why)
        if the observer thread died after a successful start. Idempotent."""
        if self._observer is None:
            return self.healthy
        if self.healthy and not self.is_alive():
            self.healthy = False
            self.last_error = self.last_error or "observer thread died"
            self.queue.mark_reconciliation_required(self.registration.cell_name)
        return self.healthy

    def mark_unhealthy(self, reason: str) -> None:
        self.healthy = False
        self.last_error = reason
        self.queue.mark_reconciliation_required(self.registration.cell_name)

    def request_stop(self) -> None:
        """Ask the observer to stop without waiting for its thread."""
        observer = self._observer
        if observer is None:
            return
        try:
            observer.stop()
        except Exception as e:
            self.last_error = str(e)
        self.healthy = False

    def join(self, timeout: float = 5.0) -> None:
        """Wait for a previously stopped observer and release it."""
        observer = self._observer
        self._observer = None
        if observer is None:
            return
        try:
            observer.join(timeout=max(0.0, timeout))
        except Exception as e:
            self.last_error = str(e)
        self.healthy = False

    def stop(self, timeout: float = 5.0) -> None:
        self.request_stop()
        self.join(timeout=timeout)


class WatcherSet:
    """Small lifecycle facade over several root observers sharing one queue."""

    def __init__(self, registrations, queue: InvalidationQueue, *,
                 now=time.monotonic,
                 rebuild_min_s: float = REBUILD_BACKOFF_MIN_S,
                 rebuild_max_s: float = REBUILD_BACKOFF_MAX_S):
        self.queue = queue
        self._now = now
        self._rebuild_min = rebuild_min_s
        self._rebuild_max = rebuild_max_s
        # Per-registration rebuild state: delay, retry_at, started.
        self._rebuild: dict = {}
        self._rebuild_thread = None
        self.watchers = [Watcher(reg, queue) for reg in registrations]
        self.backend = None
        self.healthy = False
        self.last_error = None
        self._starting = False
        self._start_thread = None
        self._stop_requested = False

    def start(self) -> bool:
        self._starting = True
        failures = []
        try:
            for watcher in self.watchers:
                if self._stop_requested:
                    break
                if not watcher.start():
                    failures.append(f"{watcher.registration.root}: {watcher.last_error}")
            self.backend = ",".join(sorted({w.backend for w in self.watchers if w.backend})) or None
            self.healthy = (
                bool(self.watchers) and not failures and not self._stop_requested
            )
            self.last_error = "; ".join(failures) or None
            if failures:
                self.queue.mark_reconciliation_required(
                    watcher.registration.cell_name for watcher in self.watchers
                )
            return self.healthy
        finally:
            self._starting = False
            print(
                f"[watch] initialization complete: "
                f"{sum(w.healthy for w in self.watchers)}/{len(self.watchers)} roots ready"
                + (f"; {self.last_error}" if self.last_error else ""),
                file=sys.stderr,
            )

    def refused(self, documents_every=lambda database: None) -> list[dict]:
        """The folders whose changes are not reported now, with words for a person.

        One not started yet has no error and is not among them.
        """
        return [{"database": w.registration.cell_name, "folder": str(w.registration.root),
                 "message": refusal_words(w.registration.root, w.last_error, w.last_errno,
                                          documents_every(w.registration.cell_name))}
                for w in list(self.watchers)
                if not w.healthy and w.last_error and not w.registration.reconcile_only]

    def start_background(self) -> None:
        """Initialize recursive observers without blocking structural capture."""
        if self._start_thread is not None and self._start_thread.is_alive():
            return
        self._stop_requested = False
        self._starting = True
        self.healthy = bool(self.watchers)
        self._start_thread = threading.Thread(
            target=self.start,
            name="flex-watch-start",
            daemon=True,
        )
        self._start_thread.start()

    def check_health(self) -> bool:
        # Reconciliation already runs immediately at worker startup. Do not
        # declare every not-yet-started observer dead while recursive watch
        # installation proceeds in the background.
        if self._starting:
            return True
        dead = [w for w in self.watchers if not w.check_health()]
        self.healthy = bool(self.watchers) and not dead
        if dead:
            self.last_error = "; ".join(
                f"{w.registration.root}: {w.last_error or 'unhealthy'}" for w in dead
            )
            # Debt is marked once, on each watcher's healthy->dead transition
            # (Watcher.check_health), and once more after a successful
            # rebuild. Re-marking here every step would bump the debt epoch
            # forever and no reconcile could ever clear it.
            self._schedule_rebuilds(dead)
        return self.healthy

    def _schedule_rebuilds(self, dead) -> None:
        if self._stop_requested:
            return
        now = self._now()
        due = []
        for w in dead:
            st = self._rebuild.setdefault(
                w.registration,
                {"delay": self._rebuild_min, "retry_at": None, "started": None},
            )
            if st["retry_at"] is None:
                if st["started"] is not None and now - st["started"] >= self._rebuild_max:
                    st["delay"] = self._rebuild_min  # it ran long enough; reset
                st["retry_at"] = now + st["delay"]
                print(
                    f"[watch] unhealthy root {w.registration.root} "
                    f"({w.last_error or 'unhealthy'}); rebuild in {st['delay']:.0f}s",
                    file=sys.stderr,
                )
            if now >= st["retry_at"]:
                due.append(w)
        if due and (self._rebuild_thread is None or not self._rebuild_thread.is_alive()):
            self._rebuild_thread = threading.Thread(
                target=self._rebuild_watchers, args=(due,),
                name="flex-watch-rebuild", daemon=True,
            )
            self._rebuild_thread.start()

    def _rebuild_watchers(self, due) -> None:
        for old in due:
            if self._stop_requested:
                return
            reg = old.registration
            st = self._rebuild[reg]
            try:
                old.stop(timeout=2.0)
            except Exception:
                pass
            new = Watcher(reg, self.queue)
            ok = new.start()
            if self._stop_requested:
                new.stop()
                return
            try:
                self.watchers[self.watchers.index(old)] = new
            except ValueError:
                new.stop()
                return
            now = self._now()
            st["delay"] = min(st["delay"] * 2, self._rebuild_max)
            if ok:
                st["started"] = now
                st["retry_at"] = None
                # Events between death and rebuild were lost: owe exactly one
                # reconcile, which clears normally now that debt is stable.
                self.queue.mark_reconciliation_required(reg.cell_name)
                print(f"[watch] rebuilt observer: {reg.cell_name} ({reg.root})",
                      file=sys.stderr)
            else:
                st["retry_at"] = now + st["delay"]
                print(f"[watch] rebuild failed: {reg.cell_name} ({reg.root}): "
                      f"{new.last_error}; next attempt in {st['delay']:.0f}s",
                      file=sys.stderr)

    def mark_unhealthy(self, reason: str) -> None:
        self.healthy = False
        self.last_error = reason
        self.queue.mark_reconciliation_required(
            watcher.registration.cell_name for watcher in self.watchers
        )

    def stop(self, timeout: float = 5.0) -> None:
        # Stop every backend first, then share one deadline across joins.
        # A per-watcher timeout makes shutdown grow as roots * timeout,
        # which with many roots exceeds systemd's service deadline.
        self._stop_requested = True
        for watcher in self.watchers:
            watcher.request_stop()
        deadline = time.monotonic() + max(0.0, timeout)
        for thread in (self._start_thread, self._rebuild_thread):
            if thread is not None:
                thread.join(timeout=max(0.0, deadline - time.monotonic()))
        for watcher in list(self.watchers):
            watcher.join(timeout=max(0.0, deadline - time.monotonic()))
        self.healthy = False
