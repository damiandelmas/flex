"""The session lane: new lines of a Claude Code session stored as they are written.

The lifecycle worker runs one job per database, in a new process each time, so
a message waited behind an embedding turn and a two-second import. Session
files get a lane of their own: one child process that stays up with the
database open, is handed the files that changed, stores their new lines and
answers. It never embeds. It does not take the database's job lease, since not
waiting for those jobs is its purpose; the reader decides what to store under
SQLite's own write lock, so the lane and a reconcile cannot take the same line.
The periodic reconcile remains the authority: files the lane fails on are tried
three times and then left to it.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from dataclasses import replace

from flex.portable import kill_tree, readable

QUIET_S = 0.1          # wait for this much silence on a file
MAX_LATENCY_S = 0.5    # but no longer than this while it keeps changing
ANSWER_TIMEOUT_S = 120
MAX_AGE_S = 3600       # a fresh child each hour, so nothing it caches grows old
RETRY_S = 5
TRIES = 3


class SessionLane:
    """Owns the child, and the thread that hands it changed files."""

    def __init__(self, cell_name, cell_path, queue, *, stopping, log_path, now=time.monotonic):
        self.cell_name, self.cell_path = cell_name, str(cell_path)
        self.queue, self.log_path, self.now = queue, log_path, now
        self.worker_stopping, self.stopped = stopping, threading.Event()
        self.failed = {}            # path -> times tried
        self.proc = None
        self.started = 0.0
        self.batches = self.failures = 0
        self.last_ok = None
        self.thread = threading.Thread(target=self._run, name="flex-session-lane", daemon=True)

    def start(self):
        self.thread.start()
        return self

    @property
    def alive(self):
        return self.thread.is_alive()

    @property
    def stopping(self):
        return self.stopped.is_set() or self.worker_stopping.is_set()

    def stop(self):
        self.stopped.set()
        self.thread.join(timeout=5)

    def status(self):
        proc = self.proc
        return {"alive": self.alive, "pid": proc.pid if proc else None,
                "batches": self.batches, "failures": self.failures, "last_ok": self.last_ok}

    def _run(self):
        while not self.stopping:
            events = self.queue.drain_ready(
                self.now(), only=self.cell_name, quiet=QUIET_S, max_latency=MAX_LATENCY_S)
            if events:
                try:
                    self._ask([str(e.source_path) for e in events])
                    for e in events:
                        self.failed.pop(e.source_path, None)
                except Exception as exc:
                    self._retry(events, exc)
            else:
                time.sleep(0.05)
        self._stop_child()

    def _retry(self, events, exc):
        """Put the batch back for a few seconds from now, a few times. A file that
        keeps failing must not make a reconcile due each time: that one would
        fail on it too, and hold back the database's embedding."""
        self.failures += 1
        again = []
        for e in events:
            self.failed[e.source_path] = tries = self.failed.get(e.source_path, 0) + 1
            if tries < TRIES:
                again.append(e)
            else:
                del self.failed[e.source_path]
        print(f"[session-lane] {exc}; {len(again)} file(s) tried again, "
              f"{len(events) - len(again)} left to the reconcile", file=sys.stderr)
        for e in again:
            self.queue.put(replace(e, observed_at=self.now() + RETRY_S))

    def _ask(self, paths):
        if self.proc is None or self.proc.poll() is not None or self.now() - self.started > MAX_AGE_S:
            self._stop_child()
            self._start_child()
        try:
            stats = self._exchange(paths)
        except Exception:
            self._stop_child()      # nothing it might still answer is worth reading
            raise
        if stats.get("error") or stats.get("failed") or stats.get("backoff_pending"):
            raise RuntimeError(f"batch incomplete: {stats}")
        self.batches += 1
        self.last_ok = time.time()

    def _exchange(self, paths):
        self.proc.stdin.write(json.dumps({"paths": paths}).encode() + b"\n")
        self.proc.stdin.flush()
        deadline, answer = self.now() + ANSWER_TIMEOUT_S, b""
        while not answer.endswith(b"\n"):
            left = deadline - self.now()
            if left <= 0:
                raise TimeoutError(f"no answer in {ANSWER_TIMEOUT_S} s")
            if self.stopping:
                raise InterruptedError("worker stopping")
            if readable(self.proc.stdout, min(left, 0.5)):
                piece = os.read(self.proc.stdout.fileno(), 65536)
                if not piece:
                    raise RuntimeError(f"child ended with {self.proc.poll()}")
                answer += piece
        return json.loads(answer)

    def _start_child(self):
        with open(self.log_path, "a") as log:
            self.proc = subprocess.Popen(
                [sys.executable, "-P", "-m", "flex.session_lane", self.cell_path],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, bufsize=0,
                start_new_session=True, env={**os.environ, "FLEX_EMBED_SERVICE_ONLY": "1"})
        self.started = self.now()

    def _stop_child(self):
        proc, self.proc = self.proc, None
        if proc is None:
            return
        kill_tree(proc.pid)
        proc.wait()
        proc.stdin.close()
        proc.stdout.close()


def serve(cell_path: str) -> None:
    """The child: one JSON line of changed paths in, one JSON line of counts out."""
    out = os.fdopen(os.dup(1), "w")
    os.dup2(2, 1)       # anything a library prints goes to the log, not into an answer
    from flex.lifecycle_jobs import _connection
    from flex.modules.claude_code.compile.worker import sync_session_paths
    db, opened = None, None
    for line in sys.stdin:
        try:
            # Maintenance can put a rebuilt database in this one's place; an open
            # connection would go on writing to the file that was removed.
            on_disk = os.stat(cell_path)
            if opened != (on_disk.st_dev, on_disk.st_ino):
                if db is not None:
                    db.close()
                db, opened = _connection({"path": cell_path}), (on_disk.st_dev, on_disk.st_ino)
            # No size is remembered between batches: the reconcile, in another
            # process, records sizes too, and the database holds the latest.
            stats = sync_session_paths(db, json.loads(line)["paths"], {}, {})
        except Exception as exc:
            if db is not None and db.in_transaction:
                db.rollback()
            stats = {"error": f"{type(exc).__name__}: {exc}"}
        out.write(json.dumps(stats) + "\n")
        out.flush()


if __name__ == "__main__":
    serve(sys.argv[1])
