"""
Flex daemon — local capture/watch process plus optional background loops.

Usage:
    python -m flex.daemon                                  # all loops
    python -m flex.daemon --interval 5                     # custom local scan interval
    python -m flex.daemon --no-background                  # disable background tasks
    python -m flex.daemon --no-refresh                     # disable refresh cycle
    python -m flex.daemon --no-refresh --no-background     # local worker service

Systemd:
    flex-worker.service runs local-only.
    flex-refresh.timer runs python -m flex.refresh on a schedule.
"""

import argparse
import os
import sys
import threading
import time


def _load_secrets():
    """Load ~/.flex/secrets into environment (KEY=VALUE format)."""
    import os, stat
    from pathlib import Path
    secrets_path = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex")) / "secrets"
    if secrets_path.exists():
        # Fix permissions if world-readable (should be 600)
        mode = secrets_path.stat().st_mode
        if mode & (stat.S_IRGRP | stat.S_IROTH):
            try:
                secrets_path.chmod(0o600)
            except OSError:
                pass
        for line in secrets_path.read_text().splitlines():
            line = line.strip()
            if '=' in line and not line.startswith('#'):
                key, _, val = line.partition('=')
                os.environ.setdefault(key.strip(), val.strip())


def _background_tick_loop(interval: int = 60):
    """Background task loop. Hook-driven — no-op if no hook registered."""
    while True:
        try:
            from flex.registry import get_hook
            _poll = get_hook("daemon_tick")
            if _poll:
                _poll()
        except Exception as e:
            print(f"[background] Error: {e}", file=sys.stderr)
        time.sleep(interval)


def _refresh_loop(interval: int = 60):
    """Refresh cells on a timer. Reads the registry, runs what's due.

    Ticks every `interval` seconds (default 60). Each tick calls
    run_due_refreshes() which checks per-cell intervals and only
    runs cells that are actually due.
    """
    # Wait 30s on startup to let the local scan get ahead
    time.sleep(30)

    while True:
        try:
            from flex.refresh import run_due_refreshes

            results = run_due_refreshes()

            if results:
                ok = sum(1 for v in results.values() if v == 'ok')
                errors = sum(1 for v in results.values() if v.startswith('error'))
                print(f"[refresh] {ok} ok, {errors} errors: "
                      f"{', '.join(results.keys())}", file=sys.stderr)

                # Post-refresh sync hook
                any_hooked = any(
                    'hooked' in str(v) for v in results.values()
                )
                if any_hooked:
                    from flex.registry import get_hook
                    _sync = get_hook("post_refresh_hook")
                    if _sync:
                        try:
                            _sync()
                        except Exception as e:
                            print(f"[refresh] Post-refresh hook failed: {e}", file=sys.stderr)

        except Exception as e:
            print(f"[refresh] Error: {e}", file=sys.stderr)

        time.sleep(interval)


def _lifecycle_workers() -> int:
    """Child slots for the local lifecycle. A semantic job needs one slot free
    beyond the rest: with only 4 a slow reconcile or two plus a burst of events
    leaves embedding with no turn at all."""
    return max(2, int(os.environ.get("FLEX_LIFECYCLE_WORKERS", "6")))


def _main():
    _load_secrets()
    from flex.registry import load_plugins
    load_plugins()

    # Prevent duplicate daemon instances
    from pathlib import Path as _Path
    from flex.portable import lock as _lock
    _lock_path = _Path(os.environ.get("FLEX_HOME", _Path.home() / ".flex")) / "daemon.lock"
    _lock_path.parent.mkdir(parents=True, exist_ok=True)
    _lock_fd = open(_lock_path, 'w')
    try:
        _lock(_lock_fd)
    except BlockingIOError:
        print("[flex-daemon] Another instance is already running. Exiting.", file=sys.stderr)
        sys.exit(1)

    parser = argparse.ArgumentParser(description="Flex daemon — local capture/watch lifecycle")
    parser.add_argument("--interval", type=int, default=2,
                        help="Local database scan interval in seconds (default: 2)")
    parser.add_argument("--remote-interval", type=int, default=60,
                        help="Remote poll interval in seconds (default: 60)")
    parser.add_argument("--refresh-interval", type=int, default=1800,
                        help="Remote-pull refresh interval in seconds (default: 1800 = 30min)")
    parser.add_argument("--no-background", action="store_true",
                        help="Disable background tasks")
    parser.add_argument("--no-refresh", action="store_true",
                        help="Disable refresh cycle")
    args = parser.parse_args()

    print("[flex-daemon] Starting unified daemon", file=sys.stderr)
    print(f"  Local scan:      {args.interval}s", file=sys.stderr)
    print(f"  Background:      {'disabled' if args.no_background else f'{args.remote_interval}s'}",
          file=sys.stderr)
    print(f"  Refresh:         {'disabled' if args.no_refresh else f'{args.refresh_interval}s'}",
          file=sys.stderr)

    # Thread 1: background tasks (plugin-driven)
    if not args.no_background:
        t = threading.Thread(
            target=_background_tick_loop,
            kwargs={"interval": args.remote_interval},
            daemon=True,
        )
        t.start()

    # Thread 2: refresh cycle (installed modules)
    if not args.no_refresh:
        t = threading.Thread(
            target=_refresh_loop,
            kwargs={"interval": args.refresh_interval},
            daemon=True,
        )
        t.start()

    # One local owner for every provider. Detection may be disabled or still
    # initializing; startup/offline reconciliation never depends on it.
    from flex.watch import InvalidationQueue, load_watch_config
    from flex.lifecycle_worker import LocalLifecycle
    config = load_watch_config()
    queue = InvalidationQueue(
        quiet_window=config.quiet_window, max_latency=config.max_latency,
        max_size=config.queue_max,
    )
    owner = LocalLifecycle(queue, workers=_lifecycle_workers())

    def _shutdown(signum=None, frame=None):
        owner.stopping.set()

    import signal
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    owner.run(args.interval)


def main():
    """Run the daemon with a process-scoped single-model-owner contract."""
    previous = os.environ.get("FLEX_EMBED_SERVICE_ONLY")
    # Set this before plugins import compiler modules so no worker-local model
    # singleton can form. Restore only if the daemon exits (mainly test seams).
    os.environ["FLEX_EMBED_SERVICE_ONLY"] = "1"
    try:
        return _main()
    finally:
        if previous is None:
            os.environ.pop("FLEX_EMBED_SERVICE_ONLY", None)
        else:
            os.environ["FLEX_EMBED_SERVICE_ONLY"] = previous


if __name__ == "__main__":
    main()
