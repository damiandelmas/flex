"""Cross-process contract tests for the OS semantic admission lease."""

from __future__ import annotations

import multiprocessing
import os
import time

import pytest


pytestmark = pytest.mark.unit


def _hold_lease(home: str, ready, release, abrupt: bool = False) -> None:
    os.environ["FLEX_HOME"] = home
    from flex.admission import try_heavy_lease

    with try_heavy_lease(detail="test holder") as lease:
        assert lease.acquired
        ready.set()
        if abrupt:
            os._exit(0)
        release.wait(10)


def _wait_for_lease(home: str, result) -> None:
    os.environ["FLEX_HOME"] = home
    from flex.admission import try_heavy_lease

    with try_heavy_lease(detail="waiting refresh", timeout_s=3) as lease:
        result.put(lease.acquired)


def _aggressive_contender(home: str, stop) -> None:
    os.environ["FLEX_HOME"] = home
    from flex.admission import try_heavy_lease

    while not stop.is_set():
        lease = try_heavy_lease(detail="capture contender")
        lease.close()


def test_os_lease_contends_across_processes_and_releases_after_death(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    ready, release = ctx.Event(), ctx.Event()
    proc = ctx.Process(target=_hold_lease, args=(str(tmp_path), ready, release))
    proc.start()
    assert ready.wait(10)

    old = os.environ.get("FLEX_HOME")
    os.environ["FLEX_HOME"] = str(tmp_path)
    try:
        from flex.admission import try_heavy_lease
        contender = try_heavy_lease(detail="contender")
        assert not contender.acquired
        proc.terminate()
        proc.join(10)
        assert proc.exitcode is not None
        with try_heavy_lease(detail="after death") as lease:
            assert lease.acquired
    finally:
        if old is None:
            os.environ.pop("FLEX_HOME", None)
        else:
            os.environ["FLEX_HOME"] = old
        if proc.is_alive():
            proc.terminate()
            proc.join()


def test_bounded_waiter_claims_release_despite_nonblocking_contenders(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    ready, release, stop = ctx.Event(), ctx.Event(), ctx.Event()
    holder = ctx.Process(target=_hold_lease, args=(str(tmp_path), ready, release))
    holder.start()
    assert ready.wait(10)
    result = ctx.Queue()
    waiter = ctx.Process(target=_wait_for_lease, args=(str(tmp_path), result))
    contender = ctx.Process(target=_aggressive_contender, args=(str(tmp_path), stop))
    waiter.start()
    contender.start()
    try:
        time.sleep(0.1)  # let the waiter enter its bounded admission window
        release.set()
        assert result.get(timeout=10) is True
        waiter.join(10)
        assert waiter.exitcode == 0
    finally:
        stop.set()
        for proc in (holder, waiter, contender):
            if proc.is_alive():
                proc.terminate()
            proc.join(10)


def test_bounded_admission_times_out_without_acquiring(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    ready, release = ctx.Event(), ctx.Event()
    proc = ctx.Process(target=_hold_lease, args=(str(tmp_path), ready, release))
    proc.start()
    assert ready.wait(10)
    old = os.environ.get("FLEX_HOME")
    os.environ["FLEX_HOME"] = str(tmp_path)
    try:
        from flex.admission import try_heavy_lease
        start = time.monotonic()
        lease = try_heavy_lease(timeout_s=0.12)
        assert not lease.acquired
        assert time.monotonic() - start >= 0.1
    finally:
        release.set()
        proc.join(10)
        if old is None:
            os.environ.pop("FLEX_HOME", None)
        else:
            os.environ["FLEX_HOME"] = old


def test_stale_json_receipt_never_blocks_admission(tmp_path, monkeypatch):
    monkeypatch.setenv("FLEX_HOME", str(tmp_path))
    tmp_path.mkdir(exist_ok=True)
    (tmp_path / "semantic-work.json").write_text('{"pid": 1, "detail": "stale"}')

    from flex.admission import heavy_work_active, try_heavy_lease

    assert heavy_work_active()["active"] is False
    with try_heavy_lease(detail="fresh") as lease:
        assert lease.acquired


