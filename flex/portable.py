"""The few things Unix and Windows do differently that flex relies on: file locks, ending a process with its
children, asking whether a process is alive, and waiting for a child to say something."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

WINDOWS = sys.platform == "win32"

if WINDOWS:
    import ctypes
    import msvcrt
    from ctypes import wintypes

    # A Windows lock forbids others to read the bytes it covers, so it is taken far past anything a lock file holds.
    _LOCKED_BYTE = 1 << 30
else:
    import fcntl
    import select


def lock(handle, *, wait: bool = False) -> None:
    """Take the file's one exclusive lock, which the system releases if the process dies. Without wait, a lock
    that another holds raises BlockingIOError."""
    if not WINDOWS:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        return
    while True:
        os.lseek(handle.fileno(), _LOCKED_BYTE, os.SEEK_SET)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            return
        except OSError as error:
            if not wait:
                raise BlockingIOError(str(error)) from error
            time.sleep(0.05)


def unlock(handle) -> None:
    if not WINDOWS:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        return
    os.lseek(handle.fileno(), _LOCKED_BYTE, os.SEEK_SET)
    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


def kill_tree(pid: int) -> None:
    """End a child started with start_new_session, and everything it started. Gone already is not an error."""
    if WINDOWS:
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(pid)], capture_output=True)
        return
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def forget_starts(*services: str) -> None:
    """systemd starts a service only so many times in some minutes, which stops one that keeps crashing. A start that
    somebody asked for is no crash: without this, setting flex up a few times over leaves the worker down."""
    try:
        subprocess.run(["systemctl", "--user", "reset-failed", *services], capture_output=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        pass        # the start itself says what is wrong


def load_service(domain: str, label: str, plist) -> None:
    """Make launchd run this definition of a service, in place of one it runs already. launchd answers before a service it
    stops has ended, and refuses to load it again until then. Raises RuntimeError with what launchd said."""
    def ask(*words: str) -> subprocess.CompletedProcess:
        return subprocess.run(["launchctl", *words], capture_output=True, text=True, errors="replace", timeout=60)

    until = time.monotonic() + 60
    if ask("print", f"{domain}/{label}").returncode == 0:
        ask("bootout", f"{domain}/{label}")
        while ask("print", f"{domain}/{label}").returncode == 0 and time.monotonic() < until:
            time.sleep(0.5)
    while (done := ask("bootstrap", domain, str(plist))).returncode:
        if time.monotonic() > until:
            raise RuntimeError(f"launchctl bootstrap {label}: {(done.stderr or done.stdout).strip()}")
        time.sleep(1)


def _children(pid: int) -> list[int]:
    found = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True).stdout.split()
    return [below for child in map(int, found) for below in (child, *_children(child))]


def run(line: list[str], *, input: str | None = None, timeout: float | None = None, env: dict | None = None) -> subprocess.CompletedProcess:
    """subprocess.run with its output kept, whose timeout ends what the child started too. Only Linux does that by itself:
    elsewhere the child is stopped and a search it began runs on. The child stays in this process's group, so that a
    service manager that stops this process still stops it."""
    child = subprocess.Popen(line, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
    try:
        out, err = child.communicate(input, timeout)
    except BaseException:
        if sys.platform == "win32":
            kill_tree(child.pid)
        else:
            for pid in (*_children(child.pid), child.pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        child.communicate()
        raise
    return subprocess.CompletedProcess(line, child.returncode, out, err)


def alive(pid: int) -> bool:
    """Whether a process is running. On Windows os.kill with signal 0 would interrupt it instead of asking."""
    if not WINDOWS:
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False
    kernel = ctypes.windll.kernel32
    handle = kernel.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
    if not handle:
        return False
    code = wintypes.DWORD()
    kernel.GetExitCodeProcess(handle, ctypes.byref(code))
    kernel.CloseHandle(handle)
    return code.value == 259  # STILL_ACTIVE


def readable(pipe, seconds: float) -> bool:
    """Whether a child's pipe has something to read, or has closed, within the time. Windows' select takes
    sockets only."""
    if not WINDOWS:
        return bool(select.select([pipe], [], [], seconds)[0])
    handle = msvcrt.get_osfhandle(pipe.fileno())
    until, waiting = time.monotonic() + seconds, wintypes.DWORD()
    while True:
        if not ctypes.windll.kernel32.PeekNamedPipe(wintypes.HANDLE(handle), None, 0, None, ctypes.byref(waiting), None):
            return True  # closed: the read says so
        if waiting.value:
            return True
        if time.monotonic() >= until:
            return False
        time.sleep(0.01)
