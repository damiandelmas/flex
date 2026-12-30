"""Ending and restarting what flex starts. A search that is stopped for taking too long leaves nothing running. On Linux the child's own child dies with it anyway;
here it is one that would not."""
import subprocess
import sys
import time

import pytest

from flex import portable

STARTS_ANOTHER = """import subprocess, sys, time
p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
open(sys.argv[1], "w").write(str(p.pid)); time.sleep(60)"""


def test_a_timeout_ends_what_the_child_started(tmp_path):
    note = tmp_path / "pid"
    began = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        portable.run([sys.executable, "-c", STARTS_ANOTHER, str(note)], timeout=3)
    assert time.monotonic() - began < 20
    pid = int(note.read_text())
    until = time.monotonic() + 5
    while portable.alive(pid) and time.monotonic() < until:
        time.sleep(0.1)
    assert not portable.alive(pid)


def test_it_answers_as_subprocess_run_does():
    done = portable.run([sys.executable, "-c", "import sys; print(sys.stdin.read()); sys.exit(3)"], input="hello")
    assert (done.returncode, done.stdout.strip(), done.stderr) == (3, "hello", "")


@pytest.mark.parametrize("loaded", [True, False])
def test_a_mac_service_is_loaded_only_once_the_old_one_is_gone(monkeypatch, loaded):
    """launchd answers bootout at once, goes on listing the service while it ends, and refuses to load it until then."""
    state, said = {"ending": None, "loaded": loaded}, []

    def launchctl(line, **_more):
        word = line[1]
        said.append(word)
        if state["ending"] is not None:
            state["ending"] -= 1
            if state["ending"] <= 0:
                state.update(ending=None, loaded=False)
        if word == "bootout":
            state["ending"] = 4
        elif word == "bootstrap":
            if state["loaded"]:
                return subprocess.CompletedProcess(line, 5, "", "Bootstrap failed: 5: Input/output error")
            state["loaded"] = True
        elif word == "print":
            return subprocess.CompletedProcess(line, 0 if state["loaded"] else 113, "", "")
        return subprocess.CompletedProcess(line, 0, "", "")

    monkeypatch.setattr(portable.subprocess, "run", launchctl)
    monkeypatch.setattr(portable.time, "sleep", lambda _s: None)
    portable.load_service("gui/501", "dev.getflex.worker", "/x.plist")
    assert said.count("bootstrap") == 1 and state["loaded"] and ("bootout" in said) is loaded


def test_a_service_that_cannot_be_loaded_says_why(monkeypatch):
    clock = iter(range(0, 1000, 20))
    monkeypatch.setattr(portable.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(portable.time, "sleep", lambda _s: None)
    monkeypatch.setattr(portable.subprocess, "run", lambda line, **_m: subprocess.CompletedProcess(line, 1, "", "no such file"))
    with pytest.raises(RuntimeError, match="no such file"):
        portable.load_service("gui/501", "dev.getflex.worker", "/x.plist")
