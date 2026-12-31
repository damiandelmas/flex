"""Keeps flex running on Windows with the system's own Task Scheduler, as systemd does on Linux and launchd on a
Mac: the worker and the MCP server start at sign-in and again if they stop, and the refresh runs every half hour.

    python -m flex.windows_tasks run worker     what a task starts
"""

from __future__ import annotations

import getpass
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from xml.sax.saxutils import escape

FOLDER = "flex"
# name: (module, its arguments, environment, how often the scheduler looks that it is running)
SERVICES = {
    "worker": ("flex.daemon", ["--no-refresh", "--no-background"], {"FLEX_EMBED_SERVICE_ONLY": "1"}, "PT5M"),
    "mcp": ("flex.serve", ["--http", "--port", "7134"], {}, "PT5M"),
    "refresh": ("flex.refresh", ["--due"], {"FLEX_EMBED_SERVICE_ONLY": "1"}, "PT30M"),
    # Not modules: flex.setup_search says what they run.
    "qdrant": (None, [], {}, "PT5M"),
    "qdrant-copy": (None, [], {}, "PT5M"),
}
FLEX = ("worker", "mcp", "refresh")


def flex_home() -> Path:
    return Path(os.environ.get("FLEX_HOME", Path.home() / ".flex"))


def definition(name: str, user: str) -> str:
    """The task's XML. A second start while one runs is ignored, so the repeated trigger only revives a stopped one."""
    every = SERVICES[name][3]
    # pythonw has no console window.
    program = Path(sys.executable).with_name("pythonw.exe")
    arguments = f"-P -X utf8 -m flex.windows_tasks run {name}"
    return f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <Triggers>
    <LogonTrigger><UserId>{escape(user)}</UserId></LogonTrigger>
    <TimeTrigger><StartBoundary>2026-01-01T00:00:00</StartBoundary><Repetition><Interval>{every}</Interval></Repetition></TimeTrigger>
  </Triggers>
  <Principals><Principal id="Author"><UserId>{escape(user)}</UserId><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <RestartOnFailure><Interval>PT1M</Interval><Count>10</Count></RestartOnFailure>
  </Settings>
  <Actions Context="Author"><Exec><Command>{escape(str(program))}</Command><Arguments>{arguments}</Arguments></Exec></Actions>
</Task>
"""


def _scheduler(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["schtasks", *args], capture_output=True, text=True, errors="replace", timeout=60)


def install(names: tuple = FLEX) -> bool:
    """Make the named tasks and start all but the refresh. True if the scheduler took all of it."""
    user = f"{os.environ.get('USERDOMAIN', '.')}\\{getpass.getuser()}"
    fine = True
    for name in names:
        with tempfile.TemporaryDirectory() as folder:
            file = Path(folder) / f"{name}.xml"
            file.write_text(definition(name, user), encoding="utf-16")
            steps = [("/Create", "/TN", f"{FOLDER}\\{name}", "/XML", str(file), "/F")]
            if name != "refresh":
                steps.append(("/Run", "/TN", f"{FOLDER}\\{name}"))
            for step in steps:
                done = _scheduler(*step)
                if done.returncode:
                    print(f"  [warn] task {name}: {(done.stderr or done.stdout).strip()}", file=sys.stderr)
                    fine = False
    return fine


def stop() -> None:
    for name in SERVICES:
        _scheduler("/End", "/TN", f"{FOLDER}\\{name}")


def end() -> None:
    """Stop every task and what it started, and let none be revived: Windows replaces no file that a program holds.
    install makes the tasks anew."""
    for name in SERVICES:
        _scheduler("/Change", "/TN", f"{FOLDER}\\{name}", "/DISABLE")
    stop()
    # Ending a task leaves what its program started, such as Qdrant. Ours are known by the folder they run from.
    ours = r"[\\/]getflex[\\/](Scripts|Lib)[\\/]"
    subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command",
                    "Get-CimInstance Win32_Process | Where-Object { $_.ProcessId -ne $PID -and "
                    f"($_.ExecutablePath -match '{ours}' -or $_.CommandLine -match '{ours}') }} | "
                    "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"],
                   capture_output=True, timeout=120)


def again() -> None:
    """Start what end stopped, as it was."""
    for name in SERVICES:
        _scheduler("/Change", "/TN", f"{FOLDER}\\{name}", "/ENABLE")
        if name != "refresh":
            _scheduler("/Run", "/TN", f"{FOLDER}\\{name}")


def remove() -> None:
    stop()
    for name in SERVICES:
        _scheduler("/Delete", "/TN", f"{FOLDER}\\{name}", "/F")


def run(name: str) -> None:
    """What a task starts. A task sets no environment and pythonw has no output, so both are given here."""
    module, arguments, environment, _ = SERVICES[name]
    logs = flex_home() / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    sys.stdout = sys.stderr = open(logs / f"{name}.log", "a", encoding="utf-8", buffering=1)
    os.environ.update(environment)
    if module is None:
        from flex import setup_search  # noqa: PLC0415
        if name == "qdrant":
            os.environ.update(setup_search.environment())
        os.chdir(flex_home() / "qdrant")
        sys.exit(subprocess.call(setup_search.commands()[f"flex-{name}"], stdout=sys.stdout, stderr=sys.stderr))
    import runpy  # noqa: PLC0415
    sys.argv = [module, *arguments]
    runpy.run_module(module, run_name="__main__", alter_sys=True)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "run" or sys.argv[2] not in SERVICES:
        sys.exit("usage: python -m flex.windows_tasks run " + "|".join(SERVICES))
    run(sys.argv[2])
