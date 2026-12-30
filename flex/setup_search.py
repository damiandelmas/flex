"""Sets up search by meaning on this computer: Qdrant and the copier that fills it, kept running by the system's own
service manager. Where Qdrant cannot be installed, one setting says that the built-in engine searches, and why.

A service a person made is never replaced: only files carrying the mark below are written over."""

from __future__ import annotations

import importlib.util
import os
import sqlite3
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from xml.sax.saxutils import escape

from flex import portable

FLEXSQL = Path(__file__).resolve().parents[1] / "flexsql"
MARK = "made by flex setup"
PORT, GRPC = 7341, 7342


def flex_home() -> Path:
    return Path(os.environ.get("FLEX_HOME") or Path.home() / ".flex")


def binary() -> Path:
    """Where the downloader puts Qdrant."""
    return FLEXSQL / "bin" / ("qdrant.exe" if sys.platform == "win32" else "qdrant")


def missing(program: bool = True) -> str | None:
    """Why Qdrant cannot be installed here, or None. program=False where one is already running."""
    if program and not binary().is_file():
        return f"Qdrant's program is not at {binary()}"
    if importlib.util.find_spec("qdrant_client") is None:
        return "the Python package qdrant-client is not installed"
    return None


def environment() -> dict[str, str]:
    folder = flex_home() / "qdrant"
    return {"QDRANT__STORAGE__STORAGE_PATH": str(folder / "storage"), "QDRANT__STORAGE__SNAPSHOTS_PATH": str(folder / "snapshots"),
            "QDRANT__STORAGE__TEMP_PATH": str(folder / "tmp"), "QDRANT__SERVICE__HTTP_PORT": str(PORT),
            "QDRANT__SERVICE__GRPC_PORT": str(GRPC)}


def commands() -> dict[str, list[str]]:
    return {"flex-qdrant": [str(binary()), "--config-path", str(FLEXSQL / "qdrant" / "config.yaml")],
            "flex-qdrant-copy": [sys.executable, str(FLEXSQL / "qdrant" / "copy_vectors.py"), "--all"]}


def answers(seconds: float = 0.5) -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/", timeout=seconds) as reply:
            return b"qdrant" in reply.read()
    except OSError:
        return False


def _run(*line: str) -> None:
    done = subprocess.run(line, capture_output=True, text=True, errors="replace", timeout=60)
    if done.returncode:
        raise RuntimeError(f"{' '.join(line[:3])}: {(done.stderr or done.stdout).strip()}")


def _ours(path: Path) -> bool:
    return not path.exists() or MARK in path.read_text(encoding="utf-8", errors="replace")


def _systemd(names: tuple) -> None:
    folder = Path.home() / ".config" / "systemd" / "user"
    folder.mkdir(parents=True, exist_ok=True)
    for name, line in commands().items():
        if name not in names:
            continue
        unit = folder / f"{name}.service"
        if not _ours(unit):
            continue
        settings = "".join(f'Environment="{k}={v}"\n' for k, v in environment().items()) if name == "flex-qdrant" else \
            f'Environment="FLEX_HOME={flex_home()}"\n'
        unit.write_text(f"# {MARK}\n[Unit]\nDescription={name}: search by meaning for flex\n\n[Service]\n"
                        f"WorkingDirectory={flex_home() / 'qdrant'}\n{settings}"
                        "ExecStart=" + " ".join(f'"{part}"' for part in line) + "\n"
                        "Restart=always\nRestartSec=5\nLimitNOFILE=65536\n\n[Install]\nWantedBy=default.target\n", encoding="utf-8")
    _run("systemctl", "--user", "daemon-reload")
    portable.forget_starts(*names)
    _run("systemctl", "--user", "enable", "--now", *names)


def _launchd(names: tuple) -> None:
    folder = Path.home() / "Library" / "LaunchAgents"
    folder.mkdir(parents=True, exist_ok=True)
    (flex_home() / "logs").mkdir(parents=True, exist_ok=True)
    domain = f"gui/{os.getuid()}"
    for name, line in commands().items():
        if name not in names:
            continue
        label = "dev.getflex." + name.removeprefix("flex-")
        plist = folder / f"{label}.plist"
        if not _ours(plist):
            continue
        values = environment() if name == "flex-qdrant" else {"FLEX_HOME": str(flex_home()), "PYTHONUNBUFFERED": "1"}
        words = "".join(f"<string>{escape(part)}</string>" for part in line)
        pairs = "".join(f"<key>{k}</key><string>{escape(v)}</string>" for k, v in values.items())
        log = escape(str(flex_home() / "logs" / f"{name}.log"))
        plist.write_text('<?xml version="1.0" encoding="UTF-8"?>\n'
                         f"<!-- {MARK} -->\n"
                         f'<plist version="1.0"><dict><key>Label</key><string>{label}</string><key>ProgramArguments</key><array>{words}</array>'
                         f"<key>EnvironmentVariables</key><dict>{pairs}</dict><key>WorkingDirectory</key><string>{escape(str(flex_home() / 'qdrant'))}</string>"
                         "<key>RunAtLoad</key><true/><key>KeepAlive</key><true/>"
                         f"<key>StandardOutPath</key><string>{log}</string><key>StandardErrorPath</key><string>{log}</string></dict></plist>\n",
                         encoding="utf-8")
        portable.load_service(domain, label, plist)


def start(names: tuple = ("flex-qdrant", "flex-qdrant-copy")) -> None:
    """Make Qdrant's and the copier's services and start them; raises if Qdrant does not then answer."""
    (flex_home() / "qdrant").mkdir(parents=True, exist_ok=True)
    if sys.platform == "win32":
        from flex import windows_tasks
        if not windows_tasks.install(tuple(name.removeprefix("flex-") for name in names)):
            raise RuntimeError("the scheduled tasks were not made")
    elif sys.platform == "darwin":
        _launchd(names)
    else:
        _systemd(names)
    until = time.monotonic() + 45
    while not answers():
        if time.monotonic() > until:
            raise RuntimeError(f"Qdrant was started and does not answer on 127.0.0.1:{PORT}")
        time.sleep(0.5)


def fallback_note() -> Path:
    """There while the registry's vec_search is setup's own doing and not a person's choice."""
    return flex_home() / "qdrant-fallback"


def use_built_in(reason: str = "") -> None:
    """Write, once, that the engine built into SQLite searches wherever a database says nothing."""
    from flex import registry, settings
    db = sqlite3.connect(registry.REGISTRY_DB, timeout=30)
    try:
        with db:
            settings.ensure(db)
            written = db.execute("INSERT OR IGNORE INTO settings(database, name, value) VALUES ('*', 'vec_search', json_quote('sqlite-vec'))").rowcount
        if written:
            # The note says which write was setup's: any later one, by a person, is theirs and stays.
            fallback_note().parent.mkdir(parents=True, exist_ok=True)
            fallback_note().write_text(f"{_last_write(db)}\n{reason}\n", encoding="utf-8")
    finally:
        db.close()


def _last_write(db: sqlite3.Connection) -> int:
    """The newest entry of the settings' history for vec_search: every write of it adds one."""
    return db.execute("SELECT coalesce(max(rowid), 0) FROM settings_history WHERE database = '*' AND name = 'vec_search'").fetchone()[0]


def undo_fallback() -> None:
    """Qdrant is here after all: take back what an earlier setup wrote. A person's own setting carries no note and stays."""
    if not fallback_note().exists():
        return
    from flex import registry
    db = sqlite3.connect(registry.REGISTRY_DB, timeout=30)
    try:
        with db:
            if fallback_note().read_text(encoding="utf-8").split("\n")[0] == str(_last_write(db)):
                db.execute("DELETE FROM settings WHERE database = '*' AND name = 'vec_search'")
    finally:
        db.close()
    fallback_note().unlink()


def made_by_a_person() -> bool:
    """A Qdrant or copier service that setup did not write: this computer is someone's own arrangement."""
    units = Path.home() / ".config" / "systemd" / "user"
    agents = Path.home() / "Library" / "LaunchAgents"
    return not all(_ours(path) for path in (*(units / f"{name}.service" for name in commands()),
                                            *(agents / f"dev.getflex.{name}.plist" for name in ("qdrant", "qdrant-copy"))))


def install(say=print) -> bool:
    """Set up search by meaning and say what was done. True when Qdrant searches."""
    if made_by_a_person():
        say("  search by meaning   left as it is: this computer has a Qdrant service of its own")
        return True
    # A Qdrant already running needs only the copier.
    running = answers()
    reason = missing(program=not running)
    if reason is None:
        try:
            start(tuple(name for name in commands() if not running or name != "flex-qdrant"))
            undo_fallback()
            say("  search by meaning   Qdrant")
            return True
        except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
            reason = str(error)
    use_built_in(reason)
    say(f"  search by meaning   built into SQLite, which gets slow on a long history: Qdrant could not be installed ({reason})")
    return False
