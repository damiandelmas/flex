"""The steps beneath the flex-setup skill. Each does one thing, asks nothing, can be repeated, and prints one JSON object.

    flex setup look                      this computer, its sessions, an older flex, and what is left to do
    flex setup aside [--yes]             stop an older flex and rename its folder; nothing in it is changed
    flex setup fetch                     the parts for this computer, each checked
    flex setup start [--no-prompt-history]   the databases, the services and the flex tool in Claude Code
    flex setup keep [--yes]              have Claude Code keep its sessions 999 days
    flex setup status                    what runs, what can be searched, and what is left

Without --yes, a step that has one only says what it would do. A flex that runs from its own code is someone's working
system: every step that changes anything ends there, whatever it was told. Progress goes to standard error."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

SERVICES = ("flex-worker", "flex-mcp", "flex-refresh", "flex-qdrant", "flex-qdrant-copy")


class Stop(Exception):
    """The step cannot go on; the words are for the person."""


def say(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def flex_home() -> Path:
    return Path(os.environ.get("FLEX_HOME") or Path.home() / ".flex")


# ── A flex that runs from its own code ───────────────────────────────────

_PROBE = """
import json, sys
from importlib import metadata, util
from pathlib import Path
spec = util.find_spec("flex")
if spec is None or not spec.origin:
    print(json.dumps({"flex": None})); sys.exit()
folder = Path(spec.origin).resolve().parent
try:
    held = metadata.distribution("getflex")
    version, direct = held.version, json.loads(held.read_text("direct_url.json") or "{}")
except (metadata.PackageNotFoundError, ValueError):
    version, direct = None, {}
print(json.dumps({"flex": str(folder), "version": version, "own_code":
    bool((direct.get("dir_info") or {}).get("editable")) or (folder.parent / ".git").exists()}))
"""


def _python_of_command(path: Path) -> str | None:
    """The Python behind a flex command, or None where the file is another program, such as GNU flex."""
    try:
        with open(path, "rb") as file:
            head = file.read(4096).decode("utf-8", "replace")
    except OSError:
        return None
    if "flex.cli" not in head:
        return None
    found = re.search(r"(/[^\n'\"]*python[0-9.]*)", head)
    if found and Path(found.group(1)).is_file():
        return found.group(1)
    # uv writes some commands so that they look for the Python beside them.
    beside = path.resolve().with_name("python")
    return str(beside) if beside.is_file() else (found.group(1) if found else "")


def _python_of_entry(text: str) -> str | None:
    """The Python a systemd unit, a launchd entry or a Windows task starts."""
    text = text.replace("%h", str(Path.home()))
    for pattern in (r'^ExecStart=[-@:+!]*"?([^"\s]+)', r"<key>ProgramArguments</key>\s*<array>\s*<string>([^<]+)</string>",
                    r"<Command>([^<]+)</Command>"):
        if found := re.search(pattern, text, re.M):
            return found.group(1)
    return None


def _entries() -> dict[str, Path | None]:
    """flex's service entries on this computer, by name; a Windows task has no file."""
    units, agents = Path.home() / ".config" / "systemd" / "user", Path.home() / "Library" / "LaunchAgents"
    found = {p.name: p for name in SERVICES for p in (units / f"{name}.service", units / f"{name}.timer") if p.exists()}
    found.update({p.name: p for name in SERVICES if (p := agents / f"dev.getflex.{name.removeprefix('flex-')}.plist").exists()})
    if sys.platform == "win32":
        from flex import windows_tasks
        found.update({f"flex\\{name}": None for name in windows_tasks.SERVICES
                      if windows_tasks._scheduler("/Query", "/TN", f"flex\\{name}").returncode == 0})
    return found


def _entry_text(name: str, path: Path | None) -> str:
    if path is not None:
        return path.read_text(encoding="utf-8", errors="replace")
    from flex import windows_tasks
    return windows_tasks._scheduler("/Query", "/TN", name, "/XML").stdout


def installs() -> list[dict]:
    """Every flex that this computer runs: behind the command, and behind each service entry."""
    asked: dict[str, list[str]] = {}
    seen = set()
    for folder in [*os.environ.get("PATH", "").split(os.pathsep), str(Path.home() / ".local" / "bin")]:
        command = Path(folder or ".") / "flex"
        if command in seen or not command.is_file():
            continue
        seen.add(command)
        python = _python_of_command(command)
        if python is not None:
            asked.setdefault(python, []).append(str(command))
    for name, path in _entries().items():
        python = _python_of_entry(_entry_text(name, path))
        if python and "python" in Path(python).name.lower():        # Qdrant's own entry starts no Python
            asked.setdefault(python.replace("pythonw", "python"), []).append(name)
    found = []
    for python, by in asked.items():
        try:
            done = subprocess.run([python, "-I", "-c", _PROBE], capture_output=True, text=True, timeout=60)
            answer = json.loads(done.stdout)
        except (OSError, ValueError, subprocess.TimeoutExpired):
            answer = {"flex": None, "own_code": None}       # the program is gone or silent: what it was cannot be told
        if answer["flex"] or "own_code" in answer:
            found.append({"python": python, "started_by": by, **answer})
    return found


def _own_code() -> list[dict]:
    """The installs that setup must leave alone: from their own code, or not to be told apart from that."""
    return [i for i in installs() if i["own_code"] is not False]


def _hands_off() -> None:
    if found := _own_code():
        where = "; ".join(f"{i['flex'] or i['python']} (started by {', '.join(i['started_by'])})" for i in found)
        unknown = all(i["own_code"] is None for i in found)
        raise Stop(("A flex is set up here whose program does not answer, so it cannot be told whether it is someone's working copy: "
                    if unknown else "flex runs on this computer from its own code: ") + where + ". Nothing was stopped or changed.")


# ── An older flex ────────────────────────────────────────────────────────


def older() -> dict | None:
    """A flex folder of an earlier version: it has a registry, and the registry has no table of settings."""
    registry = flex_home() / "registry.db"
    if not registry.is_file():
        return None
    try:
        with closing(sqlite3.connect(f"file:{registry}?mode=ro", uri=True, timeout=10)) as db:
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            if "settings" in tables or "cells" not in tables:
                return None
            databases = [r[0] for r in db.execute("SELECT name FROM cells ORDER BY name")]
    except sqlite3.Error:
        databases = []
    version = next((i["version"] for i in installs() if i.get("version") and i["python"].startswith(str(flex_home()))), None)
    return {"folder": str(flex_home()), "version": version, "databases": databases}


def set_aside() -> list[str]:
    """The folders an earlier setup renamed, newest last."""
    return [str(p) for p in sorted(flex_home().parent.glob(flex_home().name + "-before-*"), key=lambda p: p.stat().st_ctime)]


def _held(link: Path) -> Path:
    try:
        return Path(os.readlink(link))
    except OSError:
        return Path("/")


def _users_of(folder: Path) -> list[str]:
    """The processes that hold a file in the folder open."""
    folder, found = folder.resolve(), []
    if Path("/proc/self/fd").is_dir():
        for process in Path("/proc").glob("[0-9]*"):
            with contextlib.suppress(OSError):
                if int(process.name) != os.getpid() and any(_held(link).is_relative_to(folder) for link in (process / "fd").iterdir()):
                    words = (process / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "replace")
                    found.append(f"{process.name} {words[:80].strip()}")
    elif shutil.which("lsof"):
        lines = subprocess.run(["lsof", "-F", "pc", "+D", str(folder)], capture_output=True, text=True, timeout=300).stdout.split("\n")
        found = [f"{p[1:]} {c[1:]}" for p, c in zip(lines, lines[1:]) if p.startswith("p") and c.startswith("c") and p[1:] != str(os.getpid())]
    return found


def _stop_services(remove: bool) -> list[str]:
    """Stop flex's services, and with remove take their entries away."""
    stopped = []
    for name, path in _entries().items():
        if path is None:
            continue
        if path.suffix == ".plist":
            subprocess.run(["launchctl", "bootout", f"gui/{os.getuid()}/{path.stem}"], capture_output=True, timeout=60)
        elif shutil.which("systemctl"):
            subprocess.run(["systemctl", "--user", *(("disable", "--now") if remove else ("stop",)), name], capture_output=True, timeout=120)
        if remove:
            path.unlink(missing_ok=True)
        stopped.append(name)
    if sys.platform == "win32":
        from flex import windows_tasks
        (windows_tasks.remove if remove else windows_tasks.end)()
        stopped += [f"flex\\{name}" for name in windows_tasks.SERVICES]
    elif shutil.which("systemctl"):
        subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True, timeout=60)
    return stopped


def _start_again(entries: list[Path]) -> None:
    if sys.platform == "win32":
        from flex import windows_tasks
        windows_tasks.again()
    for path in entries:
        if path.suffix == ".plist":
            from flex import portable
            try:
                portable.load_service(f"gui/{os.getuid()}", path.stem, path)
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                pass        # the others are still started again
        elif path.name != "flex-refresh.service" and shutil.which("systemctl"):     # its timer starts that one
            subprocess.run(["systemctl", "--user", "start", path.name], capture_output=True, timeout=60)


def aside(yes: bool = False) -> dict:
    """Stop an older flex and rename its folder. A failure before the rename starts it again."""
    _hands_off()
    found = older()
    if found is None:
        return {"done": "nothing to set aside", "set_aside": set_aside()}
    name = f"{flex_home().name}-before-{found['version'] or 'this'}"
    target, number = flex_home().with_name(name), 1
    while target.exists():
        number += 1
        target = target.with_name(f"{name}-{number}")
    if not yes:
        return {"would_rename": found["folder"], "to": str(target), "databases": found["databases"], "services": sorted(_entries())}
    entries = [path for path in _entries().values() if path]
    _stop_services(remove=False)
    until = time.monotonic() + 30
    while (users := _users_of(flex_home())) and time.monotonic() < until:
        time.sleep(1)
    try:
        if users:
            raise Stop("These programs still use the older flex, so its folder was left where it is: " + "; ".join(users[:5]))
        os.rename(flex_home(), target)
    except (Stop, OSError) as error:
        _start_again(entries)
        raise error if isinstance(error, Stop) else Stop(f"The folder could not be renamed: {error}. The older flex runs again.") from error
    stopped = _stop_services(remove=True)
    command = Path.home() / ".local" / "bin" / "flex"
    if command.is_symlink() and not command.exists():       # it points into the folder that was renamed
        command.unlink()
    return {"done": "set aside", "folder": str(target), "databases": found["databases"], "stopped": stopped}


# ── Looking ──────────────────────────────────────────────────────────────


def has_git() -> bool:
    """A Mac without Apple's developer tools has a git that only opens a window offering them."""
    git = shutil.which("git")
    if sys.platform == "darwin" and git == "/usr/bin/git":
        return subprocess.run(["xcode-select", "-p"], capture_output=True).returncode == 0
    return bool(git)


def git_command() -> str:
    if sys.platform == "darwin":
        return "xcode-select --install"
    if sys.platform == "win32":
        return "winget install Git.Git"
    return next((f"sudo {tool} git" for tool in ("apt install", "dnf install", "zypper install", "pacman -S", "apk add") if shutil.which(tool.split()[0])),
                "git, from this system's package manager")


def _parts():
    """The downloader, which stands beside this package and not in it."""
    import importlib.util
    if "flex_fetch_binaries" not in sys.modules:
        path = Path(__file__).resolve().parents[1] / "flexsql" / "fetch_binaries.py"
        spec = importlib.util.spec_from_file_location("flex_fetch_binaries", path)
        sys.modules["flex_fetch_binaries"] = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(sys.modules["flex_fetch_binaries"])
    return sys.modules["flex_fetch_binaries"]


def _memory() -> int | None:
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (AttributeError, ValueError, OSError):
        return None


def _ground() -> dict:
    """What decides whether setup may go on at all."""
    parts = _parts()
    seen = {"computer": parts.computer(), "supported": True, "git": has_git(), "runs_from_its_own_code": _own_code(),
            "older": older()}
    try:
        parts.parts()
    except parts.Refused as error:
        seen.update(supported=False, why=str(error))
    return seen


def look() -> dict:
    """What setup needs to know. Nothing is changed, and no session is opened."""
    from flex import first_history
    seen = _ground()
    return {**seen, "memory": _memory(), "set_aside": set_aside(), "history": first_history.find(),
            "claude_code_keeps": [{"file": f["file"], "days": 30 if f["was"] is None else f["was"], "ask": "would_be" in f}
                                  for f in first_history.keep()["files"]],
            "next": _next(seen)}


def pause() -> dict:
    """Stop the services of a flex that is set up here, so that its program can be replaced. fetch and resume bring them back."""
    _hands_off()
    if older() or not (flex_home() / "registry.db").exists():
        return {"paused": []}
    return {"paused": _stop_services(remove=False)}


def resume() -> dict:
    """Bring back what pause stopped. Only a flex that already reads Claude Code's sessions is set up for them again: with a
    repository or a folder alone, nobody has said yes to that."""
    _hands_off()
    if older() or not (flex_home() / "registry.db").exists():
        return {"resumed": []}
    if not _fetched():
        raise Stop("The parts are not all here yet. Fetch them first.")
    if _reads_sessions():
        return start()
    from flex import cli, setup_search
    cli._install_systemd() or cli._install_launchd() or cli._install_windows()     # written anew: what a service runs may differ now
    setup_search.install(say=say)
    return {"running": services()}


# ── Taking flex off ──────────────────────────────────────────────────────


def _program() -> dict | None:
    """The flex that uv keeps, as uv tells of it."""
    uv = shutil.which("uv") or str(Path.home() / ".local" / "bin" / ("uv.exe" if sys.platform == "win32" else "uv"))
    try:
        listed = subprocess.run([uv, "tool", "list"], capture_output=True, text=True, timeout=60).stdout
    except (OSError, subprocess.TimeoutExpired):
        return None
    return {"uv": uv} if re.search(r"^getflex ", listed, re.M) else None


def _our_skills() -> tuple[list[Path], list[Path]]:
    """The skills that setup copied for Claude Code: those still as it wrote them, and those a person changed since."""
    from flex.cli import CLAUDE_DIR, PKG_ROOT
    ours, theirs = [], []
    for source in sorted((PKG_ROOT / "ai" / "skills").iterdir()):
        copy = CLAUDE_DIR / "skills" / source.name
        if copy.is_symlink() or not (copy / "SKILL.md").is_file():
            continue
        files = {p.relative_to(copy) for p in copy.rglob("*") if p.is_file()}
        written = {p.relative_to(source) for p in source.rglob("*") if p.is_file()}
        same = files <= written and all((copy / f).read_bytes().replace(b"\r\n", b"\n") == (source / f).read_bytes().replace(b"\r\n", b"\n") for f in files)
        (ours if same else theirs).append(copy)
    return ours, theirs


def _made_again() -> list[Path]:
    """What setup fetched or worked out, and would fetch or work out again. Never a database."""
    from flex.onnx.fetch import MODEL_SUBDIR
    home = flex_home()
    return [p for p in (home / "parts", home / "models" / MODEL_SUBDIR, home / "scip", home / "qdrant") if p.is_dir() and not p.is_symlink()]


def _tool_entry(take: bool = False) -> bool:
    """Whether Claude Code's own file names flex's server; with take, that entry goes and everything else stays."""
    from flex import cli
    try:
        data = json.loads(cli.CLAUDE_JSON.read_text(encoding="utf-8"))
        ours = "7134" in str(data.get("mcpServers", {}).get("flex", {}).get("url", ""))
    except (OSError, ValueError, AttributeError):
        return False
    if ours and take:
        del data["mcpServers"]["flex"]
        cli._safe_write(cli.CLAUDE_JSON, json.dumps(data, indent=2) + "\n")
    return ours


def remove(yes: bool = False) -> dict:
    """Take off all that setup added, and leave the person's history where it is. Without --yes it only says what that is."""
    if found := [i for i in _own_code() if i["own_code"]]:
        raise Stop(f"flex runs on this computer from its own code, {found[0]['flex']}. Nothing was stopped or changed.")
    from flex import setup_search
    if setup_search.made_by_a_person():
        raise Stop("a service of flex's name was made by somebody here, and not by setup, so this is left to them. Nothing was stopped or changed.")
    skills, changed_skills = _our_skills()
    again, entries, program, tool = _made_again(), sorted(_entries()), _program(), _tool_entry()
    stays = {"history": str(flex_home()) if flex_home().is_dir() else None, "skills_changed_by_you": [str(p) for p in changed_skills],
             "claude_code": "how long it keeps sessions stays as it is set in its settings.json"}
    what = {"services": entries, "tool_in_claude_code": tool, "skills": [str(p) for p in skills], "folders": [str(p) for p in again],
            "program": bool(program)}
    if not yes:
        return {"would_remove": what, "stays": stays}
    from flex import cli
    if sys.platform == "win32":
        from flex import windows_tasks
        windows_tasks.end()
    _stop_services(remove=True)
    cli._kill_pid_services()
    _tool_entry(take=True)
    for folder in (*skills, *again):
        shutil.rmtree(folder)
    if program:
        command = [program["uv"], "tool", "uninstall", "getflex"]
        if sys.platform == "win32" and "getflex" in Path(sys.executable).parts:     # Windows deletes no program that runs
            subprocess.Popen(["cmd", "/c", "timeout /t 5 /nobreak >nul & " + subprocess.list2cmdline(command)],
                             creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP, close_fds=True)
        else:
            done = subprocess.run(command, capture_output=True, text=True, timeout=300)
            if done.returncode:
                raise Stop(f"all but the program was taken off: {(done.stderr or done.stdout).strip()[-300:]}")
    return {"removed": what, "stays": stays}


def _reads_sessions() -> bool:
    with contextlib.closing(sqlite3.connect(f"{(flex_home() / 'registry.db').as_uri()}?mode=ro", uri=True, timeout=20)) as db:
        return db.execute("SELECT 1 FROM cells WHERE name = 'claude_code' AND active = 1").fetchone() is not None


def _next(seen: dict) -> str:
    if seen["runs_from_its_own_code"]:
        return "stop: flex runs here from its own code, or it cannot be told, and setup leaves it alone"
    if not seen["supported"]:
        return "stop: " + seen["why"]
    if not seen["git"]:
        return f"install git ({git_command()}), then look again"
    if seen["older"]:
        return "aside"
    if not _fetched():
        return "fetch"
    return "status" if (flex_home() / "registry.db").exists() else "start"


# ── Fetching ─────────────────────────────────────────────────────────────


def _fetched() -> bool:
    """Whether every part was put in place. Fingerprints are taken by fetch, not each time setup looks."""
    from flex.onnx.fetch import FILES, MODEL_DIR, MODEL_SUBDIR
    parts = _parts()
    record = parts._record(parts.ROOT)
    try:
        needed = parts.parts()
    except parts.Refused:
        return False
    return all((parts.ROOT / p.path).is_file() and record.get(p.path, {}).get("pin") == p.sha256 for p in needed) \
        and all((MODEL_DIR / MODEL_SUBDIR / name).is_file() for name, *_ in FILES)


def _from_older_model(folder: Path) -> None:
    """A model in a folder that was set aside is copied when its fingerprint is the pinned one."""
    from flex.onnx.fetch import FILES, MODEL_SUBDIR, _sha256
    for name, _remote, digest in FILES:
        for old in [] if (folder / name).exists() else reversed(set_aside()):
            held = Path(old) / "models" / MODEL_SUBDIR / name
            if held.is_file() and _sha256(held) == digest:
                folder.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(held, folder / f"{name}.part")
                os.replace(folder / f"{name}.part", folder / name)
                break


def fetch() -> dict:
    """The outside parts, the model, and the environment in which the shape of a result is worked out."""
    _hands_off()
    if older():
        raise Stop("An older flex is still in place. Set it aside first.")
    parts = _parts()
    try:
        done = parts.fetch(keep=flex_home() / "parts", place=os.environ.get("FLEX_PARTS_FROM") or None, say=say)
    except parts.Refused as error:
        raise Stop(f"{error} What was fetched is kept, and asking again goes on from there.") from error
    from flex.onnx import fetch as model
    _from_older_model(model.MODEL_DIR / model.MODEL_SUBDIR)
    say("fetching the model that reads your messages")
    try:
        model.download_model()
    except RuntimeError as error:
        raise Stop(f"{str(error).splitlines()[0]} Asking again goes on from there.") from error
    # A first question must not wait for this environment to be made.
    uv, left = shutil.which("uv") or str(Path.home() / ".local" / "bin" / "uv"), None
    try:
        made = subprocess.run([uv, "sync", "--quiet", "--frozen", "--project", str(parts.ROOT / "compute")], capture_output=True, text=True, timeout=900)
        left = made.stderr.strip()[-300:] if made.returncode else None
    except (OSError, subprocess.TimeoutExpired) as error:
        left = str(error)
    return {**done, **({"left": f"the shapes of a result are not ready: {left}"} if left else {})}


# ── Starting ─────────────────────────────────────────────────────────────


def start(prompt_history: bool | None = None) -> dict:
    """Make the databases, start the services and connect Claude Code. The worker then loads the sessions by itself."""
    _hands_off()
    if older():
        raise Stop("An older flex is still in place. Set it aside first.")
    if not has_git():
        raise Stop(f"git is not installed, and flex needs it: {git_command()}")
    if not _fetched():
        raise Stop("The parts are not all here yet. Fetch them first.")
    from flex import cli
    flex_home().mkdir(parents=True, exist_ok=True)
    from flex import tool_key
    tool_key.make()
    if prompt_history is not None:
        from flex import settings
        settings.put("prompt_history", prompt_history)
    ends = None
    (flex_home() / "logs").mkdir(exist_ok=True)
    # init speaks to a person at a terminal; here its words are kept for whoever has to look into a fault.
    with open(flex_home() / "logs" / "setup.log", "a", encoding="utf-8") as log, contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
        try:
            cli.cmd_init(argparse.Namespace(module="claude-code"))
        except (Exception, SystemExit) as error:        # what runs is said below, whatever came of it
            ends = f"{type(error).__name__}: {error}"
    cli._install_claude_assets(("flex", "flex:ledger", "flex:ledger-write", "flex:setup"))
    result = {"running": services(), "tool_in_claude_code": _tool_connected(), "searches_by_meaning": _engine()}
    down = [name for name, up in result["running"].items() if not up]
    if down or ends:
        raise Stop(f"flex is installed, but not all of it is right: {', '.join(down + ([ends] if ends else []))}. {json.dumps(result)}")
    return result


def _engine() -> str:
    from flex import settings
    return settings.get("vec_search")


def _tool_connected() -> bool:
    with contextlib.suppress(OSError, ValueError):
        return "flex" in json.loads((Path.home() / ".claude.json").read_text(encoding="utf-8")).get("mcpServers", {})
    return False


def services() -> dict:
    """Whether each part of flex answers."""
    from flex import cli, setup_search
    until = time.monotonic() + 60       # the server loads its model first
    while not all(up := cli._verify_services()) and time.monotonic() < until:
        time.sleep(1)
    return {"worker": bool(up[0]), "tool": bool(up[1]), **({"qdrant": setup_search.answers(5)} if _engine() == "qdrant" else {})}


# ── How it stands ────────────────────────────────────────────────────────


def _only_in_older() -> dict | None:
    """How many sessions only the folder set aside still has."""
    from flex import first_history
    def rows(path: Path, sql: str) -> list:
        # immutable: an ordinary read could leave files of SQLite's own in the older folder.
        with closing(sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)) as db:
            return db.execute(sql).fetchall()

    for folder in reversed(set_aside()):
        with contextlib.suppress(sqlite3.Error, IndexError):
            # Its registry still says where the database was before the folder was renamed.
            was = rows(Path(folder) / "registry.db", "SELECT path FROM cells WHERE name = 'claude_code'")[0][0]
            old = {r[0] for r in rows(Path(folder) / "cells" / Path(was).name, "SELECT source_id FROM _raw_sources")}
            return {"folder": folder, "sessions_only_there": len(old - {p.stem for p in first_history._files()})}
    return None


def status() -> dict:
    """What runs, what can be searched, and what is left."""
    from flex import first_history
    if not (flex_home() / "registry.db").exists() or older():
        return {"set_up": False, "next": _next(_ground())}
    if not _own_code() and not _fetched():
        raise Stop("Some of the programs that flex needs are not in place, so it cannot search. Run flex setup fetch, then flex setup start.")
    return {"set_up": True, "running": services(), "tool_in_claude_code": _tool_connected(), "searches_by_meaning": _engine(),
            "history": first_history.report(), "older_history": _only_in_older()}


def keep(yes: bool = False) -> dict:
    from flex import first_history
    if yes:
        _hands_off()
    return first_history.keep(yes)


STEPS = {f.__name__: f for f in (look, aside, pause, resume, fetch, start, keep, status, remove)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="flex setup", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    steps = parser.add_subparsers(dest="step", required=True)
    for name in STEPS:
        step = steps.add_parser(name)
        if name in ("aside", "keep", "remove"):
            step.add_argument("--yes", action="store_true")
        if name == "start":
            step.add_argument("--prompt-history", action=argparse.BooleanOptionalAction, default=None)
    asked = vars(parser.parse_args(argv))
    name = asked.pop("step")
    # What a library prints must not stand before the answer.
    with contextlib.redirect_stdout(sys.stderr):
        try:
            answer = {"step": name, "ok": True, **STEPS[name](**asked)}
        except Stop as error:
            answer = {"step": name, "ok": False, "why": str(error)}
        except Exception as error:      # the agent has to hear of it as it hears of all else
            answer = {"step": name, "ok": False, "why": f"{type(error).__name__}: {error}"}
    print(json.dumps(answer, ensure_ascii=False))
    return 0 if answer["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
