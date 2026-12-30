"""Which definition each name refers to, as SCIP indexers work it out.

SCIP (github.com/scip-code/scip) is the file format that code indexers write; each is built on its language's own type
checker. flex-code installs the two that read a repository without running any of it: scip-python and scip-typescript.
For another language it reads index.scip in the repository's root, where that language's indexer leaves it.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import time
import venv
from pathlib import Path

PACKAGES = ("@sourcegraph/scip-python@0.6.8", "@sourcegraph/scip-typescript@0.4.0")
PYTHON = {"py", "pyi"}
SCRIPT = {"ts", "tsx", "mts", "cts", "js", "jsx", "mjs", "cjs"}
TIMEOUT = 700                   # seconds for one repository: within what the worker gives a refresh once it has begun its last one
MAIN = {"scip-python": "index.js", "scip-typescript": "dist/src/main.js"}
_until = 0.0


def _home() -> Path:
    return Path(os.environ.get("FLEX_HOME", Path.home() / ".flex")) / "scip"


def _program(command: str) -> str | None:
    """The file that Node.js is given. npm's own launchers look for node by name, on Windows in the repository first."""
    main = _home() / "node_modules" / "@sourcegraph" / command / MAIN[command]
    return str(main) if main.is_file() else None


def _node() -> str | None:
    """Node.js, or None. What runs in the background is not given a person's PATH, and nvm and Homebrew put Node.js
    where only that leads, so the place is kept from when they added a repository."""
    if found := shutil.which("node", path=os.pathsep.join((os.environ.get("PATH", ""), "/opt/homebrew/bin", "/usr/local/bin"))):
        return found
    try:
        kept = (_home() / "node").read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    return next((place for place in kept if Path(place).is_file()), None)


def install() -> str | None:
    """Install the indexers in flex's own folder, once. Returns what is wrong, or None."""
    if node := _node():
        _home().mkdir(parents=True, exist_ok=True)
        # fnm's path lasts as long as the terminal, and what Volta's path leads to does not answer as node: so both.
        (_home() / "node").write_text(f"{node}\n{os.path.realpath(node)}\n", encoding="utf-8")
    mark = _home() / "installed.json"
    try:
        if json.loads(mark.read_text(encoding="utf-8")) == list(PACKAGES):
            return None
    except (OSError, ValueError):
        pass
    npm = shutil.which("npm")
    if not npm:
        return "Node.js is not on this computer"
    _home().mkdir(parents=True, exist_ok=True)
    done = subprocess.run([npm, "install", "--ignore-scripts", "--no-audit", "--no-fund", "--prefix", str(_home()), *PACKAGES],
                          capture_output=True, text=True, cwd=_home())
    if done.returncode:
        return (done.stderr or done.stdout).strip()[-300:]
    # On Windows scip-python stops as it starts (github.com/sourcegraph/scip-python/issues/210): it makes a pattern of
    # the path separator, which there is a backslash. In flex's own copy the pattern is written out.
    program = _home() / "node_modules" / "@sourcegraph" / "scip-python" / "dist" / "scip-python.js"
    text = program.read_text(encoding="utf-8")
    program.write_text(text.replace('new RegExp(o.sep,"g")', "/[\\\\/]/g"), encoding="utf-8")
    mark.write_text(json.dumps(list(PACKAGES)), encoding="utf-8")
    return None


def _fields(data: bytes):
    """The fields of one protobuf message, as (number, value): as much of the format as an index uses."""
    at, end = 0, len(data)

    def varint():
        nonlocal at
        value = shift = 0
        while True:
            byte = data[at]
            at += 1
            value |= (byte & 127) << shift
            if byte < 128:
                return value
            shift += 7

    while at < end:
        key = varint()
        if key & 7 == 0:
            yield key >> 3, varint()
        elif key & 7 == 2:
            size = varint()
            yield key >> 3, data[at:at + size]
            at += size
        elif key & 7 in (1, 5):
            at += 8 if key & 7 == 1 else 4
        else:
            raise ValueError("not a SCIP index")


def _numbers(data: bytes) -> list[int]:
    found, value, shift = [], 0, 0
    for byte in data:
        value |= (byte & 127) << shift
        shift += 7
        if byte < 128:
            found.append(value)
            value = shift = 0
    return found


def references(index: bytes, root: str) -> tuple[dict, set[str]]:
    """{(path, line, column): where it is defined, as the same three, or None where that is outside the repository},
    and the files the index covers."""
    defined, used, covered = {}, [], set()
    for number, document in _fields(index):
        if number != 2:
            continue
        parts = list(_fields(document))
        path = root.rstrip("/") + "/" + next((v for n, v in parts if n == 1), b"").decode().replace("\\", "/")
        covered.add(path)
        for part, occurrence in parts:
            if part != 2:
                continue
            said = dict(_fields(occurrence))
            place, symbol = _numbers(said.get(1, b"")), said.get(2, b"").decode()
            if len(place) < 3 or not symbol:
                continue
            here = path, place[0] + 1, place[1]
            symbol = (path, symbol) if symbol.startswith("local ") else symbol
            if said.get(3, 0) & 1:
                defined.setdefault(symbol, here)
            else:
                used.append((here, symbol))
    made = "`<constructor>`()."                     # a class that writes no constructor is made all the same
    return {here: defined.get(symbol) or (defined.get(symbol[:-len(made)]) if symbol[-len(made):] == made else None)
            for here, symbol in used}, covered


def _memory() -> dict[str, str]:
    """Node stops at about 4 GB unless told otherwise, and a large repository needs more: half of what this computer has."""
    try:
        half = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // 2**21
    except (AttributeError, OSError, ValueError):
        return {}
    return {"NODE_OPTIONS": f"{os.environ.get('NODE_OPTIONS', '')} --max-old-space-size={half}".strip()} if half > 4096 else {}


def _no_packages() -> dict[str, str]:
    """The settings that give scip-python a Python environment with no packages. Left to itself it reads every library
    the code imports that the active one holds, and a large one can keep it for hours; links inside a repository do
    not need them."""
    if not (_home() / "python" / "pyvenv.cfg").is_file():
        venv.create(_home() / "python", with_pip=False)
    return {"venvPath": str(_home()), "venv": "python"}


def _run(root: Path, command: str, *arguments: str) -> tuple[dict, set[str]]:
    program = _program(command)
    if program is None:
        raise RuntimeError(f"{command} is not installed, which needs Node.js: with it, add the repository again")
    node = _node()
    if node is None:
        raise RuntimeError("Node.js was not found: add the repository again from a terminal that has it")
    path = os.pathsep.join((str(Path(node).parent), os.environ.get("PATH", "")))
    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder) / "index.scip"
        done = subprocess.run([node, program, "index", "--output", str(output), *arguments], cwd=root, capture_output=True,
                              text=True, encoding="utf-8", errors="replace", timeout=max(1, _until - time.monotonic()), env=os.environ | _memory() | {"PATH": path})
        if "heap out of memory" in done.stderr:
            raise RuntimeError(f"{command} ran out of memory")
        if done.returncode or not output.is_file():
            raise RuntimeError(f"{command}: {(done.stderr or done.stdout).strip()[-300:]}")
        return references(output.read_bytes(), root.as_posix())


def _python(root: Path, paths: list[Path]) -> tuple[dict, set[str]]:
    """A copy of the Python files, with a pyrightconfig.json that names where imports start: flex writes nothing into
    a repository, and what Git ignores is not read."""
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder).resolve()
        starts = set()
        for path in paths:
            to = copy / path.relative_to(root)
            to.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, to)
            starts |= {up.relative_to(root).as_posix() for up in path.parents
                       if root in up.parents and (up.name == "src" or (up / "pyproject.toml").is_file())}
        (copy / "pyrightconfig.json").write_text(json.dumps(
            {"extraPaths": sorted(starts), "pythonPlatform": "All"} | _no_packages()), encoding="utf-8")
        with tempfile.TemporaryDirectory() as beside:
            packages = Path(beside, "packages.json")            # or it asks pip, which that Python does not have
            packages.write_text("[]", encoding="utf-8")
            found, covered = _run(copy, "scip-python", "--project-name", "repository", "--project-version", "0", "--quiet",
                                  "--environment", str(packages))
    here = lambda path: root.as_posix() + path[len(copy.as_posix()):]
    return ({(here(p), line, column): to and (here(to[0]), *to[1:]) for (p, line, column), to in found.items()},
            {here(p) for p in covered})


def _script(root: Path, paths: list[Path]) -> tuple[dict, set[str]]:
    """The repository's own TypeScript projects, then the files no project holds, under a tsconfig.json that is
    kept outside it: flex writes nothing into a repository."""
    found, covered = {}, set()
    projects = sorted({p.parent.relative_to(root).as_posix() for folder in {q.parent for q in paths} for p in
                       (up / "tsconfig.json" for up in (folder, *folder.parents) if up == root or root in up.parents) if p.is_file()})
    failed = None
    if projects:
        try:
            found, covered = _run(root, "scip-typescript", "--no-progress-bar", *(f"./{p}" for p in projects))      # never an option, whatever its name
        except RuntimeError as exc:                 # one project that cannot be read does not cost the others
            failed = exc
    left = [p.as_posix() for p in paths if p.as_posix() not in covered]
    if left:
        with tempfile.TemporaryDirectory() as folder:
            options = {"allowJs": True, "jsx": "preserve", "module": "esnext", "target": "esnext", "moduleResolution": "bundler",
                       "allowImportingTsExtensions": True, "skipLibCheck": True, "noEmit": True, "types": []}
            Path(folder, "tsconfig.json").write_text(json.dumps({"compilerOptions": options, "files": left}), encoding="utf-8")
            more, files = _run(root, "scip-typescript", "--no-progress-bar", folder)
        found, covered = more | found, covered | files
    if failed and not found:
        raise failed
    return found, covered


def read(root: Path, paths: list[Path]) -> tuple[dict, set[str], str]:
    """Every reference the indexers find in a repository, the files they covered, and a line on how it went."""
    global _until
    _until = time.monotonic() + TIMEOUT
    found, covered, said = {}, set(), []
    for name, extensions, ask in (("Python", PYTHON, _python), ("JavaScript and TypeScript", SCRIPT, _script)):
        mine = [p for p in paths if p.suffix[1:] in extensions]
        if not mine:
            continue
        try:
            more, files = ask(root, mine)
            found, covered = found | more, covered | files
            said.append(f"{name}: {len(files)} files linked")
        except (OSError, RuntimeError, ValueError, IndexError, subprocess.TimeoutExpired) as exc:
            said.append(f"{name}: calls not linked, {str(exc)[:300]}")
    index = root / "index.scip"
    try:
        if index.is_file():
            made = index.stat().st_mtime
            more, files = references(index.read_bytes(), root.as_posix())
            current = {f for f in files if Path(f).is_file() and Path(f).stat().st_mtime <= made}
            found |= {here: to for here, to in more.items() if here[0] in current and (to is None or to[0] in current)}
            covered |= current
            said.append(f"index.scip: {len(current)} files linked")
    except (OSError, ValueError, IndexError) as exc:
        said.append(f"index.scip: not read, {str(exc)[:200]}")
    return found, covered, "; ".join(said)
