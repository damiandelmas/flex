#!/usr/bin/env python3
"""Fetches the outside parts flexSQL needs on this computer, and refuses any whose sha256 is not the one in PINS.txt.

    python3 flexsql/fetch_binaries.py [--keep FOLDER] [--from PLACE] [--json]

The parts are the PART lines of PINS.txt. A part that is there and matches is passed over, so it can be run again.
--keep holds a second name for each part in FOLDER, so that installing flex anew downloads nothing twice.
--from takes the parts, by the last word of their address, from a folder or a web address; one that is not in the
folder comes from its maker.
Nothing but Python's standard library is used: it runs from a bare checkout as from the installed package."""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import platform
import shutil
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parent
RECORD = "parts.json"           # what was put in place: a part's own sha256 beside that of the archive it came in
TRIES = 3                       # in a row that bring nothing
QUIET = 60                      # seconds a connection may bring nothing before it is given up


class Part(NamedTuple):
    computer: str               # as computer() names it, or any
    path: str                   # where it belongs, under flexsql/
    sha256: str                 # of what is downloaded, an archive or the part itself
    url: str


class Refused(Exception):
    """The words are for the person."""


def computer() -> str:
    """This computer, as PINS.txt names it."""
    system = {"Linux": "linux", "Darwin": "macos", "Windows": "windows"}.get(platform.system(), platform.system().lower())
    machine = {"amd64": "x86_64", "x64": "x86_64", "aarch64": "arm64"}.get(platform.machine().lower(), platform.machine().lower())
    return f"{system}-{machine}"


def has_avx2() -> bool:
    """Whether our own faster vec0 runs here. Only Linux on Intel and AMD has one."""
    try:
        flags = Path("/proc/cpuinfo").read_text().split()
    except OSError:
        return False
    return "avx2" in flags and "fma" in flags


def pins(path: Path | None = None) -> list[Part]:
    lines = (path or ROOT / "PINS.txt").read_text(encoding="utf-8").splitlines()
    return [Part(*line.split()[2:6]) for line in lines if line.startswith("# PART ")]


def parts(here: str | None = None, every: list[Part] | None = None) -> list[Part]:
    """What this computer needs. Raises where flex cannot run."""
    here, every = here or computer(), pins() if every is None else every
    chosen = {p.path: p for p in every if p.computer in (here, "any")}
    # A computer counts once the shell, which we build, is pinned for it: the makers' parts alone search nothing.
    known = sorted({p.computer for p in every if Path(p.path).stem == "sqlite3"})
    if here not in known:
        raise Refused(f"flex has no parts for this computer ({here}). It runs on {', '.join(known)}.")
    if here == "linux-x86_64" and not has_avx2():
        chosen.update({p.path: p for p in every if p.computer == here + "-plain"})
    return list(chosen.values())


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as file:
        while block := file.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def _download(url: str, out: Path, say) -> None:
    """One connection's worth of the file, after what `out` already holds."""
    had = out.stat().st_size if out.exists() else 0
    headers = {"User-Agent": "flex-setup", **({"Range": f"bytes={had}-"} if had else {})}
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=QUIET) as reply:
        had = had if reply.status == 206 else 0         # a server that knows no ranges sends the whole again
        size, told = had + int(reply.headers.get("Content-Length") or -had), time.monotonic()
        with open(out, "ab" if had else "wb") as file:
            while block := reply.read1(1 << 20):
                file.write(block)
                had += len(block)
                if time.monotonic() - told > 10:
                    told = time.monotonic()
                    say(f"{out.name.removesuffix('.part')}: {had >> 20} of {size >> 20 or '?'} MB")
    if size and had != size:
        raise OSError(f"{had} of {size} bytes came")


def download(url: str, out: Path, say) -> None:
    """The file whole. A connection that breaks or goes quiet is taken up again where it stopped, for as long as each brings something."""
    left = TRIES
    while True:
        before = out.stat().st_size if out.exists() else 0
        try:
            return _download(url, out, say)
        except urllib.error.HTTPError as error:
            if error.code == 416:                       # what is held is no part of this file
                out.unlink(missing_ok=True)
            fault = error
        except (OSError, http.client.HTTPException) as error:
            fault = error
        left = TRIES if out.exists() and out.stat().st_size > before else left - 1
        if left <= 0:
            raise OSError(str(fault) or type(fault).__name__) from fault
        time.sleep(2)


def _obtain(part: Part, folder: Path, place: str | None, say) -> Path:
    """What the part's address gives, checked."""
    name = part.url.rsplit("/", 1)[1]
    out = folder / name
    if place and "://" not in place and (Path(place) / name).is_file():
        shutil.copyfile(Path(place) / name, out)
    else:
        url = f"{place.rstrip('/')}/{name}" if place and "://" in place else part.url
        try:
            download(url, out, say)
        except OSError as error:
            raise Refused(f"{name} could not be downloaded from {url}: {error}") from error
    got = sha256(out)
    if got != part.sha256:
        raise Refused(f"{name} is not the file that was pinned (sha256 {got}, wanted {part.sha256}). It was not used.")
    return out


def _unpack(archive: Path, name: str, out: Path) -> None:
    """The one file of that name out of a maker's archive; an address that is no archive is the part itself."""
    if archive.name.endswith(".zip"):
        with zipfile.ZipFile(archive) as held:
            member = next((n for n in held.namelist() if n.rsplit("/", 1)[-1] == name), None)
            if member:
                with held.open(member) as source, open(out, "wb") as file:
                    shutil.copyfileobj(source, file)
    elif archive.name.endswith(".tar.gz"):
        with tarfile.open(archive, "r:gz") as held:
            member = next((m for m in held if m.isfile() and m.name.rsplit("/", 1)[-1] == name), None)
            if member:
                with held.extractfile(member) as source, open(out, "wb") as file:
                    shutil.copyfileobj(source, file)
    else:
        os.replace(archive, out)
        return
    if not member:
        raise Refused(f"{archive.name} holds no {name}")


def _put(source: Path, out: Path) -> None:
    """The file under one more name, and copied where that cannot be. It appears whole or not at all."""
    out.parent.mkdir(parents=True, exist_ok=True)
    part = out.with_name(f".{out.name}.{os.getpid()}")
    part.unlink(missing_ok=True)
    try:
        try:
            os.link(source, part)
        except OSError:
            shutil.copy2(source, part)
        os.replace(part, out)
    finally:
        part.unlink(missing_ok=True)


def _record(root: Path) -> dict:
    try:
        return json.loads((root / RECORD).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def there(part: Part, root: Path = ROOT, record: dict | None = None) -> bool:
    """Whether the part is in place and is the pinned one."""
    path = root / part.path
    if not path.is_file():
        return False
    noted = (_record(root) if record is None else record).get(part.path, {})
    return sha256(path) == (noted.get("file") if noted.get("pin") == part.sha256 else part.sha256)


def fetch(root: Path = ROOT, keep: Path | None = None, place: str | None = None, here: str | None = None,
          say=lambda line: print(line, file=sys.stderr, flush=True), every: list[Part] | None = None) -> dict:
    """Put every part this computer needs in place. Raises Refused at the first that cannot be had."""
    here, record, fetched, had = here or computer(), _record(root), [], []
    for part in parts(here, every):
        if there(part, root, record):
            had.append(part.path)
            continue
        out, name = root / part.path, Path(part.path).name
        kept = keep / f"{part.sha256[:16]}-{name}" if keep else None
        noted = kept.with_name(kept.name + ".sha256") if kept else None
        if not (kept and kept.is_file() and noted.is_file() and noted.read_text().strip() == sha256(kept)):
            root.mkdir(parents=True, exist_ok=True)
            say(f"fetching {name}")
            with tempfile.TemporaryDirectory(prefix=".fetch-", dir=root) as folder:
                ready = Path(folder) / "ready" / name
                ready.parent.mkdir()
                _unpack(_obtain(part, Path(folder), place, say), name, ready)
                ready.chmod(0o644 if name.endswith(".gguf") else 0o755)
                _put(ready, kept or out)
            fetched.append(part.path)
            if kept:
                noted.write_text(sha256(kept) + "\n")
        else:
            had.append(part.path)
        if kept:
            _put(kept, out)
        record[part.path] = {"pin": part.sha256, "file": sha256(out)}
        new = root / (RECORD + ".new")
        new.write_text(json.dumps(record, indent=1) + "\n", encoding="utf-8")
        os.replace(new, root / RECORD)
    return {"computer": here, "fetched": fetched, "already_there": had}


def main() -> int:
    options = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    options.add_argument("--keep", type=Path)
    options.add_argument("--from", dest="place", default=os.environ.get("FLEX_PARTS_FROM") or None)
    options.add_argument("--json", action="store_true")
    asked = options.parse_args()
    try:
        done = fetch(keep=asked.keep, place=asked.place)
    except (Refused, OSError) as error:
        print(json.dumps({"ok": False, "why": str(error)}) if asked.json else f"fetch_binaries: {error}",
              file=sys.stdout if asked.json else sys.stderr)
        return 1
    print(json.dumps({"ok": True, **done}) if asked.json else
          f"every part for {done['computer']} is there: {len(done['fetched'])} fetched, {len(done['already_there'])} already there")
    return 0


if __name__ == "__main__":
    sys.exit(main())
