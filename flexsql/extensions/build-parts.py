#!/usr/bin/env python3
"""Put flexSQL's parts for this computer in place: build the SQLite shell and our two small add-ons, and fetch the
makers' vector and embedding add-ons. Each download is refused unless its sha256 is the one written here.

    python3 flexsql/extensions/build-parts.py [--ours]      with --ours only what we build, and nothing of the makers

For GitHub's build machines. A person's computer gets its parts from the downloader, never by building."""

import hashlib
import io
import platform
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
import zipfile
from pathlib import Path

EXTENSIONS = Path(__file__).resolve().parent
ROOT = EXTENSIONS.parent

AMALGAMATION = ("https://sqlite.org/2026/sqlite-amalgamation-3530400.zip",
                "1e71ddf93849c6a6ecf58b827c0692073d2dd7ee40196158068f7b29f422e87d")
MAKERS = {
    ("Windows", "AMD64"): {
        "vec0.dll": ("https://github.com/asg017/sqlite-vec/releases/download/v0.1.9/sqlite-vec-0.1.9-loadable-windows-x86_64.tar.gz",
                     "51581189d52066b4dfc6631f6d7a3eab7dedc2260656ab09ca97ab3fb8165983"),
        "ai.dll": ("https://github.com/sqliteai/sqlite-ai/releases/download/1.0.8/ai-windows-cpu-x86_64-1.0.8.tar.gz",
                   "a337ddaddca80fae99a9d2a31ca0874fe37c0fe3e8d3ef6d8c7f44d982dbe0c7"),
        "qdrant.exe": ("https://github.com/qdrant/qdrant/releases/download/v1.21.0/qdrant-x86_64-pc-windows-msvc.zip",
                       "204f52da70a6dc6b2efb8e28566a622c5cc5dad8b869578543d6c03c3677446a"),
    },
    ("Linux", "x86_64"): {
        "vec0.so": ("https://github.com/asg017/sqlite-vec/releases/download/v0.1.9/sqlite-vec-0.1.9-loadable-linux-x86_64.tar.gz",
                    "b959baa1d8dc88861b1edb337b8587178cdcb12d60b4998f9d10b6a82052d5d7"),
        "ai.so": ("https://github.com/sqliteai/sqlite-ai/releases/download/1.0.8/ai-linux-cpu-x86_64-1.0.8.tar.gz",
                  "df87eb7ce133296a49ccd8733529c84cb24b12ca5341767f262704530a0ede17"),
        "qdrant": ("https://github.com/qdrant/qdrant/releases/download/v1.21.0/qdrant-x86_64-unknown-linux-musl.tar.gz",
                   "3d31e85e54cf6e461680dafdbe7d45ac6e16635ba6e7fa721e1b65c707d03e69"),
    },
    ("Linux", "aarch64"): {
        "vec0.so": ("https://github.com/asg017/sqlite-vec/releases/download/v0.1.9/sqlite-vec-0.1.9-loadable-linux-aarch64.tar.gz",
                    "ea03d39541e478fab5974253c461e1cb5d77742f69e40cf96e3fad5bc309a37c"),
        "ai.so": ("https://github.com/sqliteai/sqlite-ai/releases/download/1.0.8/ai-linux-cpu-arm64-1.0.8.tar.gz",
                  "512c306f6fe1cc3d99e7ebc3e6af1e0c426e58ebb658d78e92dead94a719351a"),
        "qdrant": ("https://github.com/qdrant/qdrant/releases/download/v1.21.0/qdrant-aarch64-unknown-linux-musl.tar.gz",
                   "dbd156b5242d99c132e29bf51d23fa54e2aa6dc6cb8efdb3d203703a201a1556"),
    },
    ("Darwin", "arm64"): {
        "vec0.dylib": ("https://github.com/asg017/sqlite-vec/releases/download/v0.1.9/sqlite-vec-0.1.9-loadable-macos-aarch64.tar.gz",
                       "8282126333399ddfe98bbbcc7a1936e7252625aac49df056a98be602e46bfd29"),
        "ai.dylib": ("https://github.com/sqliteai/sqlite-ai/releases/download/1.0.8/ai-macos-arm64-1.0.8.tar.gz",
                     "56847613698b824980eb3ec98aedc4216846b28b5768094f2e885a6208065fce"),
        "qdrant": ("https://github.com/qdrant/qdrant/releases/download/v1.21.0/qdrant-aarch64-apple-darwin.tar.gz",
                   "42fa18e85665494fa2df53581f7ef109a3a80b09ff3442e635ca7968cf1ee7b7"),
    },
}
# How the pinned Linux shell was built, as its own `pragma compile_options` says.
FEATURES = """BYTECODE_VTAB CARRAY DBPAGE_VTAB DBSTAT_VTAB EXPLAIN_COMMENTS FTS3 FTS4 FTS5 GEOPOLY MATH_FUNCTIONS
OFFSET_SQL_FUNC PERCENTILE PREUPDATE_HOOK RTREE SESSION STMTVTAB STMT_SCANSTATUS UNKNOWN_SQL_FUNCTION""".split()
DEFINES = [f"-DSQLITE_ENABLE_{name}" for name in FEATURES] + ["-DSQLITE_DQS=0", "-DSQLITE_THREADSAFE=1",
                                                              "-DSQLITE_STRICT_SUBTYPE=1", "-DHAVE_ISNAN"]


def fetch(url: str, digest: str) -> bytes:
    with urllib.request.urlopen(url, timeout=600) as reply:
        data = reply.read()
    got = hashlib.sha256(data).hexdigest()
    if got != digest:
        sys.exit(f"build-parts: {url} has sha256 {got}, wanted {digest}")
    return data


def compile_to(out: Path, *args: str) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    # On Windows, MinGW's gcc with its libraries built in, so that a person's computer needs no compiler runtime.
    command = ["gcc", "-static"] if sys.platform == "win32" else ["cc"]
    subprocess.run([*command, "-O2", *args, "-o", str(out)], check=True)
    print(f"built {out}")


def member_of(url: str, data: bytes, name: str) -> bytes:
    """One file out of a maker's archive, by its name."""
    if url.endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            return archive.read(next(n for n in archive.namelist() if Path(n).name == name))
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        member = next(m for m in archive.getmembers() if m.isfile() and Path(m.name).name == name)
        with archive.extractfile(member) as part:
            return part.read()


def main() -> int:
    here = (platform.system(), platform.machine())
    if here not in MAKERS:
        sys.exit(f"build-parts: not yet for {here[0]} {here[1]}")
    system = here[0]
    suffix = {"Darwin": ".dylib", "Windows": ".dll"}.get(system, ".so")
    shell = "sqlite3.exe" if system == "Windows" else "sqlite3"
    libraries = {"Linux": ["-lm", "-lpthread", "-ldl"], "Darwin": ["-lm", "-lpthread"], "Windows": []}[system]
    with tempfile.TemporaryDirectory() as folder:
        zipfile.ZipFile(io.BytesIO(fetch(*AMALGAMATION))).extractall(folder)
        source = next(Path(folder).glob("sqlite-amalgamation-*"))
        # The flex tool runs no programs: on Windows, where no sandbox holds that, the shell is built unable to.
        compile_to(ROOT / "bin" / shell, *DEFINES, *(["-DSQLITE_NOHAVE_SYSTEM"] if system == "Windows" else []), str(source / "shell.c"), str(source / "sqlite3.c"), *libraries)
        shared = "-dynamiclib" if system == "Darwin" else "-shared"
        # fileio's functions are built into the shell. The add-on is for other programs, and on Windows its source
        # needs a header of SQLite's that is not vendored here.
        for name in ("eval", "toolrule") if system == "Windows" else ("eval", "fileio", "toolrule"):
            compile_to(EXTENSIONS / (name + suffix), "-fPIC", shared, f"-I{source}", str(EXTENSIONS / (name + ".c")))
        for name, (url, digest) in ({} if "--ours" in sys.argv[1:] else MAKERS[here]).items():
            out = (ROOT / "bin" if name.startswith("qdrant") else EXTENSIONS) / name
            out.write_bytes(member_of(url, fetch(url, digest), name))
            out.chmod(0o755)
            print(f"fetched {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
