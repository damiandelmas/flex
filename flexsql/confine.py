"""What a query sent to the flex tool cannot do, enforced by the kernel.

The tool reads and writes databases and reads files. It does not run programs,
write other files or open network connections. The SQLite shell has a dozen ways
to do those (.shell, .output |cmd, .read |cmd, edit(), .once, .www, writefile(),
VACUUM INTO, a loaded library), and SQL can build more at run time, so nothing
is matched by name here: the shell process is started already unable to. Landlock
(version 3, Linux 6.2) governs programs and file writes, seccomp the network. Both hold for
anything the process starts or loads, and cannot be lifted from inside.

Used by the launcher when FLEXSQL_TOOL=1, which the MCP servers set. The flexsql
command typed in a terminal is unchanged.
"""
from __future__ import annotations

import ctypes
import os
import platform
import sqlite3
import struct
from pathlib import Path

EXECUTE, WRITE_FILE = 1, 2
REMOVE_DIR, REMOVE_FILE = 1 << 4, 1 << 5
MAKE = sum(1 << n for n in range(6, 13))        # every kind of new entry
MAKE_REG = 1 << 8
READ_FILE, READ_DIR = 1 << 2, 1 << 3
REFER, TRUNCATE = 1 << 13, 1 << 14
CREATE_RULESET, ADD_RULE, RESTRICT_SELF = 444, 445, 446
O_PATH = 0o10000000
# AUDIT_ARCH, then the calls refused: socket, socketpair, ptrace, process_vm_writev, io_uring_setup.
REFUSED = {"x86_64": (0xC000003E, (41, 53, 101, 311, 425)), "aarch64": (0xC00000B7, (198, 199, 117, 271, 425))}

# What the shell and its libraries open to run, none of it anyone's: with these a call limited to some databases starts,
# embeds a question and tells the local time. /proc itself is not here, since it holds every process's environment.
SYSTEM = ("/usr/lib", "/usr/lib64", "/lib", "/lib64", "/etc/ld.so.cache", "/etc/localtime", "/usr/share/zoneinfo", "/sys/devices/system",
          "/proc/cpuinfo", "/proc/meminfo", "/dev/null", "/dev/zero", "/dev/urandom")

_libc = ctypes.CDLL(None, use_errno=True) if os.name == "posix" else None


def available() -> bool:
    if not _libc or platform.system() != "Linux" or platform.machine() not in REFUSED:
        return False
    return _libc.syscall(CREATE_RULESET, None, ctypes.c_size_t(0), ctypes.c_uint32(1)) >= 3


# A Mac's own sandbox, which the kernel enforces. Deprecated by name and in wide use; there is no other for a program
# that is not an app.
SEATBELT = "/usr/bin/sandbox-exec"


def seatbelt_available() -> bool:
    return platform.system() == "Darwin" and os.access(SEATBELT, os.X_OK)


def seatbelt(program: Path, *, write_files=(), write_folders=()) -> list[str]:
    """What to put before the command: the program may read, may start no other program, may not use the network,
    and writes only the files and folders named."""
    def quoted(path) -> str:
        return '"' + os.path.realpath(path).replace("\\", "\\\\").replace('"', '\\"') + '"'

    allowed = [f"(literal {quoted(path)})" for path in ("/dev/null", *write_files)]
    allowed += [f"(subpath {quoted(path)})" for path in write_folders]
    profile = ("(version 1)(allow default)(deny network*)(deny process-exec*)"
               f"(allow process-exec* (literal {quoted(program)}))"
               f"(deny file-write*)(allow file-write* {' '.join(allowed)})")
    return [SEATBELT, "-p", profile]


def _interpreter(program: Path) -> str | None:
    """The dynamic loader an ELF program names; the kernel opens it to start the program."""
    data = program.read_bytes()[:4096]
    if data[:5] != b"\x7fELF\x02":
        return None
    offset, = struct.unpack_from("<Q", data, 32)
    size, count = struct.unpack_from("<HH", data, 54)
    for n in range(count):
        kind, = struct.unpack_from("<I", data, offset + n * size)
        if kind == 3:
            start, = struct.unpack_from("<Q", data, offset + n * size + 8)
            return data[start:data.index(b"\0", start)].decode()
    return None


def _checked(result: int, what: str) -> int:
    if result < 0:
        raise OSError(ctypes.get_errno(), what)
    return result


def beside(database) -> list[str]:
    """The files SQLite keeps beside a database while it is in use."""
    return [f"{database}{end}" for end in ("-wal", "-shm", "-journal")]


def restriction(program: Path, *, write_files=(), write_folders=(), change_files=(), read_files=None):
    """A function for the child, run between fork and exec. It fails closed: if any
    step is refused the program is not started.

    read_files, when given, are the only files it may read, beside the system's own and those it may write;
    change_files it may also cut short. It may not make a file that is not there, or empty a database."""
    handled = EXECUTE | WRITE_FILE | REMOVE_DIR | REMOVE_FILE | MAKE | REFER | TRUNCATE
    reading = 0
    if read_files is not None:
        reading = READ_FILE
        handled |= READ_FILE | READ_DIR
    rules = [(program, EXECUTE), ("/dev/null", WRITE_FILE | TRUNCATE)]
    loader = _interpreter(program)
    if loader:
        rules.append((loader, EXECUTE))
    # Not TRUNCATE: SQLite writes a -shm file in place, while anything that
    # replaces a file's content (writefile, .output) opens it empty first.
    rules += [(path, WRITE_FILE) for path in write_files if os.path.isfile(path)]
    rules += [(path, WRITE_FILE | TRUNCATE | MAKE_REG | REMOVE_FILE | reading) for path in write_folders]
    rules += [(path, WRITE_FILE | TRUNCATE | reading) for path in change_files if os.path.isfile(path)]
    if reading:
        rules += [(path, READ_FILE | (READ_DIR if os.path.isdir(path) else 0))
                  for path in (program, *SYSTEM, *read_files, *write_files) if os.path.exists(path)]
    arch, calls = REFUSED[platform.machine()]
    filters = [(0x20, 0, 0, 4), (0x15, 1, 0, arch), (0x06, 0, 0, 0x80000000), (0x20, 0, 0, 0),
               (0x35, len(calls) + 1, 0, 0x40000000)]   # another call table: refused as well
    filters += [(0x15, len(calls) - n, 0, call) for n, call in enumerate(calls)]
    filters += [(0x06, 0, 0, 0x7FFF0000), (0x06, 0, 0, 0x00050001)]
    code = b"".join(struct.pack("<HBBI", *f) for f in filters)

    def apply() -> None:
        attributes = ctypes.create_string_buffer(struct.pack("<Q", handled), 8)
        ruleset = _checked(_libc.syscall(CREATE_RULESET, attributes, ctypes.c_size_t(8), ctypes.c_uint32(0)), "ruleset")
        for path, rights in rules:
            handle = os.open(path, O_PATH | os.O_CLOEXEC)
            rule = ctypes.create_string_buffer(struct.pack("<Qi", rights, handle), 12)
            _checked(_libc.syscall(ADD_RULE, ruleset, 1, rule, ctypes.c_uint32(0)), f"rule for {path}")
            os.close(handle)
        _checked(_libc.prctl(38, 1, 0, 0, 0), "no_new_privs")
        _checked(_libc.syscall(RESTRICT_SELF, ruleset, ctypes.c_uint32(0)), "restrict")
        os.close(ruleset)
        table = ctypes.create_string_buffer(code, len(code))
        program_ = ctypes.create_string_buffer(struct.pack("<HxxxxxxQ", len(filters), ctypes.addressof(table)), 16)
        _checked(_libc.prctl(22, 2, program_, 0, 0), "seccomp")

    return apply


class Held:
    """The databases a read may touch, kept openable by a process that cannot create files.

    A reader of a WAL database has to write its -shm file, and to create it when
    nobody has the database open. The launcher opens such a database first, and
    the reader is given that one file."""

    def __init__(self, databases):
        self.connections, self.files = [], []
        for path in dict.fromkeys(str(Path(p).resolve()) for p in databases):
            try:
                with open(path, "rb") as f:
                    head = f.read(20)
                if head[:15] != b"SQLite format 3":
                    continue
                if head[18] != 2:
                    if os.path.isfile(path + "-journal") and os.path.getsize(path + "-journal"):
                        # A write that died: whoever may write puts the database right first.
                        db = sqlite3.connect(f"file:{path}?mode=rw", uri=True)
                        self.connections.append(db)
                        db.execute("PRAGMA schema_version").fetchone()
                    continue
                # Even when a -shm is there: it can be left over, and the first
                # process to open the database empties it, which the reader may not.
                db = sqlite3.connect(f"file:{path}?mode=rw", uri=True)
                self.connections.append(db)
                db.execute("PRAGMA schema_version").fetchone()
            except (OSError, sqlite3.Error, IndexError):
                continue
            self.files.append(path + "-shm")

    def close(self) -> None:
        for db in self.connections:
            db.close()
