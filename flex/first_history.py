"""A person's first history: find it, keep it, make it searchable, say how far it is.

    python -m flex.first_history find                     what is there, and the disk it needs
    python -m flex.first_history keep [--yes]             have Claude Code keep its sessions 999 days
    python -m flex.first_history report                   what can be searched so far
    python -m flex.first_history embed [--limit 5 --yes]  make the vectors on the person's own Modal account

Each prints one JSON object. Loading is not here: the worker that follows live
sessions loads the old ones too, the newest first (scan_sessions). It also makes
the vectors on this computer; ``embed`` does the same work faster, elsewhere, and
either goes on where the other stopped. Without --yes, ``keep`` and ``embed`` only
say what they would do.
"""
from __future__ import annotations

import argparse
import collections
import json
import os
import re
import shutil
import sqlite3
import sys
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path

DATABASE = "claude_code"
KEEP_DAYS = 999
DISK_FOR_EACH_BYTE = 2          # a database takes about twice the room of its sessions, vectors included

# ── Finding ──────────────────────────────────────────────────────────────


def _day(seconds) -> str | None:
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%d") if seconds else None


def _homes() -> list[Path]:
    from flex.modules.claude_code.compile.worker import CLAUDE_PROJECTS, other_claude_homes
    return [CLAUDE_PROJECTS.parent, *other_claude_homes()]


def _files():
    from flex.modules.claude_code.compile.session_files import is_session_file
    from flex.modules.claude_code.compile.worker import _session_files
    return [p for p in _session_files() if is_session_file(p) and not p.is_symlink()]


def find() -> dict:
    """How many sessions there are, how large and from when. No file is opened."""
    sessions = subagents = size = 0
    first = last = None
    for path in _files():
        try:
            stat = path.stat()
        except OSError:
            continue
        if path.name.startswith("agent-"):
            subagents += 1
        else:
            sessions += 1
        size += stat.st_size
        first, last = min(first or stat.st_mtime, stat.st_mtime), max(last or 0, stat.st_mtime)
    home = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex"))
    while not home.exists():
        home = home.parent
    free, needed = shutil.disk_usage(home).free, size * DISK_FOR_EACH_BYTE
    return {"folders": [str(h) for h in _homes()], "sessions": sessions, "subagent_sessions": subagents,
            "bytes": size, "oldest": _day(first), "newest": _day(last),
            "disk_needed": needed, "disk_free": free, "disk_is_enough": free > needed}


# ── Claude Code's own cleanup ────────────────────────────────────────────

_CLEANUP = re.compile(r'("cleanupPeriodDays"\s*:\s*)(-?\d+(?:\.\d+)?)')


def _with_days(text: str, days: int) -> str:
    """The same settings file with the one value changed, and nothing else moved."""
    wanted = {**json.loads(text), "cleanupPeriodDays": days}
    if len(_CLEANUP.findall(text)) == 1:
        new = _CLEANUP.sub(lambda m: m.group(1) + str(days), text)
    else:
        rest = text[text.index("{") + 1:]
        comma = "" if rest.strip() == "}" else ","
        end = "\r\n" if "\r\n" in text else "\n"
        new = text[:text.index("{") + 1] + f'{end}  "cleanupPeriodDays": {days}{comma}' + (rest if comma else f"{end}}}{end}")
    try:
        if json.loads(new) == wanted:
            return new
    except ValueError:
        pass
    return json.dumps(wanted, indent=2, ensure_ascii=False) + "\n"


def keep(yes: bool = False, days: int = KEEP_DAYS) -> dict:
    """Raise Claude Code's cleanupPeriodDays, by which it deletes old sessions."""
    results = []
    for home in _homes():
        path = home / "settings.json"
        found = {"file": str(path), "was": None}
        results.append(found)
        try:
            text = path.read_bytes().decode("utf-8") if path.exists() else "{}\n"     # its line endings are kept
            settings = json.loads(text)
            if not isinstance(settings, dict):
                raise ValueError("not an object")
        except (OSError, ValueError) as error:
            found["left"] = f"the file could not be read as settings: {error}"
            continue
        was = found["was"] = settings.get("cleanupPeriodDays")
        if was == 0:
            found["left"] = "0 was set: this person chose that Claude Code keeps no sessions"
        elif isinstance(was, (int, float)) and was >= days:
            found["left"] = "it is already as high"
        elif not yes:
            found["would_be"] = days
        else:
            target = path.resolve()         # the file may be a link into a person's own dotfiles
            target.parent.mkdir(parents=True, exist_ok=True)
            part = target.with_name(target.name + ".flex-part")
            part.unlink(missing_ok=True)
            try:        # settings can hold keys: no one else may read the part file, even for a moment
                with open(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
                    file.write(_with_days(text, days).encode("utf-8"))
                if target.exists():
                    shutil.copymode(target, part)
                os.replace(part, target)
            finally:
                part.unlink(missing_ok=True)
            found["now"] = days
    return {"default": 30, "files": results}


# ── How far it is ────────────────────────────────────────────────────────


def _path_of(database: str) -> Path | None:
    from flex.registry import resolve_cell
    path = resolve_cell(database)
    return Path(path) if path and Path(path).exists() else None


def _read(path: Path):
    return closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30))


def _time_left(db, waiting: int) -> int | None:
    """Seconds until the vectors are made here, once ten minutes of work give a pace."""
    from flex.core import get_meta
    from flex.lifecycle_jobs import PACE_KEY
    try:
        pace = json.loads(get_meta(db, PACE_KEY) or "{}")
    except ValueError:
        return None
    if not waiting:
        return 0
    if pace.get("worked", 0) < 600 or not pace.get("chars"):
        return None
    chars = db.execute("SELECT coalesce(sum(length(content)), 0) FROM _raw_chunks "
                       "WHERE embedding IS NULL AND content IS NOT NULL").fetchone()[0]
    return round(chars * pace["passed"] / pace["chars"])


def _running(database: str) -> dict:
    """What the worker is doing, from the status it writes every two seconds."""
    home = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex"))
    try:
        status = json.loads((home / "lifecycle-status.json").read_text())
    except (OSError, ValueError):
        return {"worker": False}
    now = {"reconcile": "loading", "semantic": "embedding", "events": "loading"}
    alive = time.time() - status.get("updated_at", 0) < 60
    said = [r["message"] for r in status.get("not_followed") or () if r.get("database") == database]
    return {"worker": alive, "doing": now.get((status.get("cells", {}).get(database) or {}).get("operation")),
            **({"slower": said[0]} if said else {})}


def report(database: str = DATABASE) -> dict:
    """What can be searched so far: by words what is loaded, by meaning what has a vector."""
    from flex.compile.embed import RUN_KEY, RUN_QUIET_S
    from flex.core import get_meta
    files, path = _files(), _path_of(database)
    result = {"sessions_found": len(files), "sessions_loaded": 0, "messages": 0, "with_vector": 0,
              "months_complete": [], "months_under_way": [], "seconds_left": None}
    if path is None:
        return {**result, "running": {**_running(database), "modal": False}}
    with _read(path) as db:
        try:
            sizes = dict(db.execute("SELECT session_id, size FROM _session_file_state"))
        except sqlite3.OperationalError:        # nothing has been loaded yet
            sizes = {}
        unread = set()
        for file in files:
            stat = file.stat() if file.exists() else None
            if stat and sizes.get(file.stem, -1) < stat.st_size:
                unread.add(datetime.fromtimestamp(stat.st_mtime, timezone.utc).strftime("%Y-%m"))
                result["sessions_loaded"] -= 1
        result["sessions_loaded"] += len(files)
        month = "strftime('%Y-%m', CASE WHEN timestamp > 100000000000 THEN timestamp / 1000 ELSE timestamp END, 'unixepoch')"
        every = dict(db.execute(f"SELECT {month}, count(*) FROM _raw_chunks GROUP BY 1"))
        waits = dict(db.execute(f"SELECT {month}, count(*) FROM _raw_chunks "
                                "WHERE embedding IS NULL AND content IS NOT NULL GROUP BY 1"))
        result["messages"], waiting = sum(every.values()), sum(waits.values())
        result["with_vector"] = result["messages"] - waiting
        # A month is complete when none of its messages waits and no file last changed in it is unread.
        months = sorted((m for m in every if m), reverse=True)
        result["months_complete"] = [m for m in months if not waits.get(m) and m not in unread]
        result["months_under_way"] = sorted({m for m in months if waits.get(m)} | unread, reverse=True)
        result["seconds_left"] = _time_left(db, waiting)
        modal = time.time() - float(get_meta(db, RUN_KEY) or 0) < RUN_QUIET_S
    return {**result, "running": {**_running(database), "modal": modal}}


# ── Embedding on Modal ───────────────────────────────────────────────────

BATCH_TEXTS, BATCH_CHARS = 4_000, 2_000_000
FIRST_CHARS = 200_000           # the first batch is small: it shows the pace, before which the price is a guess
IN_FLIGHT = 6                   # for four cards: two wait, so that none stands idle
CHARS_A_SECOND = 60_000         # one card
CARD_AN_HOUR = 1.10             # dollars for an A10G; --price when Modal's page says otherwise
BESIDE = 1.5                    # and what Modal bills with it: starting, waiting, processor and memory
AGREE = 0.9999                  # the lowest cosine between a vector made there and one made here
TRIES = 3
TELLS = ("The text of these messages is sent to your own Modal account, with any password "
         "or key that was ever written in a session. The vectors come back; flex stores no text there.")


class Stop(Exception):
    """The run cannot start or go on; the words are for the person."""


def _dollars(seconds: float, price: float) -> float:
    return seconds * price / 3600 * BESIDE


def _waiting(db) -> tuple[int, int]:
    return tuple(db.execute("SELECT count(*), coalesce(sum(length(content)), 0) FROM _raw_chunks "
                            "WHERE embedding IS NULL AND content IS NOT NULL").fetchone())


def plan(database: str = DATABASE, price: float = CARD_AN_HOUR) -> dict:
    path = _path_of(database)
    if path is None:
        raise Stop(f"There is no database named {database} yet.")
    with _read(path) as db:
        texts, chars = _waiting(db)
    return {"messages": texts, "characters": chars,
            "dollars_about": round(_dollars(chars / CHARS_A_SECOND, price), 2) if chars else 0,
            "card_an_hour": price, "tells": TELLS}


def _batches(db, first=BATCH_CHARS):
    """Lists of (rowid, id, text) in the order flex embeds, each text once; ``first`` characters in the first."""
    from flex.compile.embed import embedding_order
    taken, batch, size, most = set(), [], 0, first
    for condition, params in embedding_order(db, whole=True):
        rows = [r[0] for r in db.execute(
            f"SELECT rowid FROM _raw_chunks WHERE embedding IS NULL AND content IS NOT NULL AND {condition} "
            "ORDER BY timestamp DESC", params) if r[0] not in taken]
        taken.update(rows)
        for start in range(0, len(rows), 500):
            part = rows[start:start + 500]
            found = {r[0]: r for r in db.execute(
                f"SELECT rowid, id, content FROM _raw_chunks WHERE rowid IN ({','.join('?' * len(part))}) "
                "AND embedding IS NULL AND content IS NOT NULL", part)}     # the worker may have made it by now
            for row in (found[r] for r in part if r in found):
                if batch and (len(batch) >= BATCH_TEXTS or size + len(row[2]) > most):
                    yield batch
                    batch, size, most = [], 0, BATCH_CHARS
                batch.append(row)
                size += len(row[2])
    if batch:
        yield batch


def _check(db, remote, encode_here, window) -> float:
    """Embed twenty texts there and here, long ones among them; seconds of card used."""
    import numpy as np
    pick = ("SELECT substr(content, 1, 24000) FROM _raw_chunks WHERE embedding IS NULL AND content IS NOT NULL "
            "AND typeof(content) = 'text' AND length(content) {} ORDER BY timestamp DESC LIMIT {}")
    texts = [r[0] for r in [*db.execute(pick.format("< 12000", 16)), *db.execute(pick.format(">= 12000", 4))]]
    answer = remote.answer(remote.send(texts, window))
    here, windows = encode_here(texts, return_windows=True)
    there = [answer["windows"].get(i, [v]) for i, v in enumerate(answer["vectors"])]
    lowest = 1.0
    for i, text_windows in enumerate(windows):
        if len(text_windows) != len(there[i]):
            raise Stop("The texts are cut differently there and here. Nothing was written.")
        for a, b in [(here[i], answer["vectors"][i]), *zip(text_windows, there[i])]:
            a, b = np.asarray(a, dtype=np.float32), np.asarray(b, dtype=np.float32)
            lowest = min(lowest, float(a @ b / np.linalg.norm(a) / np.linalg.norm(b)))
    if not lowest >= AGREE:
        raise Stop(f"The vectors made there differ from those made here (cosine {lowest:.5f}). Nothing was written.")
    return answer["seconds"]


def _save(db, batch, answer) -> int:
    """Store one batch in short writes, only where the text still has no vector."""
    import numpy as np

    from flex.compile.windows import store_windows
    from flex.modules.claude_code.compile.worker import LetOthersIn
    from flex.retrieve.vector_generation import bump_vector_generation
    saved = 0
    for start in range(0, len(batch), 250):
        for attempt in range(10):
            try:
                written = 0
                db.execute("BEGIN IMMEDIATE")
                for i, (rowid, chunk, text) in enumerate(batch[start:start + 250], start):
                    vector = np.asarray(answer["vectors"][i], dtype=np.float32).tobytes()
                    if db.execute("UPDATE _raw_chunks SET embedding = ? WHERE rowid = ? AND embedding IS NULL "
                                  "AND content = ?", (vector, rowid, text)).rowcount:
                        store_windows(db, chunk, answer["windows"].get(i))
                        written += 1
                bump_vector_generation(db, "_raw_chunks")
                db.commit()
                saved += written
                break
            except sqlite3.OperationalError as error:
                db.rollback()
                if "locked" not in str(error) or attempt == 9:
                    raise
                time.sleep(5)
        time.sleep(LetOthersIn.GAP_S)
    return saved


def embed(limit: float, database: str = DATABASE, price: float = CARD_AN_HOUR, *, remote=None, encode_here=None,
          say=lambda line: print(line, file=sys.stderr, flush=True)) -> dict:
    """Make every missing vector on the person's Modal account, for at most ``limit`` dollars.

    ``remote`` answers send(texts, window) and answer(call), and is Modal unless given.
    """
    from flex.compile.embed import RUN_KEY, RUN_QUIET_S, _resolve_ingest_target, ensure_initial_vector_contract
    from flex.compile.windows import ensure_window_table, in_parts
    from flex.core import get_meta, set_meta
    from flex.limits import cell_window_tokens

    path = _path_of(database)
    if path is None:
        raise Stop(f"There is no database named {database} yet.")
    with closing(sqlite3.connect(path, timeout=60, isolation_level=None)) as db, _read(path) as reader:
        if time.time() - float(get_meta(db, RUN_KEY) or 0) < RUN_QUIET_S:
            raise Stop("A run is already going. If it was cut off, this can be started again in ten minutes.")
        texts, chars = _waiting(db)
        result = {"embedded": 0, "left": texts, "dollars_about": 0.0, "stopped_by_limit": False, "failed": 0}
        if not texts:
            return result
        if ensure_initial_vector_contract(db) != "nomic-v1.5-fp32":
            raise Stop("This database uses another embedding model, which this command does not make.")
        ensure_window_table(db)
        window = cell_window_tokens(db)
        encode_here = encode_here or _resolve_ingest_target(db)[0]
        seconds = landed = landed_chars = 0         # all that was spent; that of batches that came back
        say(f"{texts:,} messages, {chars / 1e6:,.0f} million characters, "
            f"about ${_dollars(chars / CHARS_A_SECOND, price):.2f}; it stops before ${limit:.2f}.")
        flying = collections.deque()

        def needs(size):
            """Dollars for so many characters, at the pace seen so far and with a tenth to spare."""
            pace = min(CHARS_A_SECOND, landed_chars / landed) if landed else CHARS_A_SECOND
            return _dollars(size / pace * 1.1, price)

        def size(batch):
            return sum(len(row[2]) for row in batch)

        def under_way():
            return sum(size(batch) for batch, *_ in flying)

        def land():
            nonlocal seconds, landed, landed_chars
            batch, call, sent = flying.popleft()
            for left in reversed(range(TRIES)):
                try:
                    answer = remote.answer(call)
                    break
                except Exception as error:
                    # A card may have been busy, and billed, all the time that was waited.
                    seconds += max(time.time() - sent, size(batch) / CHARS_A_SECOND)
                    over = _dollars(seconds, price) + needs(size(batch) + under_way()) > limit
                    if not left or over:
                        say(f"a batch of {len(batch):,} was not made: {type(error).__name__}: {str(error)[:200]}")
                        result["failed"] += len(batch)
                        return
                    call, sent = remote.send([row[2] for row in batch], window), time.time()
            seconds, landed = seconds + answer["seconds"], landed + answer["seconds"]
            landed_chars += size(batch)
            result["embedded"] += _save(db, batch, answer)
            set_meta(db, RUN_KEY, str(time.time()))
            say(f"{result['embedded']:,} of {texts:,} messages, about ${_dollars(seconds, price):.2f} so far")

        with _marked(db), remote or _Modal() as remote:
            try:
                if needs(2 * FIRST_CHARS) > limit:          # the check and the first batch
                    raise Stop(f"The limit of ${limit:.2f} is too low to begin.")
                set_meta(db, RUN_KEY, str(time.time()))
                seconds += _check(reader, remote, encode_here, window)
                if in_parts(db):
                    remote = _InParts(remote)
                going = True
                while going:
                    before = result["embedded"]
                    for batch in _batches(reader, BATCH_CHARS if landed else FIRST_CHARS):      # again for what was loaded meanwhile
                        if _dollars(seconds, price) + needs(size(batch) + under_way()) > limit:
                            # What is under way may turn out cheaper than was reckoned.
                            while flying:
                                land()
                            if _dollars(seconds, price) + needs(size(batch)) > limit:
                                result["stopped_by_limit"] = True
                                break
                        flying.append((batch, remote.send([row[2] for row in batch], window), time.time()))
                        if len(flying) >= (IN_FLIGHT if landed else 1):     # the first alone: it shows the pace
                            land()
                        if result["failed"] and not result["embedded"]:
                            raise Stop("Nothing comes back from Modal, so it was stopped.")
                    while flying:
                        land()
                    going = result["embedded"] > before and not result["stopped_by_limit"] and not result["failed"]
            finally:
                set_meta(db, RUN_KEY, "0")
        result.update(left=_waiting(db)[0], dollars_about=round(_dollars(seconds, price), 2))
        return result


@contextmanager
def _marked(db):
    """The worker leaves the history to a run from before it has started until it has ended."""
    from flex.compile.embed import RUN_KEY
    from flex.core import set_meta
    set_meta(db, RUN_KEY, str(time.time()))
    try:
        yield
    finally:
        set_meta(db, RUN_KEY, "0")


class _InParts:
    """Sends each text as its parts, and joins what comes back (flex/compile/windows.py)."""

    def __init__(self, remote):
        self.remote = remote

    def send(self, texts, window):
        from flex.compile.windows import parts_of
        cut = [parts_of(text) for text in texts]
        return cut, self.remote.send([part for parts in cut for part in parts], window)

    def answer(self, call):
        from flex.compile.windows import join_parts
        cut, call = call
        answer = self.remote.answer(call)
        each = [answer["windows"].get(i, [v]) for i, v in enumerate(answer["vectors"])]
        vectors, windows = join_parts(cut, list(answer["vectors"]), each)
        return {**answer, "vectors": vectors, "windows": {i: w for i, w in enumerate(windows) if len(w) > 1}}


class _Modal:
    """The person's own Modal account: its volume holds the model, its cards run it."""

    def __enter__(self):
        try:
            import modal

            from flex import first_history_modal as there
        except ImportError:
            raise Stop("The program for Modal is not installed. Run the installer again with --modal (Windows: -Modal)") from None
        self.there, self.app = there, there.app.run()
        try:
            self.app.__enter__()
        except modal.exception.AuthError:
            raise Stop("Modal does not know this computer yet: run `modal setup` and sign in.") from None
        there.fetch_model.remote()
        return self

    def __exit__(self, *error):
        return self.app.__exit__(*error)

    def send(self, texts, window):
        return self.there.encode.spawn(texts, window)

    def answer(self, call):
        try:
            return call.get(timeout=300)        # a batch takes about half a minute
        except Exception:
            try:
                call.cancel()
            except Exception:
                pass
            raise


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flex.first_history")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("find")
    commands.add_parser("keep").add_argument("--yes", action="store_true")
    for name in ("report", "embed"):
        commands.add_parser(name).add_argument("--database", default=DATABASE)
    command = commands.choices["embed"]
    command.add_argument("--limit", type=float, help="the most it may cost, in dollars")
    command.add_argument("--price", type=float, default=CARD_AN_HOUR, help="dollars an hour for an A10G at Modal")
    command.add_argument("--yes", action="store_true", help="the person agreed to the price and to sending the text")
    args = parser.parse_args(argv)
    try:
        if args.command == "find":
            result = find()
        elif args.command == "keep":
            result = keep(args.yes)
        elif args.command == "report":
            result = report(args.database)
        elif not args.yes:
            result = plan(args.database, args.price)
        elif not args.limit or args.limit <= 0:
            raise Stop("Say the most it may cost: --limit 5")
        else:
            result = embed(args.limit, args.database, args.price)
    except Stop as stop:
        print(json.dumps({"error": str(stop)}))
        return 1
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    from flex.first_history import main as _main      # one module, whichever way it is started
    raise SystemExit(_main())
