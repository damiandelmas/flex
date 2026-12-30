"""Narrow a vec_ops() call to a few rows with Qdrant, and prove that the answer is among them.

    rows = narrow(call)      rowids of _raw_chunks that hold the k best rows, or Unavailable

Qdrant holds the vectors (flexsql/qdrant/copy_vectors.py); it is asked for the nearest rows, exactly, and never for
an answer. The statement that ran before runs still, over the rows returned here in place of the whole scope: it
scores them from the database's own vectors, takes a long message by its best window, applies every token and leaves
hidden sessions out. So a wrong answer can only come from a row left out here, and this module leaves one out only
when it is shown that its score cannot reach the k-th.

How that is shown. Qdrant returns the best K of the rows it was asked about, so every row not returned scores at most
what the last one did. A returned row counts toward the k when the database agrees that it is visible, unchanged since
it was copied and in the scope. When the k-th of those is above what an unseen row could reach, the search is complete;
otherwise more are asked for. What an unseen row could reach is

    plain, centroid:, from:/to:, suppress:    the last returned score: these are one vector
    decay:                                    by slices of time, in each the last score times the slice's largest weight
    decay: with suppress:                     as above, plus what the weight can differ within the slice
    long messages under suppress: or from:    none is unseen: all of them are scored, each term by its own best window

Rows changed since the copy are always returned, to be read from the database. A point is named by its row's number, so
each row weighed for the answer must still have the time its point holds, or be in the change log; when one does not, the copy is
of other rows and nothing is answered. Anything else, Qdrant or the embedding service down, slow or behind, a scope that
cannot be run ahead, is Unavailable: the search fails and says why. A question that has to be asked differently is Misasked.

Standard library only: the flexSQL launcher loads this file by path with a plain Python.
"""

from __future__ import annotations

import base64
import http.client
import json
import math
import os
import re
import sqlite3
import sys
import time
from array import array

WIDTH = 256
FORMAT = "2"           # of the points, as copy_vectors.py writes them; part of a copy's name, so a new one is made beside the old
MARGIN = 1e-5          # more than float32 arithmetic can differ between Qdrant and sqlite-vec
SPARE = 20             # asked for beyond k, for rows that turn out hidden or changed
MOST = 20000           # rows one question to Qdrant may return
MOST_LONG = 1000000    # long messages scored whole, every one of them, where a search has more than one term
MOST_ROWS = 20000      # rows handed on to be scored
MOST_CHANGED = 20000   # rows changed since the copy, all of them scored
MOST_UNCOPIED = 200000 # rows scored from the database itself while it has no copy at all
MOST_LISTED = 1000000  # rows of a scope sent as a list
MOST_BODY = 32 << 20   # bytes of listed rows in one request; Qdrant takes 64 MB


class Unavailable(Exception):
    """Qdrant, or what it needs, cannot answer; the text says why."""


class Misasked(Exception):
    """The question has to be put differently; the text says how."""


# -- a scope as a filter ---------------------------------------------------------

_SCOPE = re.compile(r"\s*SELECT\s+id\s+FROM\s+(transcript|tool_uses|files|chunks)(?:\s+WHERE\s+(.*?))?\s*;?\s*", re.I | re.S)
_TIME = r"(\d+(?:\.\d+)?|unixepoch\(\s*'[^'()]*'(?:\s*,\s*'[^'()]*')*\s*\))"
_CONDITIONS = (
    ("session", re.compile(r"session_id\s*=\s*'([^']+)'", re.I)),
    ("time", re.compile(r"timestamp\s*(>=|>|<=|<)\s*" + _TIME, re.I)),
    ("type", re.compile(r"type\s*=\s*'(user|assistant)'", re.I)),
    ("content", re.compile(r"content_type\s*=\s*'(text|tool_use|thinking)'", re.I)),
)
_KINDS = {"transcript": {"user_prompt", "assistant", "thinking", "tool_call"}, "tool_uses": {"tool_call"}, "files": {"file"},
          "chunks": None}                            # every row there is, of any kind
_TYPES = {"user": {"user_prompt"}, "assistant": {"assistant", "thinking", "tool_call"}}
_CONTENT = {"text": {"user_prompt", "assistant"}, "tool_use": {"tool_call"}, "thinking": {"thinking"}}


def as_filter(scope: str, source: sqlite3.Connection) -> dict | None:
    """The Qdrant filter for a scope that only names a view, a session, times and kinds; None for any other.

    It may let through a row the view leaves out, which the database then refuses, and must never leave one out."""
    whole = _SCOPE.fullmatch(scope)
    if not whole:
        return None
    view, rest = whole.group(1).lower(), whole.group(2)
    kinds, must, times = _KINDS[view], [], {}
    for part in re.split(r"\s+AND\s+", rest, flags=re.I) if rest else []:
        for name, pattern in _CONDITIONS:
            found = pattern.fullmatch(part.strip())
            if not found:
                continue
            if name == "session":
                must.append({"key": "session", "match": {"value": found.group(1)}})
            elif name == "time":
                at = source.execute("SELECT " + found.group(2)).fetchone()[0]
                if at is None:
                    return None
                key = {">=": "gte", ">": "gt", "<=": "lte", "<": "lt"}[found.group(1)]
                if key in times:
                    return None
                times[key] = float(at)
            elif view != "transcript":
                return None
            else:
                kinds = kinds & (_TYPES if name == "type" else _CONTENT)[found.group(1).lower()]
            break
        else:
            return None
    if times:
        must.append({"key": "ts", "range": times})
    if kinds is not None:
        # An empty set of kinds matches nothing, as the view would.
        must.append({"key": "kind", "match": {"any": sorted(kinds) or ["none"]}})
    return {"must": must}


# -- vectors -----------------------------------------------------------------------

def unit(v) -> array:
    size = sum(x * x for x in v) ** 0.5
    if not size:
        raise Unavailable("a vector of length nothing")
    return array("f", (x / size for x in v))


def mix(*parts) -> array:
    """The sum of (weight, vector)."""
    out = [0.0] * WIDTH
    for weight, v in parts:
        out = [a + weight * b for a, b in zip(out, v)]
    return array("f", out)


def prefix(blob: bytes) -> array:
    v = array("f")
    v.frombytes(blob[:4 * WIDTH])
    return unit(v)


# -- the call ------------------------------------------------------------------------

def unread(source: sqlite3.Connection, scope: str | None) -> int | None:
    """How many rows of a scope, or of the whole database, have no vector yet, so that a search by meaning cannot find
    them; None if not known in a second."""
    until = time.monotonic() + 1
    source.set_progress_handler(lambda: time.monotonic() > until, 10000)
    try:
        # The rows without a vector first: mostly there are none, and then the scope is never read.
        return source.execute("WITH u AS MATERIALIZED (SELECT id FROM _raw_chunks WHERE embedding IS NULL AND content IS NOT NULL) "
                              "SELECT count(*) FROM u" + (f" WHERE EXISTS (SELECT 1 FROM ({scope}) AS s WHERE s.id = u.id)" if scope else "")).fetchone()[0]
    except sqlite3.Error:
        return None
    finally:
        source.set_progress_handler(None, 0)


class Embedding:
    """The vectors of one statement's texts, under one deadline."""

    def __init__(self, model: str | None, seconds: float, embedder: tuple | None, embed_here=None):
        """embedder is the embedding service, or None for a database whose questions are embedded here."""
        self.model, self.until, self.embedder, self.embed_here = model, time.monotonic() + seconds, embedder, embed_here
        self.vectors: dict[tuple[str, str], array] = {}

    def post(self, where: tuple, path: str, body: dict, most: float = math.inf) -> dict:
        left = min(most, self.until - time.monotonic())
        if left <= 0:
            raise Unavailable("the deadline has passed")
        link = http.client.HTTPConnection(*where, timeout=left)
        try:
            link.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
            reply = link.getresponse()
            data = reply.read()
            if reply.status != 200:
                raise Unavailable(f"{path} answered {reply.status}: {data[:200]!r}")
            return json.loads(data)
        except (OSError, http.client.HTTPException, ValueError) as error:
            raise Unavailable(f"{path}: {error or type(error).__name__}") from error
        finally:
            link.close()

    def embed(self, text: str, mode: str = "query") -> array:
        """The unit vector of a text; kept, so that the statement scores with the very vector that was searched.

        A question is embedded where the database's setting says. A document's text always is embedded here: the
        service has another build of the document model, whose vectors differ in the fourth digit."""
        if (mode, text) not in self.vectors:
            v = array("f")
            if mode == "query" and self.embedder:
                reply = self.post(self.embedder, "/internal/embed", {"model": self.model, "mode": mode, "dim": WIDTH, "texts": [text]})
                try:
                    v.frombytes(base64.b64decode(reply["data"]))
                except (KeyError, TypeError, ValueError) as error:
                    raise Unavailable(f"the embedding service gave an answer of another form: {error!r}") from error
            else:
                here = self.embed_here(text, mode) if self.embed_here else None
                if here is None:
                    raise Unavailable("the embedding model could not be run here")
                v.frombytes(here)
            if len(v) != WIDTH:
                raise Unavailable("a text's vector has another width")
            self.vectors[(mode, text)] = unit(v)
        return self.vectors[(mode, text)]

    def written(self, text: str, _width: int, prefix: str) -> str:
        """A text's vector as SQL; prefix is the model's own, search_query: or search_document:."""
        mode = "query" if "query" in prefix else "document"
        return f"vec_normalize(vec_f32(X'{self.embed(text, mode).tobytes().hex()}'))"


class Narrow(Embedding):
    """One statement's conversation with the services, under one deadline."""

    def __init__(self, database: str, name: str, state_path: str, seconds: float, *, qdrant: tuple = ("127.0.0.1", 7341),
                 embedder: tuple = ("127.0.0.1", 7134), run_scope=None, embed_here=None, most_scored: int | None = 50_000):
        super().__init__(None, seconds, embedder, embed_here)
        self.name, self.qdrant, self.run_scope, self.most_scored = name, qdrant, run_scope, most_scored
        self.asked = 0
        self.hides: bool | None = None
        self.unseen = 0  # rows neither in the copy nor among those read from the database
        noted: dict = {}
        try:
            if os.path.exists(state_path):
                state = sqlite3.connect(f"file:{state_path}?mode=ro", uri=True, timeout=0.2)
                try:
                    noted = dict(state.execute("SELECT key, value FROM state"))
                finally:
                    state.close()
            self.source = sqlite3.connect(f"file:{database}?mode=ro", uri=True, timeout=0.5)
            keys = dict(self.source.execute("SELECT key, value FROM _meta WHERE key IN ('vec:model', 'vec:serve_dim')"))
            generation = int(noted.get("generation", -1))
            # No copy yet, or one being made: rows are read from the database until it is there.
            self.ready = generation >= 0
            start = self.source.execute("SELECT generation FROM _vector_generations WHERE relation = '_raw_chunks#changes'").fetchone() if self.ready else None
        except (sqlite3.Error, ValueError) as error:
            raise Unavailable(f"its copy of this database cannot be read ({error})") from error
        self.model = keys.get("vec:model")
        self.same, self.times = set(), {}
        if not self.ready:
            # Before its first vectors a database names no model yet. They will be the default one's.
            self.model = self.model or "nomic-v1.5-fp32"
            self.answers()
            self.generation = -1
            self.changed = self.newest("SELECT rowid FROM _raw_chunks WHERE embedding IS NOT NULL ORDER BY rowid DESC", (), MOST_UNCOPIED)
            return
        if noted.get("source") != str(database) or noted.get("contract") != f"{FORMAT}/{self.model}/{keys.get('vec:serve_dim')}":
            raise Unavailable("the copy is of another database or model")
        if start is None or int(start[0]) > generation + 1:
            raise Unavailable("the change log does not reach back to the copy")
        self.generation = generation
        self.changed = self.changes()

    def answers(self) -> None:
        """Raises unless Qdrant is there: with no copy to ask about yet, nothing else would show that it is not."""
        link = http.client.HTTPConnection(*self.qdrant, timeout=max(0.1, min(5.0, self.until - time.monotonic())))
        try:
            link.request("GET", "/")
            link.getresponse().read()
        except (OSError, http.client.HTTPException) as error:
            raise Unavailable(f"it is not running: {error or type(error).__name__}") from error
        finally:
            link.close()

    def newest(self, sql: str, values: tuple, most: int) -> set[int]:
        """The first rows, at most `most`, that a newest-first read returns; the rest are counted as unseen."""
        rows = [r[0] for r in self.source.execute(f"{sql} LIMIT ?", (*values, most + 1))]
        if len(rows) > most:
            total = self.source.execute(f"SELECT count(*) FROM ({sql})", values).fetchone()[0]
            rows = rows[:most]
            self.unseen = total - len(set(rows))
        return set(rows)

    def among_checked(self, check: str) -> None:
        """Where the copy cannot answer for every row: of the rows that meet check, a condition on c, take those it
        does not answer for, however old, in place of the newest of the whole database."""
        sql = f"SELECT c.rowid FROM _raw_chunks AS c WHERE c.embedding IS NOT NULL AND ({check})"
        if self.ready:
            sql += (" AND c.rowid IN (SELECT rid FROM _vector_changes WHERE relation = '_raw_chunks' "
                    f"AND generation > {int(self.generation)})")
        before = self.unseen
        try:
            self.unseen = 0
            self.changed = self.newest(sql + " ORDER BY c.rowid DESC", (), MOST_CHANGED if self.ready else MOST_UNCOPIED)
        except sqlite3.Error:  # the condition reads what only the statement has: keep the newest rows, and say so
            self.unseen = before

    def missed(self, rows: int) -> None:
        """Says that a search could not see some rows. Said here, so that no caller of a search can leave it unsaid."""
        if rows:
            print(f"flexSQL: {rows:,} rows are not yet copied into Qdrant and were not searched; keyword() finds them.",
                  file=sys.stderr)

    def among(self, scope: str) -> set[int] | None:
        """Of a scope's rows, those the copy does not answer for: all of them with no copy, else those changed since.
        None where the scope cannot be read ahead of the statement."""
        began = time.monotonic()
        listed = self.run_scope(scope) if self.run_scope else None
        self.until += time.monotonic() - began
        if listed is None or len(listed) > MOST_LISTED:
            return None
        if not self.ready:
            return set(listed)
        changed = {r[0] for r in self.source.execute(
            "SELECT rid FROM _vector_changes WHERE relation = '_raw_chunks' AND generation > ?", (self.generation,))}
        return changed & set(listed)

    def changes(self) -> set[int]:
        """The rows changed since the copy, the newest of them where there are very many."""
        return self.newest("SELECT rid FROM _vector_changes WHERE relation = '_raw_chunks' AND generation > ? ORDER BY generation DESC",
                           (self.generation,), MOST_CHANGED)

    def compare(self, rows: list[int]) -> None:
        """Each of these points is still the row it was copied from, or a row the change log names. Asked of the rows that are
        weighed for the answer: a row's time lies behind its text, and reading it for all that Qdrant returned takes seconds."""
        points = {r: self.times[r] for r in rows if r in self.times}
        fresh = [r for r in points if r not in self.same and r not in self.changed]
        for i in range(0, len(fresh), 500):
            part = fresh[i:i + 500]
            times = dict(self.source.execute(f"SELECT rowid, timestamp FROM _raw_chunks WHERE rowid IN ({','.join('?' * len(part))})", part))
            other = [r for r in part if r not in times or points[r] != (int(t) if isinstance(t := times[r], (int, float)) and t > 0 else 0)]
            if other:  # changed while this was asked, or copied from another row
                self.changed |= self.changes()
                if self.unseen:  # not all changes are listed, so a stale point is no fault: score its row from the database
                    self.changed |= set(other)
                elif any(r not in self.changed for r in other):
                    raise Unavailable("its copy does not match the database's rows; make it again (flexsql/qdrant/copy_vectors.py)")
            self.same.update(part)

    def ask(self, questions: list[dict]) -> list[list[tuple[int, float, int]]]:
        """(row, score, timestamp) best first, for each question."""
        self.asked += len(questions)
        if not self.ready:
            return [[] for _ in questions]
        # A decayed search asks once for each slice of time and each repeats the rows of the scope, so the questions
        # go in as many requests as keep each one small enough to be taken.
        groups, size = [[]], 0
        for q in questions:
            listed = 9 * sum(len(f.get("has_id", ())) for f in q.get("filter", {}).get("must", ()))
            if groups[-1] and size + listed > MOST_BODY:
                groups, size = [*groups, []], 0
            groups[-1].append({"params": {"exact": True}, "with_payload": ["ts"], **q})
            size += listed
        replies = [r for group in groups
                   for r in self.post(self.qdrant, f"/collections/{self.name}/points/query/batch", {"searches": group}).get("result") or []]
        if len(replies) != len(questions):
            raise Unavailable("an answer of another form: not one reply for each question")
        try:
            found = [[(p["id"], p["score"], p["payload"].get("ts", 0)) for p in r["points"]] for r in replies]
        except (KeyError, TypeError, AttributeError) as error:
            raise Unavailable(f"an answer of another form: {error!r}") from error
        self.times.update({r: ts for rows in found for r, _, ts in rows})
        return found

    # -- what counts -----------------------------------------------------------------

    def visible(self) -> str:
        """A condition that c, a row of _raw_chunks, is in no hidden source; '' in a database that hides nothing, as most do."""
        if self.hides is None:
            try:
                self.hides = self.source.execute("SELECT 1 FROM _coding_agent_source_visibility, (SELECT 1 FROM _edges_source LIMIT 1) WHERE visible = 0 LIMIT 1").fetchone() is not None
            except sqlite3.OperationalError as error:
                if "no such table" not in str(error):
                    raise
                self.hides = False
        return ("AND NOT EXISTS (SELECT 1 FROM _edges_source AS es WHERE es.chunk_id = c.id AND NOT EXISTS ("
                "SELECT 1 FROM _coding_agent_source_visibility AS v WHERE v.source_id = es.source_id AND v.visible = 1))") if self.hides else ""

    def counted(self, rows: list[int], scope: str | None) -> set[int]:
        """Those of rows that the statement will keep: unchanged since the copy, visible and in the scope."""
        self.compare(rows)
        rows = [r for r in rows if r not in self.changed]
        inside = f"AND EXISTS (SELECT 1 FROM ({scope}) AS s WHERE s.id = c.id)" if scope else ""
        out: set[int] = set()
        for i in range(0, len(rows), 500):
            part = rows[i:i + 500]
            out |= {r[0] for r in self.source.execute(
                f"SELECT c.rowid FROM _raw_chunks AS c WHERE c.rowid IN ({','.join('?' * len(part))}) {inside} {self.visible()}", part)}
        return out

    def centroid(self, ids: list[str]) -> array:
        marks = ",".join("?" * len(ids))
        found = {i: b for i, b, r in self.source.execute(f"SELECT id, embedding, rowid FROM _raw_chunks WHERE id IN ({marks}) AND embedding IS NOT NULL", ids)}
        rows = dict(self.source.execute(f"SELECT id, rowid FROM _raw_chunks WHERE id IN ({marks})", ids))
        kept = self.counted_visible([rows[i] for i in found])
        vectors = [prefix(b) for i, b in found.items() if rows[i] in kept]
        if not vectors:
            raise Misasked("no row that centroid: names is here with a vector")
        return unit(mix(*((1.0, v) for v in vectors)))

    def counted_visible(self, rows: list[int]) -> set[int]:
        changed, self.changed = self.changed, set()
        try:
            return self.counted(rows, None)
        finally:
            self.changed = changed

    # -- one score of the algebra ---------------------------------------------------------

    def weighed(self, terms: list[tuple[float, array]], steps: list[tuple], k: int, must: list[dict], check: str | None) -> list[int]:
        """Rows that hold the k best of a sum of terms under steps, from the inside out:

            ("decay", days)     times one half every so many days
            ("rows", {row: w})  times w, and times 1 for a row it does not name
            ("least", t)        only scores of t or more

        Every term takes a long message by its best window. check is a condition on c, a row of _raw_chunks."""
        if (not self.ready or self.unseen) and check:
            self.among_checked(check)
        pure = len(terms) == 1 and terms[0][0] > 0
        toward, now = mix(*terms), time.time()
        fade = sum(1 / s[1] for s in steps if s[0] == "decay")
        given = [s[1] for s in steps if s[0] == "rows"]
        drift = MARGIN + 4 / 86400 * fade  # the statement reads its clock a little later than this
        first = next((i for i, s in enumerate(steps) if s[0] != "least"), len(steps))
        last_weight = max((i for i, s in enumerate(steps) if s[0] != "least"), default=-1)
        inner = max((s[1] for s in steps[:first]), default=-math.inf)
        outer = max((s[1] for s in steps[last_weight + 1:]), default=-math.inf) if last_weight >= 0 else -math.inf

        def faded(ts, rate):
            return 1.0 if not rate or ts <= 0 else 0.5 ** (max(0.0, now - ts) / 86400.0 * rate)

        def through(x, r, ts):
            """(the row's score, whether it is sure to stay), or None when it is sure to go."""
            sure = True
            for kind, value in steps:
                if kind == "decay":
                    x *= faded(ts, 1 / value)
                elif kind == "rows":
                    x *= value.get(r, 1.0)
                elif x < value - drift:
                    return None
                elif x < value + drift:
                    sure = False
            return x, sure

        def filtered(*more):
            return {"must": [*must, *more]}

        # Slices in which every row's weight lies between two bounds: by time, and the rows a weight names apart.
        slices = [(1.0, 1.0, ())]
        if fade:
            weights = [1.0]
            while weights[-1] > 0.01:
                weights.append(weights[-1] * 0.8)
            when = [now - 86400.0 / fade * math.log2(1 / w) for w in weights]
            slices = [(weights[i], weights[i + 1] * 0.9999, ({"key": "ts", "range": {"gt": when[i + 1], **({"lte": when[i]} if i else {})}},)) for i in range(len(weights) - 1)]
            slices += [(weights[-1], 0.0, ({"key": "ts", "range": {"gt": 0, "lte": when[-1]}},)), (1.0, 1.0, ({"key": "ts", "range": {"lte": 0}},))]
        named = set().union(*given)
        if len(named) > MOST_LISTED // 4:
            raise Unavailable(f"a weight names {len(named)} rows")
        if named:
            stamps, listed = {}, sorted(named)
            if fade:
                for i in range(0, len(listed), 5000):
                    stamps.update(self.source.execute(f"SELECT rowid, timestamp FROM _raw_chunks WHERE rowid IN ({','.join(map(str, listed[i:i + 5000]))})"))
            bins: dict[int, list] = {}
            for r in listed:
                w = math.prod(g.get(r, 1.0) for g in given) * faded(stamps.get(r) or 0, fade)
                bins.setdefault(-200 if w < 1e-9 else round(math.log(w) / 0.2), []).append((w, r))
            for part in bins.values():
                slices.append((max(w for w, _ in part) * 1.0001, min(w for w, _ in part) * 0.999, ({"has_id": [r for _, r in part]},)))

        low: dict[int, float] = {}
        high: dict[int, float] = {}

        def note(r, x, ts):
            got = through(x, r, ts)
            if got is not None:
                high[r] = got[0]
                if got[1]:
                    low[r] = got[0]

        short = () if pure else ({"key": "win", "match": {"value": False}},)
        if not pure:  # a long message takes another window for each term: all of them are scored
            parts = [{r: (s, ts) for r, s, ts in reply} for reply in self.ask(
                [{"query": [list(v)], "filter": filtered({"key": "win", "match": {"value": True}}), "limit": MOST_LONG} for _, v in terms])]
            if any(len(p) >= MOST_LONG or p.keys() != parts[0].keys() for p in parts):
                raise Unavailable("the long messages were not all returned")
            for r, (_, ts) in parts[0].items():
                note(r, sum(c * p[r][0] for (c, _), p in zip(terms, parts)), ts)

        limits, unseen = [min((3 * k if check else k) + SPARE, MOST)] * len(slices), [None] * len(slices)
        ask, counted, tested = list(range(len(slices))), set(), set()
        while True:
            replies = self.ask([{"query": [list(toward)], "filter": filtered(*short, *slices[i][2]), "limit": min(limits[i], MOST)} for i in ask])
            for i, reply in zip(ask, replies):
                heavy, light, _ = slices[i]
                for r, s, ts in reply:
                    note(r, s, ts)
                last = reply[-1][1] if reply else 0.0
                reached = max(last * heavy, last * light)
                unseen[i] = None if len(reply) < limits[i] or last + drift < inner or reached + drift < outer else reached
            order, kth, have = sorted(low, key=lambda r: -low[r]), None, 0
            for start in range(0, len(order), 500):
                part = order[start:start + 500]
                fresh = [r for r in part if r not in tested]
                counted |= self.holding(fresh, check)
                tested.update(fresh)
                for r in part:
                    have += r in counted
                    if have == k:
                        kth = low[r]
                        break
                if kth is not None:
                    break
            ask = [i for i, top in enumerate(unseen) if top is not None and (kth is None or top + drift >= kth)]
            if not ask:
                found = [r for r in high if (kth is None or high[r] + drift >= kth) and (r not in tested or r in counted)]
                if len(found) > MOST_ROWS:
                    raise Unavailable(f"{len(found)} rows could be in the answer")
                self.missed(self.unseen)
                return sorted({*found, *self.changed})
            for i in ask:
                if limits[i] >= MOST:
                    raise Unavailable("the last row returned could still be in the answer")
                limits[i] = min(limits[i] * 4, MOST)

    def holding(self, rows: list[int], check: str | None) -> set[int]:
        """Those of rows unchanged since the copy, visible, and meeting check."""
        self.compare(rows)
        rows = [r for r in rows if r not in self.changed]
        if not rows:
            return set()
        return {r[0] for r in self.source.execute(
            f"SELECT c.rowid FROM _raw_chunks AS c WHERE c.rowid IN ({','.join(map(str, rows))}) "
            + self.visible()
            + (f" AND {check}" if check else ""))}

    # -- one vec_ops() call -------------------------------------------------------------

    def whole(self, scope: str | None) -> list[int]:
        """Every row of a scope, for a search that gives no number: the statement scores them all."""
        if not scope:
            raise Misasked("a search of the whole history needs the number of rows to return: add pool:10")
        began = time.monotonic()
        listed = self.run_scope(scope) if self.run_scope else None
        self.until += time.monotonic() - began
        if listed is None:
            raise Misasked("the pre-filter is run before the statement, so it can read the database and nothing the statement makes, such as a temporary table")
        if self.most_scored and len(listed) > self.most_scored:
            raise Misasked(f"the scope holds {len(listed):,} rows, and at most {self.most_scored:,} are scored one by one "
                           "(FLEX_SCOPE_MAX_SCORED): add pool:10 for the ten best, or narrow the scope")
        return listed

    def rows(self, t: dict, scope: str | None, half_life: float) -> tuple[list[int], str | None]:
        """(rows that hold the pool best, the scope still to be tested on them) for parsed tokens t."""
        k = t["pool"]
        if not k or k < 1:
            return self.whole(scope), None
        if t["diverse"]:
            k *= 3  # it chooses its rows from three times as many
        chosen, check, changed = None, None, sorted(self.changed)
        if scope:
            chosen = as_filter(scope, self.source)
            if chosen is not None:
                check = scope
            else:
                began = time.monotonic()
                listed = self.run_scope(scope) if self.run_scope else None
                self.until += time.monotonic() - began  # the scope's own cost, paid by either path
                if listed is None or len(listed) > MOST_LISTED:
                    raise Misasked("the pre-filter is run before the statement, so it can read the database and nothing the statement makes, such as a temporary table")
                inside = set(listed)
                chosen, changed = {"must": [{"has_id": sorted(inside)}]}, sorted(self.changed & inside)

        unseen = self.unseen
        if scope and (unseen or not self.ready):
            # A scope is scored whole where the copy cannot answer for it, however old its rows are.
            own = self.among(scope)
            if own is not None:
                changed, unseen = sorted(own), 0
        if not self.ready:
            self.missed(unseen)
            return sorted(changed), check

        near = self.embed(t["similar"]) if t["similar"] is not None else None
        if t["centroid"]:
            c = self.centroid(t["centroid"])
            near = unit(mix((1.0, near), (1.0, c))) if near is not None else c
        way = None
        if t["from"] is not None and t["to"] is not None:
            way = unit(mix((1.0, self.embed(t["to"], "document")), (-1.0, self.embed(t["from"], "document"))))
        away = [(0.5, self.embed(text)) for text in t["suppress"]]
        if near is None and way is None:
            raise Misasked("there is nothing to search for: say similar:, centroid:, or from: with to:")
        days = None
        if t["decay"]:
            days = t["decay_days"] if t["decay_days"] and t["decay_days"] > 0 else (None if t["decay_days"] == 0 else half_life)
        # Every term takes a long message by its own best window; near and way count half and half when both are there.
        share = 0.5 if way is not None else 1.0
        found = self.best(k, near, way, away, share, days, chosen, check)
        if len(found) > MOST_ROWS:
            raise Unavailable(f"{len(found)} rows could be in the answer")
        self.missed(unseen)
        return sorted(set(found) | set(changed)), check

    def best(self, k, near, way, away, share, days, chosen, check) -> list[int]:
        pure = way is None and not away       # one vector for every row, a long one by its best window
        toward = mix(*([(share, near)] if near is not None else []), *([(share, way)] if way is not None else []))
        minus = mix(*away) if away else None
        reach = sum(x * x for x in toward) ** 0.5
        now = time.time()

        def filtered(*more, win=None):
            must = [*(chosen or {}).get("must", []), *more]
            if win is not None:
                must.append({"key": "win", "match": {"value": win}})
            return {"must": must}

        def weight(ts):
            return 1.0 if not days or ts <= 0 else 0.5 ** (max(0.0, now - ts) / 86400.0 / days)

        # Slices of time: (heaviest weight, lightest, filter). One slice of weight 1 when nothing decays.
        slices = [(1.0, 1.0, ())]
        if days:
            weights = [1.0]
            while weights[-1] > (0.03 if minus is not None else 0.01):
                weights.append(weights[-1] - 0.03 if minus is not None else weights[-1] * 0.8)
            weights = [w for w in weights if w > 0]
            when = [now - 86400.0 * days * math.log2(1 / w) for w in weights]
            slices = [(weights[i], weights[i + 1], ({"key": "ts", "range": {"gt": when[i + 1], **({"lte": when[i]} if i else {})}},))
                      for i in range(len(weights) - 1)]
            slices.append((weights[-1], 0.0, ({"key": "ts", "range": {"gt": 0, "lte": when[-1]}},)))
            slices.append((1.0, 1.0, ({"key": "ts", "range": {"lte": 0}},)))

        low: dict[int, float] = {}    # what each returned row scores at least
        high: dict[int, float] = {}   # and at most
        if not pure:
            # Each text of suppress: is asked by itself: the window nearest one is not the window nearest another.
            wanted = [v for v in (near, way) if v is not None]
            parts = [{r: (s, ts) for r, s, ts in reply} for reply in self.ask(
                [{"query": [list(v)], "filter": filtered(win=True), "limit": MOST_LONG} for v in (*wanted, *(v for _, v in away))])]
            if any(len(p) >= MOST_LONG or p.keys() != parts[0].keys() for p in parts):
                raise Unavailable("the long messages were not all returned")
            for r, (_, ts) in parts[0].items():
                s = [p[r][0] for p in parts]
                low[r] = high[r] = weight(ts) * share * sum(s[:len(wanted)]) - sum(c * x for (c, _), x in zip(away, s[len(wanted):]))

        limits, unseen = [k + SPARE] * len(slices), [None] * len(slices)
        ask = list(range(len(slices)))
        counted: set[int] = set()
        while True:
            questions = []
            for i in ask:
                heavy, light, span = slices[i]
                vector = toward if minus is None else mix(((heavy + light) / 2, toward), (-1.0, minus))
                questions.append({"query": [list(vector)], "filter": filtered(*span, win=None if pure else False), "limit": limits[i]})
            for i, reply in zip(ask, self.ask(questions)):
                heavy, light, _ = slices[i]
                slack = (heavy - light) / 2 * reach
                for r, s, ts in reply:
                    if minus is None:
                        low[r] = high[r] = weight(ts) * s
                    else:  # the slice's middle weight was used; the row's own differs by no more than half the slice
                        low[r], high[r] = s - slack, s + slack
                if len(reply) < limits[i]:
                    unseen[i] = None
                else:
                    last = reply[-1][1]
                    unseen[i] = max(last * heavy, last * light) if minus is None else last + slack
            order = sorted(low, key=lambda r: -low[r])
            kth, have = None, 0
            for start in range(0, len(order), k + SPARE):
                part = order[start:start + k + SPARE]
                counted |= self.counted([r for r in part if r not in counted], check)
                for r in part:
                    if r in counted:
                        have += 1
                        if have == k:
                            kth = low[r]
                            break
                if kth is not None:
                    break
            ask = [i for i, top in enumerate(unseen) if top is not None and (kth is None or top + MARGIN >= kth)]
            if not ask:
                return [r for r in high if kth is None or high[r] + MARGIN >= kth]
            for i in ask:
                if limits[i] >= MOST:
                    raise Unavailable("the last row returned could still be in the answer")
                limits[i] = min(limits[i] * 4, MOST)
