"""Copies a flex database's vectors into Qdrant and keeps them in step, from the change log.

    python copy_vectors.py claude_code            follow the database: catch up, then copy as rows are embedded
    python copy_vectors.py claude_code --once     catch up and stop
    python copy_vectors.py claude_code --load     make the collection again from every row
    python copy_vectors.py claude_code --check N  compare N rows, chosen by chance, with their points (0: every row)

One point is one row of _raw_chunks. Its number is the row number, its vector the first 256 numbers of the
embedding at length one, or one such vector for each window of a long message, which Qdrant scores by the best.
Beside the vector goes only what a search narrows by: ts, kind, session and win (a long message). What else a view leaves out, a hidden
session or an excluded path, the database decides when the rows come back.

A copy's name ends in its format, <database>-2: one of another format is made beside it, and searches move to it with the
code that reads it.

What is copied is written down after Qdrant has confirmed it, in <database>-2.state.db: the generation of the
change log. So a kill at any moment leaves the note behind the points and never ahead, and the rows in between
are copied again. A search reads every row changed since the noted generation from the database itself, and
scores every answer there: nothing here has to be on time for an answer to be right.
"""

from __future__ import annotations

import argparse
import os
import random
import signal
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np
from qdrant_client import QdrantClient, models

HOME = Path(os.environ.get("FLEX_HOME") or Path.home() / ".flex")
WIDTH = 256
BATCH = 500
SEGMENT = 20000  # rows a segment is worth having for
FORMAT = "2"  # of the points, as flex/retrieve/qdrant_search.py reads them
STOP = False


def log(*words) -> None:
    print(time.strftime("%H:%M:%S"), *words, flush=True)


def unit(blob: bytes) -> np.ndarray:
    v = np.frombuffer(blob, np.float32, count=WIDTH)
    return v / np.linalg.norm(v)


class Copy:
    def __init__(self, name: str, port: int, grpc: int, folder: Path, database: str | None = None):
        self.name, self.collection = name, f"{name}-{FORMAT}"
        if database is None:
            with sqlite3.connect(f"file:{HOME / 'registry.db'}?mode=ro", uri=True) as registry:
                database = registry.execute("SELECT path FROM cells WHERE name = ?", (name,)).fetchone()[0]
        self.database = str(database)
        self.source = sqlite3.connect(f"file:{self.database}?mode=ro", uri=True, timeout=60, isolation_level=None)
        self.state_path = folder / f"{self.collection}.state.db"
        self.state = sqlite3.connect(self.state_path, timeout=60)
        self.state.execute("PRAGMA journal_mode=WAL")
        self.state.execute("CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value TEXT)")
        self.state.commit()
        self.client = QdrantClient(host="127.0.0.1", port=port, grpc_port=grpc, prefer_grpc=True, timeout=120)
        self.tables = {r[0] for r in self.source.execute("SELECT name FROM sqlite_schema")}

    # -- what is written down --------------------------------------------------

    def note(self, key: str) -> str | None:
        row = self.state.execute("SELECT value FROM state WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def write(self, **values) -> None:
        with self.state:
            self.state.executemany("INSERT OR REPLACE INTO state VALUES (?, ?)", [(k, str(v)) for k, v in values.items()])

    # -- the source --------------------------------------------------------------

    def one(self, sql: str, *values):
        row = self.source.execute(sql, values).fetchone()
        return row[0] if row else None

    def generation(self) -> int:
        return int(self.one("SELECT generation FROM _vector_generations WHERE relation = '_raw_chunks'") or 0)

    def log_start(self) -> int | None:
        return self.one("SELECT generation FROM _vector_generations WHERE relation = '_raw_chunks#changes'")

    def contract(self) -> str:
        """What the points depend on beside the rows: this format, the model, the width kept."""
        keys = dict(self.source.execute("SELECT key, value FROM _meta WHERE key IN ('vec:model', 'vec:serve_dim')"))
        if keys.get("vec:serve_dim") != str(WIDTH):
            raise SystemExit(f"{self.name} serves {keys.get('vec:serve_dim')} numbers, not {WIDTH}")
        return f"{FORMAT}/{keys.get('vec:model')}/{WIDTH}"

    def points(self, where: str, values=()) -> list[models.PointStruct]:
        """The points of the embedded rows a condition on r chooses. Reads one consistent moment if the caller opened one."""
        # Only a session database says what kind of row each is.
        kinds = {"_types_message", "_types_file_body"} <= self.tables
        rows = self.source.execute(
            f"SELECT r.rowid, r.id, substr(r.embedding, 1, {4 * WIDTH}), r.timestamp, "
            + ("CASE WHEN f.chunk_id IS NOT NULL THEN 'file' ELSE t.type END, " if kinds else "NULL, ")
            + ("(SELECT e.source_id FROM _edges_source e WHERE e.chunk_id = r.id LIMIT 1)" if "_edges_source" in self.tables else "NULL")
            + " FROM _raw_chunks r "
            + ("LEFT JOIN _types_message t ON t.chunk_id = r.id LEFT JOIN _types_file_body f ON f.chunk_id = r.id " if kinds else "")
            + f"WHERE r.embedding IS NOT NULL AND length(r.embedding) >= {4 * WIDTH} AND {where}",
            values).fetchall()
        out = []
        for rid, chunk, blob, ts, kind, session in rows:
            windows = [unit(w[0]) for w in self.source.execute(
                "SELECT embedding FROM _raw_chunk_windows WHERE chunk_id = ? AND length(embedding) >= ? ORDER BY window_index",
                (chunk, 4 * WIDTH))]
            vector = {"": [w.tolist() for w in windows or [unit(blob)]]}
            payload = {"ts": int(ts) if isinstance(ts, (int, float)) and ts > 0 else 0, "win": bool(windows)}
            if kind:
                payload["kind"] = kind
            if session:
                payload["session"] = session
            out.append(models.PointStruct(id=rid, vector=vector, payload=payload))
        return out

    # -- writing -------------------------------------------------------------------

    def segments(self) -> int:
        rows = self.one("SELECT count(*) FROM _raw_chunks") or 0
        return max(2, min(os.cpu_count() or 2, rows // SEGMENT))

    def create(self) -> None:
        if self.client.collection_exists(self.collection):
            self.client.delete_collection(self.collection)
        self.client.create_collection(
            self.collection,
            vectors_config=models.VectorParams(size=WIDTH, distance=models.Distance.DOT, hnsw_config=models.HnswConfigDiff(m=0),
                                               multivector_config=models.MultiVectorConfig(comparator=models.MultiVectorComparator.MAX_SIM)),
            # Every search is exact, so no index is built; segments are still merged as rows are replaced. One search reads its
            # segments side by side, so there is about one for each core; a small copy gains nothing by it.
            optimizers_config=models.OptimizersConfigDiff(indexing_threshold=0, default_segment_number=self.segments()))
        for field, kind in (("ts", "integer"), ("kind", "keyword"), ("session", "keyword"), ("win", "bool")):
            self.client.create_payload_index(self.collection, field, kind, wait=True)

    def upsert(self, points: list) -> None:
        for i in range(0, len(points), BATCH):
            self.client.upsert(self.collection, points[i:i + BATCH], wait=True)

    def load(self) -> None:
        """Every row, in row order. The generation is read first, so what changes meanwhile is copied after."""
        started, contract, generation = time.time(), self.contract(), self.generation()
        self.write(generation=-1, contract="loading", source=self.database)
        self.create()
        last, top, copied = 0, self.one("SELECT max(rowid) FROM _raw_chunks") or 0, 0
        while last < top and not STOP:
            points = self.points("r.rowid > ? AND r.rowid <= ?", (last, last + 5000))
            self.upsert(points)
            last, copied = last + 5000, copied + len(points)
            if last % 100000 == 0:
                log(f"{copied:,} points, row {last:,} of {top:,}, {time.time() - started:.0f} s")
        if STOP:
            return
        self.write(generation=generation, contract=contract, loaded_at=int(time.time()))
        log(f"loaded {copied:,} points in {time.time() - started:.0f} s, generation {generation}")

    def usable(self) -> bool:
        noted, start = self.note("generation"), self.log_start()
        return (noted is not None and int(noted) >= 0 and self.note("contract") == self.contract() and start is not None
                and int(start) <= int(noted) + 1 and self.client.collection_exists(self.collection))

    def catch_up(self) -> int:
        """Copy what the log names since the noted generation, oldest first. Returns the rows copied."""
        copied = 0
        while not STOP:
            noted = int(self.note("generation"))
            self.source.execute("BEGIN")  # the log and the rows it names, at one moment
            try:
                # Whole generations only: a row that changed its number is two rows of one generation.
                upto = self.one("SELECT max(generation) FROM (SELECT generation FROM _vector_changes WHERE relation = '_raw_chunks' "
                                "AND generation > ? ORDER BY generation LIMIT ?)", noted, BATCH)
                named = self.source.execute("SELECT rid, generation FROM _vector_changes WHERE relation = '_raw_chunks' AND generation > ? "
                                            "AND generation <= ? ORDER BY generation", (noted, upto or noted)).fetchall()
                if not named:
                    now = self.generation()
                    if now > noted:
                        self.write(generation=now)
                    return copied
                points = self.points(f"r.rowid IN ({','.join('?' * len(named))})", [r for r, _ in named])
            finally:
                self.source.execute("COMMIT")
            gone = sorted({r for r, _ in named} - {p.id for p in points})
            self.upsert(points)
            if gone:
                self.client.delete(self.collection, models.PointIdsList(points=gone), wait=True)
            self.write(generation=named[-1][1])
            copied += len(named)
        return copied


    def check(self, sample: int) -> tuple[int, list[int]]:
        """(rows compared, rows whose point is missing, left over or other than the row): what the log let slip."""
        top = self.one("SELECT max(rowid) FROM _raw_chunks") or 0
        spans = ([(i, i + 2000) for i in range(0, top, 2000)] if not sample else
                 [(i, i + 100) for i in (random.randrange(top) for _ in range(max(1, sample // 100)))])
        compared, wrong = 0, []
        for low, high in spans:
            if STOP:
                break
            self.source.execute("BEGIN")
            try:
                want = {p.id: p for p in self.points("r.rowid > ? AND r.rowid <= ?", (low, high))}
                noted = int(self.note("generation"))
                later = {r for r, in self.source.execute("SELECT rid FROM _vector_changes WHERE relation = '_raw_chunks' AND generation > ?", (noted,))}
            finally:
                self.source.execute("COMMIT")
            got = {p.id: p for p in self.client.retrieve(self.collection, list(range(low + 1, high + 1)), with_vectors=True, with_payload=True)}
            for rid in (want.keys() | got.keys()) - later:
                w, g = want.get(rid), got.get(rid)
                compared += 1
                if w is None or g is None or w.payload != g.payload or w.vector.keys() != (g.vector if isinstance(g.vector, dict) else {"": 0}).keys():
                    wrong.append(rid)
                    continue
                vectors = g.vector if isinstance(g.vector, dict) else {"": g.vector}
                if any(np.shape(vectors[k]) != np.shape(v) or not np.allclose(vectors[k], v, atol=1e-6) for k, v in w.vector.items()):
                    wrong.append(rid)
        if wrong:  # a row copied between the two reads is not wrong; look at those again, once settled
            time.sleep(5)
            self.source.execute("BEGIN")
            again = {p.id: p.payload for p in self.points(f"r.rowid IN ({','.join('?' * len(wrong[:900]))})", wrong[:900])}
            self.source.execute("COMMIT")
            now = {p.id: p.payload for p in self.client.retrieve(self.collection, wrong[:900], with_payload=True)}
            changed = {r for r, in self.source.execute("SELECT rid FROM _vector_changes WHERE relation = '_raw_chunks' AND generation > ?", (noted,))}
            wrong = [r for r in wrong if r not in changed or again.get(r) != now.get(r)]
        return compared, wrong


def searched_here() -> list[tuple[str, str]]:
    """(name, file) of every registered database that is searched through Qdrant and holds vectors to copy."""
    with sqlite3.connect(f"file:{HOME / 'registry.db'}?mode=ro", uri=True) as registry:
        try:
            row = registry.execute("SELECT json_extract(value, '$') FROM settings WHERE database = '*' AND name = 'vec_search'").fetchone()
        except sqlite3.OperationalError:
            row = None
        cells = registry.execute("SELECT name, path FROM cells WHERE coalesce(active, 1) = 1").fetchall()
    default, found = (row[0] if row else "qdrant"), []
    for name, path in cells:
        try:
            with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5) as db:
                tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema")}
                if not {"_raw_chunks", "_meta", "_vector_changes"} <= tables:
                    continue
                said = dict(db.execute("SELECT key, value FROM _meta WHERE key IN ('vec:search', 'vec:serve_dim')"))
        except sqlite3.Error:
            continue
        # A database with no vectors yet says no width: it is taken up once its first vectors are written.
        if (said.get("vec:search") or default) == "qdrant" and said.get("vec:serve_dim") == str(WIDTH):
            found.append((name, path))
    return found


def follow_all(a) -> None:
    """One copier for every database: each gets its collection when it first has vectors, and is then kept in step."""
    a.folder.mkdir(parents=True, exist_ok=True)
    jobs: dict[str, Copy] = {}
    while not STOP:
        for name, path in searched_here():
            try:
                job = jobs.get(name)
                if job is None or job.database != path:
                    job = jobs[name] = Copy(name, a.port, a.grpc, a.folder, path)
                if not job.usable():
                    job.load()
                n = job.catch_up()
                if n:
                    log(f"{name}: copied {n} rows, generation {job.note('generation')}")
            except (Exception, SystemExit) as error:  # one database's fault must not hold back the others
                jobs.pop(name, None)
                log(f"{name}: not copied: {type(error).__name__}: {error}")
            if STOP:
                return
        if a.once:
            return
        time.sleep(a.every)


def stop(*_) -> None:
    global STOP
    STOP = True


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("database", nargs="?", help="a registered name; left out with --all")
    p.add_argument("--all", action="store_true", help="follow every registered database that is searched through Qdrant")
    p.add_argument("--load", action="store_true")
    p.add_argument("--once", action="store_true")
    p.add_argument("--check", type=int, metavar="N")
    p.add_argument("--every", type=float, default=2.0, help="seconds between looks at the log")
    p.add_argument("--port", type=int, default=7341)
    p.add_argument("--grpc", type=int, default=7342)
    p.add_argument("--folder", type=Path, default=HOME / "qdrant")
    p.add_argument("--path", help="the database file, when it is not a registered name")
    a = p.parse_args()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    if a.all:
        follow_all(a)
        return
    if not a.database:
        p.error("name a database, or say --all")
    job = Copy(a.database, a.port, a.grpc, a.folder, a.path)
    if a.load:
        job.load()
        return
    if a.check is not None:
        compared, wrong = job.check(a.check)
        log(f"{compared} rows compared, {len(wrong)} wrong", *wrong[:20])
        sys.exit(1 if wrong else 0)
    while not STOP:
        if not job.usable():
            # Never by itself: a load reads the whole database. Searches by meaning fail, and say so, until someone runs it.
            sys.exit(f"{a.database}: no usable copy (its model or its change log changed, or it was never "
                     "loaded); run with --load")
        n = job.catch_up()
        if n:
            log(f"copied {n} rows, generation {job.note('generation')}")
        if a.once:
            return
        time.sleep(a.every)


if __name__ == "__main__":
    main()
