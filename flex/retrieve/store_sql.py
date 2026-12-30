"""Similarity statements over the serving store, for sqlite-vec.

The serving store keeps, for each embedded source, unit-length vectors at the
serving width in a relation (id, v). Beside it there may be int8 codes, one
vector per window for chunks embedded in more than one window, a rowid map that
lets a statement read rows embedded since the store's generation, and each
row's timestamp. A Store knows where those are and writes the SQL that reads
them, so every statement that scores by similarity reads the store the same way:

    rows embedded since the store's generation replace their stale store rows,
    and a deleted row is not read;
    a chunk with windows scores each query term by its best window, and its
    pooled vector otherwise;
    rows in hidden sessions (a source with no visible row in
    _coding_agent_source_visibility) are never scored.

Score contract: stored rows and query vectors are unit-length, so for the L2
distance d the dot product is 1 - d*d/2, which sqlite-vec computes fastest. A
score is a sum of coefficient * (E . q) over the query vectors; selection
orders by score descending, then id ascending.

A nearest-neighbour statement with one positive query term over a source with
int8 codes reads the codes first: it scores a small pool exactly to learn the
k-th distance, then scores exactly every row whose code could still be that
close. A code's distance differs from the true distance by at most the length of
the row's quantization error plus the query's (triangle inequality), so with the
table's largest row error stored beside the codes (key <table>:max_e) the
candidates are the rows with d8 - max_e - e_query <= k-th distance; without it each
pair is bounded by the worst case, 32/255 (16/255 for each of the two vectors).
The result equals the full scan.

Standard library only: the flexSQL launcher loads this file with a plain Python.
"""

from __future__ import annotations

DIMENSIONS = 256
VISIBILITY = "_coding_agent_source_visibility"
# The rows in hidden sessions, kept ready by triggers (flex/modules/claude_code/source_visibility.py).
# With one of them missing nobody keeps the table, and it is not read.
HIDDEN_ROWS = "_hidden_chunks"
HIDDEN_KEEPERS = tuple(f"hidden_by_{what}" for what in (
    "edge_insert", "edge_update", "edge_delete", "chunk_insert", "chunk_update", "chunk_delete",
    "source_insert", "source_update", "source_delete", "first_insert", "first_update", "last_insert", "last_update", "last_delete"))
CODE_POOL = 200
WORST_BAND = "32 / 255.0"


def query_error(v: str, b: str) -> str:
    """SQL for the length of a query's quantization error, rounded up.

    v is the unit query vector and b its int8 code (vec_quantize_int8 of 2v). The code of a
    component c stands for (c + 0.5) / 255; the distance from v to that vector is e_q, and the
    margin covers float32 arithmetic. A code distance d8 and the true distance d of two vectors
    satisfy |d - d8| <= e_row + e_q, whatever offset the codes are read with, because the
    offset cancels in the difference of two codes.
    """
    return (f"(vec_distance_l2({v}, vec_f32((SELECT json_group_array((c.value + 0.5) / 255.0) "
            f"FROM (SELECT value FROM vec_each(vec_int8({b})) ORDER BY rowid) AS c))) * 1.00001 + 0.000002)")


def literal(value) -> str:
    """A SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


class Store:
    """Where a source's serving vectors are, and the SQL that reads them.

    vectors  relation (id, v) of unit-length vectors at the serving width
    tables   names in the source database's schema
    chunks   the source's chunk table
    codes    (ids relation (n, id[, rid]), codes relation (n, q)) or None
    windows  relation (id, w, v): a windowed chunk scores as its best window
    fresh    (ids relation (n, id, rid), the store's generation as SQL) or None
    times    relation (id, ts) beside the store, or None to read the source
    prefix   stem of the names this Store gives its common table expressions
    max_error  SQL scalar: the largest quantization error of any code in the table (NULL when
             the store does not know it), or None to bound every code by the fixed band
    """

    def __init__(self, vectors: str, tables: set[str], chunks: str = "_raw_chunks",
                 codes: tuple[str, str] | None = None, windows: str | None = None,
                 fresh: tuple[str, str] | None = None, times: str | None = None, prefix: str = "sv",
                 max_error: str | None = None):
        self.vectors = vectors
        self.tables = tables
        self.chunks = chunks
        self.codes = codes
        self.max_error = max_error
        self.windows = windows
        self.fresh = fresh
        self.times = times
        self.prefix = prefix
        self.counter = 0
        self.prelude: list[str] = []
        self.changed = f"{prefix}_ch"
        self.stale = f"{prefix}_stale"
        self.windowed = f"{prefix}_wid"
        if fresh:
            ids, since = fresh
            self.prelude.append(f"{self.changed} AS MATERIALIZED (SELECT rid FROM _vector_changes "
                                f"WHERE relation = '{chunks}' AND generation > ({since}))")
            self.prelude.append(f"{self.stale} AS MATERIALIZED (SELECT id FROM {ids} WHERE rid IN (SELECT rid FROM {self.changed}) "
                                f"UNION SELECT c.id FROM {chunks} AS c WHERE c.rowid IN (SELECT rid FROM {self.changed}))")
        if windows:
            self.prelude.append(f"{self.windowed} AS MATERIALIZED (SELECT DISTINCT id FROM {windows})")

    def name(self, stem: str) -> str:
        """A fresh name for a common table expression."""
        self.counter += 1
        return f"{self.prefix}{self.counter}_{stem}"

    # -- the rows a score reads ----------------------------------------------

    def tail(self, alias: str = "c") -> str:
        """Rows embedded since the store's generation, read from the source, at serving width."""
        return (f"SELECT {alias}.id AS id, vec_normalize(vec_slice({alias}.embedding, 0, {DIMENSIONS})) AS v "
                f"FROM {self.chunks} AS {alias} WHERE {alias}.rowid IN (SELECT rid FROM {self.changed}) "
                f"AND {alias}.embedding IS NOT NULL")

    def tail_windows(self) -> str:
        """The windows of rows embedded since, read from the source ('' where it keeps none)."""
        if "_raw_chunk_windows" not in self.tables or not self.windows:
            return ""
        return (f"SELECT w.chunk_id AS id, vec_normalize(vec_slice(w.embedding, 0, {DIMENSIONS})) AS v FROM {self.chunks} AS c "
                f"JOIN _raw_chunk_windows AS w ON w.chunk_id = c.id WHERE c.rowid IN (SELECT rid FROM {self.changed}) "
                f"AND c.embedding IS NOT NULL AND length(w.embedding) >= {4 * DIMENSIONS}")

    def short(self, alias: str) -> str:
        """Condition on a source row embedded since: it has no windows, so its pooled vector scores ('' where none are kept)."""
        return f"NOT EXISTS (SELECT 1 FROM _raw_chunk_windows AS w WHERE w.chunk_id = {alias}.id)" if self.tail_windows() else ""

    def current(self, alias: str) -> str:
        """Condition on a store row alias: not superseded by a row embedded since ('' without one)."""
        return f"{alias}.id NOT IN (SELECT id FROM {self.stale})" if self.fresh else ""

    def rows(self, mask_cte: str | None, windows: bool | str = True) -> str:
        """(id, v) rows to score, restricted to mask_cte when given. A windowed id
        contributes one row per window instead of its pooled vector; windows=False
        gives only the pooled rows, windows='only' only the window rows."""
        def where(*conds):
            conds = [c for c in conds if c]
            return (" WHERE " + " AND ".join(conds)) if conds else ""
        # The mask first: left to choose, SQLite reads the whole store and looks each row up in the mask.
        join = f"{mask_cte} CROSS JOIN " if mask_cte else ""
        on = f" ON x.id = {mask_cte}.id" if mask_cte else ""
        pooled_excl = f"x.id NOT IN (SELECT id FROM {self.windowed})" if self.windows else ""
        mask_tail = f" AND c.id IN (SELECT id FROM {mask_cte})" if mask_cte else ""
        if windows == "only":
            newer = self.tail_windows() if self.fresh else ""
            return (f"SELECT x.id AS id, x.v AS v FROM {join}{self.windows} AS x{on}{where(self.current('x'))}"
                    + (f" UNION ALL {newer}{mask_tail}" if newer else ""))
        parts = [f"SELECT x.id AS id, x.v AS v FROM {join}{self.vectors} AS x{on}{where(self.current('x'), pooled_excl)}"]
        if self.windows and windows is True:
            parts.append(f"SELECT x.id AS id, x.v AS v FROM {join}{self.windows} AS x{on}{where(self.current('x'))}")
        if self.fresh:
            if self.tail_windows() and windows is True:
                parts.append(self.tail_windows() + mask_tail)
            parts.append(self.tail() + mask_tail + (f" AND {self.short('c')}" if self.short("c") else ""))
        return " UNION ALL ".join(parts)

    def vector_of(self, id_sql: str) -> str:
        """The current pooled vector of one id (a row embedded since first, then the store)."""
        if not self.fresh:
            return f"(SELECT s.v FROM {self.vectors} AS s WHERE s.id = {id_sql})"
        return ("coalesce("
                f"(SELECT vec_normalize(vec_slice(c.embedding, 0, {DIMENSIONS})) FROM {self.chunks} AS c "
                f"WHERE c.id = {id_sql} AND c.rowid IN (SELECT rid FROM {self.changed}) AND c.embedding IS NOT NULL), "
                f"(SELECT s.v FROM {self.vectors} AS s WHERE s.id = {id_sql} "
                f"AND s.id NOT IN (SELECT id FROM {self.stale})))")

    def kept_ready(self) -> bool:
        """Whether the hidden rows stand in a table of their own that every writer keeps."""
        return {HIDDEN_ROWS, *HIDDEN_KEEPERS} <= self.tables

    def policy(self) -> str:
        """Whether the source hides anything. Where it does, a source with no row in the table is hidden until it has one;
        where it hides nothing, the table may simply not be kept, and a missing row says nothing."""
        return f"EXISTS (SELECT 1 FROM {VISIBILITY} AS vis0 WHERE vis0.visible = 0)"

    def hidden(self) -> str | None:
        """Ids of chunks in hidden sessions, or None when the source has no visibility policy."""
        if VISIBILITY not in self.tables or "_edges_source" not in self.tables:
            return None
        if self.kept_ready():
            return f"SELECT id FROM {HIDDEN_ROWS}"
        # A chunk is hidden when any of its sources is not marked visible
        # (including a source with no policy row). Hidden sources are few, and
        # _edges_source is indexed on source_id, so the set is built from them.
        # With that index the sources are found by stepping from one to the next, since a DISTINCT reads an entry for
        # every chunk. Without it each step would read the whole table.
        if "idx_es_source" not in self.tables:
            return (f"SELECT es.chunk_id AS id FROM _edges_source AS es WHERE es.source_id IN ("
                    f"SELECT s FROM (SELECT DISTINCT source_id AS s FROM _edges_source) "
                    f"WHERE {self.policy()} AND NOT EXISTS (SELECT 1 FROM {VISIBILITY} AS vis "
                    f"WHERE vis.source_id = s AND vis.visible = 1))")
        return ("SELECT es.chunk_id AS id FROM _edges_source AS es WHERE es.source_id IN ("
                f"WITH RECURSIVE step(s) AS (SELECT min(source_id) FROM _edges_source WHERE {self.policy()} UNION ALL "
                "SELECT (SELECT min(source_id) FROM _edges_source WHERE source_id > step.s) FROM step WHERE step.s IS NOT NULL) "
                "SELECT s FROM step WHERE s IS NOT NULL "
                f"AND s NOT IN (SELECT source_id FROM {VISIBILITY} WHERE visible = 1 AND source_id IS NOT NULL))")

    def visible_row(self, alias: str) -> str:
        """A condition true when alias.id is not in a hidden session ('' without a policy)."""
        if self.hidden() is None:
            return ""
        return (f"NOT EXISTS (SELECT 1 FROM _edges_source AS es WHERE es.chunk_id = {alias}.id "
                f"AND {self.policy()} AND NOT EXISTS (SELECT 1 FROM {VISIBILITY} AS vis "
                f"WHERE vis.source_id = es.source_id AND vis.visible = 1))")

    # -- query vectors -------------------------------------------------------

    def centroid(self, ids_sql: str) -> str:
        """The unit mean of the current vectors of the ids a SELECT returns, as a vector expression."""
        members, fold = self.name("members"), self.name("fold")
        return (
            f"(WITH RECURSIVE {members}(n, v) AS MATERIALIZED ("
            f"SELECT row_number() OVER (), v FROM (SELECT {self.vector_of('i.id')} AS v FROM ({ids_sql}) AS i) WHERE v IS NOT NULL), "
            f"{fold}(n, acc) AS (SELECT n, v FROM {members} WHERE n = 1 "
            f"UNION ALL SELECT s.n, vec_add(f.acc, s.v) FROM {fold} AS f JOIN {members} AS s ON s.n = f.n + 1) "
            f"SELECT vec_normalize(acc) FROM {fold} ORDER BY n DESC LIMIT 1)"
        )

    # -- scored relations ----------------------------------------------------

    def scored(self, terms: list[tuple[float, str]], mask: str | None = None, seen: bool = False) -> tuple[list[str], str]:
        """Common table expressions scoring every row, and the name of the last (id, score).

        terms are (coefficient, unit query vector as SQL, or a function returning
        it, called once the statement's own names are given); mask is a SELECT
        whose column `id` lists the eligible ids, or None for every row; seen says it
        lists no row of a hidden session, so that the set of those is not made.
        """
        if not terms:
            raise ValueError("a score needs at least one query vector")
        q, d, s = self.name("q"), self.name("d"), self.name("s")
        vectors = ", ".join(f"{vector() if callable(vector) else vector} AS p{i}" for i, (_, vector) in enumerate(terms))
        distances = ", ".join(f"vec_distance_l2(x.v, {q}.p{i}) AS d{i}" for i in range(len(terms)))
        arithmetic = " + ".join(f"({float(coef)!r}) * (1 - d{i} * d{i} / 2)" for i, (coef, _) in enumerate(terms))
        # A vector may be missing, as the mean of no rows is; nothing is then near it.
        there = " AND ".join(f"p{i} IS NOT NULL" for i in range(len(terms)))
        ctes = [f"{q} AS MATERIALIZED (SELECT * FROM (SELECT {vectors}) WHERE {there})"]
        m = None
        if mask:
            m = self.name("m")
            ctes.append(f"{m} AS MATERIALIZED ({mask})")
        hidden, where = None if seen and mask else self.hidden(), ""
        if hidden:
            h = self.name("h")
            ctes.append(f"{h} AS MATERIALIZED ({hidden})")
            where = f" WHERE x.id NOT IN (SELECT id FROM {h})"
        if not self.windows and not self.fresh:
            source = f"{m} JOIN {self.vectors} AS x ON x.id = {m}.id" if m else f"{self.vectors} AS x"
        else:
            source = f"({self.rows(m, windows=False)}) AS x"
        ctes.append(f"{d} AS (SELECT x.id AS id, {distances} FROM {source}, {q}{where})")
        if self.windows:
            # Each query term takes the chunk's best window; only window rows are grouped.
            dw = self.name("dw")
            ctes.append(f"{dw} AS (SELECT x.id AS id, {distances} FROM ({self.rows(m, windows='only')}) AS x, {q}{where})")
            per_term = " + ".join(f"({float(coef)!r}) * max(1 - d{i} * d{i} / 2)" for i, (coef, _) in enumerate(terms))
            ctes.append(f"{s} AS (SELECT id, {arithmetic} AS score FROM {d} "
                        f"UNION ALL SELECT id, {per_term} AS score FROM {dw} GROUP BY id)")
        else:
            ctes.append(f"{s} AS (SELECT id, {arithmetic} AS score FROM {d})")
        return ctes, s

    def select(self, ctes: list[str], last: str, n: int) -> str:
        """One SELECT of (ord, id, score): the n best rows of relation last."""
        body = (f"SELECT row_number() OVER (ORDER BY score DESC, id ASC) AS ord, id, score "
                f"FROM (SELECT id, score FROM {last} ORDER BY score DESC, id ASC LIMIT {int(n)})")
        return "WITH " + ", ".join(self.prelude + ctes) + " " + body

    def nearest(self, vector: str, n: int, coef: float = 1.0) -> str:
        """The n nearest rows to one query vector, as (ord, id, score); exact.

        With int8 codes and a positive coefficient the codes narrow the rows that
        are scored exactly; otherwise every row is scored.
        """
        if self.codes and coef > 0:
            return self.coded(coef, vector, int(n))
        ctes, last = self.scored([(coef, vector)])
        return self.select(ctes, last, n)

    def coded(self, coef: float, vector: str, n: int, mask: str | None = None) -> str:
        """Bound-and-rescore over the int8 codes; equal to the full scan. vector is
        SQL, or a function returning it once the statement's names are given. mask names
        a relation (id), each id once, that the rows are to be among: only its codes are read.

        The pool that sets the bound holds only rows whose true score is their
        pooled vector's: current store rows without windows. Windowed ids and
        rows embedded since the store's generation are always scored exactly.
        """
        ids, codes = self.codes
        q, c, seed, cand = self.name("q"), self.name("codes"), self.name("seed"), self.name("cand")
        vector = vector() if callable(vector) else vector
        q0 = self.name("q0")
        ctes = [f"{q0} AS MATERIALIZED (SELECT v, vec_quantize_int8(vec_add(v, v), 'unit') AS b "
                f"FROM (SELECT {vector} AS v) WHERE v IS NOT NULL)"]
        ctes.append(f"{q} AS MATERIALIZED (SELECT v, b, {query_error(q0 + '.v', q0 + '.b') if self.max_error else 'NULL'} AS eq "
                    f"FROM {q0})")
        visible = self.visible_row("x")
        plain_row = " AND ".join(c_ for c_ in (visible, self.current("x"),
                                              f"x.id NOT IN (SELECT id FROM {self.windowed})" if self.windows else "") if c_)
        plain_where = f" WHERE {plain_row}" if plain_row else ""
        pool = max(CODE_POOL, 4 * n)
        # d8 less both quantization errors is the least the true distance can be (a table that does
        # not know its largest error gets the worst case, the fixed band).
        band = f"coalesce({self.max_error} + (SELECT eq FROM {q}), {WORST_BAND})" if self.max_error else WORST_BAND
        ctes.append(f"{c} AS MATERIALIZED (SELECT k.n AS n, vec_distance_l2(vec_int8(k.q), vec_int8({q}.b)) / 255.0 AS d8 "
                    + (f"FROM {mask} CROSS JOIN {ids} AS i ON i.id = {mask}.id CROSS JOIN {codes} AS k ON k.n = i.n CROSS JOIN {q})" if mask
                       else f"FROM {codes} AS k, {q})"))
        ctes.append(f"{seed} AS MATERIALIZED (SELECT vec_distance_l2(x.v, {q}.v) AS d "
                    f"FROM (SELECT n FROM {c} ORDER BY d8 LIMIT {pool}) AS a "
                    f"CROSS JOIN {ids} AS m ON m.n = a.n CROSS JOIN {self.vectors} AS x ON x.id = m.id, {q}{plain_where} "
                    f"ORDER BY d LIMIT {n})")
        ctes.append(f"{cand} AS MATERIALIZED (SELECT n FROM {c} WHERE "
                    f"(SELECT count(*) FROM {seed}) < {n} "
                    f"OR d8 - {band} <= (SELECT max(d) FROM {seed}) + 0.000001 "
                    f"OR (SELECT instr(b, x'7f') OR instr(b, x'80') FROM {q}))")
        parts = [f"SELECT x.id AS id, x.v AS v FROM {cand} CROSS JOIN {ids} AS m ON m.n = {cand}.n "
                 f"CROSS JOIN {self.vectors} AS x ON x.id = m.id{plain_where}"]
        if self.windows:
            cond = " AND ".join(c_ for c_ in (f"x.id IN (SELECT id FROM {mask})" if mask else "", visible, self.current("x")) if c_)
            parts.append(f"SELECT x.id AS id, x.v AS v FROM {self.windows} AS x" + (f" WHERE {cond}" if cond else ""))
        if self.fresh:
            tail_visible = " AND ".join(c_ for c_ in (f"c.id IN (SELECT id FROM {mask})" if mask else "", self.visible_row("c")) if c_)
            parts.append(self.tail() + "".join(f" AND {t}" for t in (tail_visible, self.short("c")) if t))
            if self.tail_windows():
                parts.append(self.tail_windows() + (f" AND {tail_visible}" if tail_visible else ""))
        score = f"({float(coef)!r}) * (1 - vec_distance_l2(r.v, {q}.v) * vec_distance_l2(r.v, {q}.v) / 2)"
        scored = f"SELECT r.id AS id, {score} AS score FROM ({' UNION ALL '.join(parts)}) AS r, {q}"
        if len(parts) > 1:
            scored = f"SELECT id, max(score) AS score FROM ({scored}) GROUP BY id"
        body = (f"SELECT row_number() OVER (ORDER BY score DESC, id ASC) AS ord, id, score FROM ("
                f"SELECT id, score FROM ({scored}) ORDER BY score DESC, id ASC LIMIT {n})")
        return "WITH " + ", ".join(self.prelude + ctes) + " " + body


def inside_store(tables: set[str]):
    """(Store, ids relation) for tables kept inside the database itself, or None."""
    if not {"_srv", "_srv_ids", "_srv_i8", "_srv_meta"} <= tables:
        return None
    ids = 'main."_srv_ids"'
    store = Store('main."_srv"', tables, codes=(ids, 'main."_srv_i8"'),
                  max_error="(SELECT CAST(value AS REAL) FROM main._srv_meta WHERE key = '_srv:max_e')",
                  windows='main."_srv_win"' if "_srv_win" in tables else None,
                  fresh=(ids, "SELECT CAST(value AS INTEGER) FROM main._srv_meta WHERE key = '_srv:generation'")
                  if "_vector_changes" in tables else None,
                  times=ids)
    return store, ids


# -- views: the same relations on every door --------------------------------

VIEW_NAMES = ("serving_rows", "serving_windows", "serving_codes", "serving_hidden", "serving_ids", "serving_window_vectors")


def _where(*conds: str) -> str:
    conds = tuple(c for c in conds if c)
    return (" WHERE " + " AND ".join(conds)) if conds else ""


def _visibility(store: "Store"):
    """(serving_hidden statement, set test for scans, per-row test for small reads)."""
    hidden = store.hidden()
    if not hidden:
        return ("CREATE TEMP VIEW serving_hidden(id, rid) AS SELECT NULL, NULL WHERE 0", lambda a: "", lambda a: "")
    rows = (f"SELECT id, rid FROM main.{HIDDEN_ROWS}" if store.kept_ready() else
            f"SELECT c.id, c.rowid FROM main.{store.chunks} AS c WHERE c.id IN ({hidden})")
    return (f"CREATE TEMP VIEW serving_hidden(id, rid) AS {rows}",
            lambda a: f"{a}.id NOT IN (SELECT id FROM temp.serving_hidden)",
            store.visible_row)


def store_views(store: "Store", ids: str) -> list[str]:
    """CREATE TEMP VIEW statements over a source's table in the serving store.

    serving_rows(id, ts, v)        every current pooled vector: rows embedded since
                                   the store replace their stale rows, hidden
                                   sessions are removed
    serving_windows(id, ts, v)     one row per window of a windowed chunk
    serving_codes(n, id, q, v, live, e)
                                   the int8 code of each store row (n >= 0) and of
                                   each row embedded since (n < 0); live is 1 when
                                   the row's pooled vector is what search scores
                                   (current, visible, no windows); e is the table's
                                   largest quantization error where the store
                                   knows it, else NULL, the same on every row
    serving_hidden(id, rid)        chunks in hidden sessions, and their row numbers
    serving_ids(n, id, q)          the number and code of each store row, by id: a plain
                                   join, so a scope's ids reach their codes by index.
                                   It tests nothing; serving_codes.live does
    serving_window_vectors(id, v)  every stored window, untested: scoring them all costs
                                   less than looking up the windows of a wide scope

    A chunk's similarity is its best window when it has windows, else its pooled
    vector, as vec_ops() scores it. Full scans read serving_rows, which tests
    visibility against the hidden set; serving_windows and serving_codes test
    each row they read, so a form that reads a few hundred rows stays small.
    ts, id, v and live are computed only for rows a query reads.
    """
    hidden_view, in_set, per_row = _visibility(store)
    since = store.fresh[1] if store.fresh else None
    changed = (f"SELECT rid FROM main._vector_changes WHERE relation = '{store.chunks}' "
               f"AND generation > ({since})") if since else None
    stale = (f"SELECT id FROM {ids} WHERE rid IN ({changed}) "
             f"UNION SELECT c.id FROM main.{store.chunks} AS c WHERE c.rowid IN ({changed})") if changed else None
    current = (lambda a: f"{a}.id NOT IN ({stale})") if stale else (lambda a: "")
    fresh_v = f"vec_normalize(vec_slice(c.embedding, 0, {DIMENSIONS}))"
    fresh_from = f"FROM main.{store.chunks} AS c WHERE c.rowid IN ({changed}) AND c.embedding IS NOT NULL"
    ts = lambda a: f"(SELECT m.ts FROM {ids} AS m WHERE m.id = {a}.id)"
    windowed = (lambda a: f"NOT EXISTS (SELECT 1 FROM {store.windows} AS w WHERE w.id = {a}.id)") if store.windows else (lambda a: "")
    def live(a):
        conds = [c for c in (current(a), per_row(a), windowed(a)) if c]
        return "(" + " AND ".join(conds) + ")" if conds else "1"

    rows = [f"SELECT x.id AS id, {ts('x')} AS ts, x.v AS v FROM {store.vectors} AS x{_where(current('x'), in_set('x'))}"]
    if changed:
        vis = in_set("c")
        rows.append(f"SELECT c.id AS id, c.timestamp AS ts, {fresh_v} AS v {fresh_from}" + (f" AND {vis}" if vis else ""))
    if store.windows:
        windows = f"SELECT w.id AS id, {ts('w')} AS ts, w.v AS v FROM {store.windows} AS w{_where(current('w'), per_row('w'))}"
    else:
        windows = "SELECT NULL AS id, NULL AS ts, NULL AS v WHERE 0"
    if store.codes:
        _, i8 = store.codes
        # Each column is its own lookup by row number, so a scan of the codes reads
        # only n and q, and a candidate costs three index lookups.
        by_n = f"FROM {ids} AS m JOIN {store.vectors} AS x ON x.id = m.id WHERE m.n = k.n"
        codes = [f"SELECT k.n AS n, (SELECT m.id FROM {ids} AS m WHERE m.n = k.n) AS id, k.q AS q, "
                 f"(SELECT x.v {by_n}) AS v, coalesce((SELECT {live('x')} {by_n}), 0) AS live, "
                 f"{store.max_error or 'NULL'} AS e FROM {i8} AS k"]
        by_id = f"SELECT m.n AS n, m.id AS id, k.q AS q FROM {ids} AS m JOIN {i8} AS k ON k.n = m.n"
    else:
        codes = [f"SELECT x.rowid AS n, x.id AS id, vec_quantize_int8(vec_add(x.v, x.v), 'unit') AS q, x.v AS v, "
                 f"{live('x')} AS live, NULL AS e FROM {store.vectors} AS x"]
        by_id = f"SELECT x.rowid AS n, x.id AS id, vec_quantize_int8(vec_add(x.v, x.v), 'unit') AS q FROM {store.vectors} AS x"
    if changed:
        vis = per_row("c")
        codes.append(f"SELECT -c.rowid AS n, c.id AS id, vec_quantize_int8(vec_add({fresh_v}, {fresh_v}), 'unit') AS q, "
                     f"{fresh_v} AS v, {('(' + vis + ')') if vis else '1'} AS live, NULL AS e {fresh_from}")
    return [
        hidden_view,
        "CREATE TEMP VIEW serving_rows(id, ts, v) AS " + " UNION ALL ".join(rows),
        "CREATE TEMP VIEW serving_windows(id, ts, v) AS " + windows,
        "CREATE TEMP VIEW serving_codes(n, id, q, v, live, e) AS " + " UNION ALL ".join(codes),
        "CREATE TEMP VIEW serving_ids(n, id, q) AS " + by_id,
        "CREATE TEMP VIEW serving_window_vectors(id, v) AS "
        + (f"SELECT id, v FROM {store.windows}" if store.windows else "SELECT NULL AS id, NULL AS v WHERE 0"),
    ]


def own_views(tables: set[str], width: int, chunks: str = "_raw_chunks") -> list[str]:
    """The same views over a database's own embeddings, for a source the
    serving store does not hold: vectors sliced to the serving width and
    normalised per row, codes computed as they are read."""
    hidden_view, in_set, per_row = _visibility(Store("", tables, chunks))
    d = int(width)
    v = f"vec_normalize(vec_slice(c.embedding, 0, {d}))"
    usable = f"c.embedding IS NOT NULL AND length(c.embedding) >= {4 * d}"
    has_windows = "_raw_chunk_windows" in tables
    windowed = "NOT EXISTS (SELECT 1 FROM main._raw_chunk_windows AS w WHERE w.chunk_id = c.id)" if has_windows else ""
    conds = [x for x in (per_row("c"), windowed) if x]
    live = "(" + " AND ".join(conds) + ")" if conds else "1"
    rows = f"SELECT c.id AS id, c.timestamp AS ts, {v} AS v FROM main.{chunks} AS c{_where(usable, in_set('c'))}"
    codes = (f"SELECT c.rowid AS n, c.id AS id, vec_quantize_int8(vec_add({v}, {v}), 'unit') AS q, {v} AS v, {live} AS live, NULL AS e "
             f"FROM main.{chunks} AS c{_where(usable)}")
    if has_windows:
        windows = (f"SELECT x.id AS id, (SELECT c.timestamp FROM main.{chunks} AS c WHERE c.id = x.id) AS ts, x.v AS v FROM ("
                   f"SELECT w.chunk_id AS id, vec_normalize(vec_slice(w.embedding, 0, {d})) AS v FROM main._raw_chunk_windows AS w "
                   f"WHERE length(w.embedding) >= {4 * d}) AS x{_where(per_row('x'))}")
        window_vectors = (f"SELECT w.chunk_id AS id, vec_normalize(vec_slice(w.embedding, 0, {d})) AS v "
                          f"FROM main._raw_chunk_windows AS w WHERE length(w.embedding) >= {4 * d}")
    else:
        windows = "SELECT NULL AS id, NULL AS ts, NULL AS v WHERE 0"
        window_vectors = "SELECT NULL AS id, NULL AS v WHERE 0"
    by_id = (f"SELECT c.rowid AS n, c.id AS id, vec_quantize_int8(vec_add({v}, {v}), 'unit') AS q "
             f"FROM main.{chunks} AS c{_where(usable)}")
    return [
        hidden_view,
        f"CREATE TEMP VIEW serving_rows(id, ts, v) AS {rows}",
        f"CREATE TEMP VIEW serving_windows(id, ts, v) AS {windows}",
        f"CREATE TEMP VIEW serving_codes(n, id, q, v, live, e) AS {codes}",
        f"CREATE TEMP VIEW serving_ids(n, id, q) AS {by_id}",
        f"CREATE TEMP VIEW serving_window_vectors(id, v) AS {window_vectors}",
    ]


def create_views(conn, statements: list[str]) -> None:
    """Replace the views on a connection (trusted setup, before any authorizer).

    The engine opens cells with query_only on, which also refuses a TEMP view; it is
    lifted for the statements and restored after, and the views read the cell only."""
    prior = conn.execute("PRAGMA query_only").fetchone()[0]
    conn.execute("PRAGMA query_only=OFF")
    try:
        for name in VIEW_NAMES:
            conn.execute(f"DROP VIEW IF EXISTS temp.{name}")
        for statement in statements:
            conn.execute(statement)
    finally:
        conn.execute(f"PRAGMA query_only={'ON' if prior else 'OFF'}")
