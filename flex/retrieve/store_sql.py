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
close (a code's distance is within 16/255 of the true distance for the row and
for the query). The result equals the full scan.

Standard library only: the flexSQL launcher loads this file with a plain Python.
"""

from __future__ import annotations

DIMENSIONS = 256
VISIBILITY = "_coding_agent_source_visibility"
CODE_POOL = 200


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
    """

    def __init__(self, vectors: str, tables: set[str], chunks: str = "_raw_chunks",
                 codes: tuple[str, str] | None = None, windows: str | None = None,
                 fresh: tuple[str, str] | None = None, times: str | None = None, prefix: str = "sv"):
        self.vectors = vectors
        self.tables = tables
        self.chunks = chunks
        self.codes = codes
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
        join = f"{mask_cte} JOIN " if mask_cte else ""
        on = f" ON x.id = {mask_cte}.id" if mask_cte else ""
        pooled_excl = f"x.id NOT IN (SELECT id FROM {self.windowed})" if self.windows else ""
        if windows == "only":
            return f"SELECT x.id AS id, x.v AS v FROM {join}{self.windows} AS x{on}{where(self.current('x'))}"
        parts = [f"SELECT x.id AS id, x.v AS v FROM {join}{self.vectors} AS x{on}{where(self.current('x'), pooled_excl)}"]
        if self.windows and windows is True:
            parts.append(f"SELECT x.id AS id, x.v AS v FROM {join}{self.windows} AS x{on}{where(self.current('x'))}")
        if self.fresh:
            mask_tail = f" AND c.id IN (SELECT id FROM {mask_cte})" if mask_cte else ""
            parts.append(self.tail() + mask_tail)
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

    def hidden(self) -> str | None:
        """Ids of chunks in hidden sessions, or None when the source has no visibility policy."""
        if VISIBILITY not in self.tables or "_edges_source" not in self.tables:
            return None
        # A chunk is hidden when any of its sources is not marked visible
        # (including a source with no policy row). Hidden sources are few, and
        # _edges_source is indexed on source_id, so the set is built from them.
        return (f"SELECT es.chunk_id AS id FROM _edges_source AS es WHERE es.source_id IN ("
                f"SELECT s FROM (SELECT DISTINCT source_id AS s FROM _edges_source) "
                f"WHERE NOT EXISTS (SELECT 1 FROM {VISIBILITY} AS vis "
                f"WHERE vis.source_id = s AND vis.visible = 1))")

    def visible_row(self, alias: str) -> str:
        """A condition true when alias.id is not in a hidden session ('' without a policy)."""
        if self.hidden() is None:
            return ""
        return (f"NOT EXISTS (SELECT 1 FROM _edges_source AS es WHERE es.chunk_id = {alias}.id "
                f"AND NOT EXISTS (SELECT 1 FROM {VISIBILITY} AS vis "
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

    def scored(self, terms: list[tuple[float, str]], mask: str | None = None) -> tuple[list[str], str]:
        """Common table expressions scoring every row, and the name of the last (id, score).

        terms are (coefficient, unit query vector as SQL, or a function returning
        it, called once the statement's own names are given); mask is a SELECT
        whose column `id` lists the eligible ids, or None for every row.
        """
        if not terms:
            raise ValueError("a score needs at least one query vector")
        q, d, s = self.name("q"), self.name("d"), self.name("s")
        vectors = ", ".join(f"{vector() if callable(vector) else vector} AS p{i}" for i, (_, vector) in enumerate(terms))
        distances = ", ".join(f"vec_distance_l2(x.v, {q}.p{i}) AS d{i}" for i in range(len(terms)))
        arithmetic = " + ".join(f"({float(coef)!r}) * (1 - d{i} * d{i} / 2)" for i, (coef, _) in enumerate(terms))
        ctes = [f"{q} AS MATERIALIZED (SELECT {vectors})"]
        m = None
        if mask:
            m = self.name("m")
            ctes.append(f"{m} AS MATERIALIZED ({mask})")
        hidden, where = self.hidden(), ""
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

    def coded(self, coef: float, vector: str, n: int) -> str:
        """Bound-and-rescore over the int8 codes; equal to the full scan. vector is
        SQL, or a function returning it once the statement's names are given.

        The pool that sets the bound holds only rows whose true score is their
        pooled vector's: current store rows without windows. Windowed ids and
        rows embedded since the store's generation are always scored exactly.
        """
        ids, codes = self.codes
        q, c, seed, cand = self.name("q"), self.name("codes"), self.name("seed"), self.name("cand")
        vector = vector() if callable(vector) else vector
        ctes = [f"{q} AS MATERIALIZED (SELECT v, vec_quantize_int8(vec_add(v, v), 'unit') AS b "
                f"FROM (SELECT {vector} AS v))"]
        visible = self.visible_row("x")
        plain_row = " AND ".join(c_ for c_ in (visible, self.current("x"),
                                              f"x.id NOT IN (SELECT id FROM {self.windowed})" if self.windows else "") if c_)
        plain_where = f" WHERE {plain_row}" if plain_row else ""
        pool = max(CODE_POOL, 4 * n)
        ctes.append(f"{c} AS MATERIALIZED (SELECT k.n AS n, vec_distance_l2(vec_int8(k.q), vec_int8({q}.b)) / 255.0 AS d8 "
                    f"FROM {codes} AS k, {q})")
        ctes.append(f"{seed} AS MATERIALIZED (SELECT vec_distance_l2(x.v, {q}.v) AS d "
                    f"FROM (SELECT n FROM {c} ORDER BY d8 LIMIT {pool}) AS a "
                    f"CROSS JOIN {ids} AS m ON m.n = a.n CROSS JOIN {self.vectors} AS x ON x.id = m.id, {q}{plain_where} "
                    f"ORDER BY d LIMIT {n})")
        ctes.append(f"{cand} AS MATERIALIZED (SELECT n FROM {c} WHERE "
                    f"(SELECT count(*) FROM {seed}) < {n} "
                    f"OR d8 <= (SELECT max(d) FROM {seed}) + 32 / 255.0 "
                    f"OR (SELECT instr(b, x'7f') OR instr(b, x'80') FROM {q}))")
        parts = [f"SELECT x.id AS id, x.v AS v FROM {cand} CROSS JOIN {ids} AS m ON m.n = {cand}.n "
                 f"CROSS JOIN {self.vectors} AS x ON x.id = m.id{plain_where}"]
        if self.windows:
            cond = " AND ".join(c_ for c_ in (visible, self.current("x")) if c_)
            parts.append(f"SELECT x.id AS id, x.v AS v FROM {self.windows} AS x" + (f" WHERE {cond}" if cond else ""))
        if self.fresh:
            tail_visible = self.visible_row("c")
            parts.append(self.tail() + (f" AND {tail_visible}" if tail_visible else ""))
        score = f"({float(coef)!r}) * (1 - vec_distance_l2(r.v, {q}.v) * vec_distance_l2(r.v, {q}.v) / 2)"
        scored = f"SELECT r.id AS id, {score} AS score FROM ({' UNION ALL '.join(parts)}) AS r, {q}"
        if len(parts) > 1:
            scored = f"SELECT id, max(score) AS score FROM ({scored}) GROUP BY id"
        body = (f"SELECT row_number() OVER (ORDER BY score DESC, id ASC) AS ord, id, score FROM ("
                f"SELECT id, score FROM ({scored}) ORDER BY score DESC, id ASC LIMIT {n})")
        return "WITH " + ", ".join(self.prelude + ctes) + " " + body
