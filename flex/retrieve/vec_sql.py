"""vec_ops() scored by SQL on sqlite-vec over the serving store.

The engine holds no vectors. A vec_ops token string is turned into one SQL
statement over the cell's table in the serving store (attached as `serving`):
the same unit-length vectors flexSQL scores, with rows embedded since the
store's generation read from the source. The tokens keep their meanings:

    similar:T      the query vector; a chunk with windows uses its best window
    centroid:ids   the unit mean of the members, blended half and half with similar:
    from:A to:B    0.5 * sim + 0.5 * (E . unit(B - A)), document-space embeddings
    decay[:N]      score * 0.5^(age/N); bare decay uses vec:recent:half_life (30),
                   decay:0 is off, a row without a timestamp is left undecayed
    suppress:T     minus 0.5 * (E . T), each suppress token adding a term
    pool:N         at most N results; without it every candidate is returned
    diverse        MMR over a pool of 3N (duplicates collapsed); needs pool:N
    <token>        structural tokens run on the selected candidates' vectors

Hidden sessions are never scored. The statement runs under the caller's
read-only authorizer; the pre-filter is a subquery inside it.
"""

from __future__ import annotations

import json
import sqlite3
import time

import numpy as np

from flex.retrieve.store_sql import Store, literal

SCHEMA = "serving"
VISIBILITY = "_coding_agent_source_visibility"


def _unit(v) -> np.ndarray | None:
    v = np.asarray(np.squeeze(v), dtype=np.float32)
    n = float(np.linalg.norm(v))
    return v / n if n > 0 else None


def _blob(v: np.ndarray) -> str:
    return f"vec_f32(X'{np.asarray(v, dtype=np.float32).tobytes().hex()}')"


class ServingTable:
    """Where a cell's serving vectors are, on a connection with the store attached."""

    def __init__(self, conn, table: str):
        self.conn, self.t = conn, table
        names = {r[0] for r in conn.execute(f"SELECT name FROM {SCHEMA}.sqlite_schema")}
        id_cols = {r[1] for r in conn.execute(f'PRAGMA {SCHEMA}.table_info("{table}_ids")')}
        main = {r[0] for r in conn.execute("SELECT name FROM main.sqlite_schema")}
        self.vectors = f'{SCHEMA}."{table}"'
        self.ids = f'{SCHEMA}."{table}_ids"'
        self.codes = (self.ids, f'{SCHEMA}."{table}_i8"') if {f"{table}_ids", f"{table}_i8"} <= names else None
        self.windows = f'{SCHEMA}."{table}_win"' if f"{table}_win" in names else None
        self.fresh = ((self.ids, f"SELECT CAST(value AS INTEGER) FROM {SCHEMA}._meta WHERE key = '{table}:generation'")
                      if "rid" in id_cols and "_vector_changes" in main else None)
        self.times = self.ids if "ts" in id_cols else None
        self.tables = main

    def pre_condition(self, pre_filter_sql: str | None) -> str:
        """The condition on row alias x that a pre-filter imposes ('' for none)."""
        if pre_filter_sql:
            if isinstance(self, WorldTable):
                return f"x.id IN ({self.qualified(pre_filter_sql)})"
            return f"x.id IN ({pre_filter_sql})"
        exclusion = getattr(self, "default_exclusion", None)
        return f"x.id NOT IN ({exclusion})" if exclusion else ""

    def other_width(self) -> int:
        """Embedded rows the store left out because they are narrower than its width."""
        if self.t is None:
            return 0
        row = self.conn.execute(f"SELECT value FROM {SCHEMA}._meta WHERE key = ?", (f"{self.t}:excluded_width",)).fetchone()
        return int(row[0]) if row and str(row[0]).isdigit() else 0

    def store(self) -> Store:
        return Store(self.vectors, self.tables, codes=self.codes, windows=self.windows,
                     fresh=self.fresh, times=self.times)

    def vectors_of(self, ids: list[str]) -> dict[str, np.ndarray]:
        low = self.store()
        prelude = ("WITH " + ", ".join(low.prelude) + " ") if low.prelude else ""
        out = {}
        for start in range(0, len(ids), 900):
            values = ",".join(f"({literal(i)})" for i in ids[start:start + 900])
            for identity, blob in self.conn.execute(
                    f"{prelude}SELECT i.column1, {low.vector_of('i.column1')} FROM (VALUES {values}) AS i"):
                if blob is not None:
                    out[identity] = np.frombuffer(blob, dtype=np.float32).copy()
        return out


def table_for(conn) -> str | None:
    """The serving table whose source is this connection's main database."""
    import os
    path = next((r[2] for r in conn.execute("PRAGMA database_list") if r[1] == "main"), None)
    if not path:
        return None
    try:
        row = conn.execute(f"SELECT key FROM {SCHEMA}._meta WHERE key LIKE '%:source' AND value = ?",
                           (os.path.abspath(path),)).fetchone()
    except Exception:
        return None
    return row[0].rsplit(":", 1)[0] if row else None


def score(conn, table: ServingTable, modifiers: dict, *, embed_fn, embed_doc_fn, config: dict,
          pre_filter_sql: str | None, token_resolver=None, diagnostics: dict | None = None) -> list[dict] | dict:
    """The vec_ops result: [{id, score, [_cols]}] best first, or {error}."""
    cfg = config or {}
    low = table.store()
    prelude = list(low.prelude)

    query_text = modifiers.get("similar")
    q = _unit(embed_fn(query_text)) if query_text else None
    like = modifiers.get("like")
    if like:
        members = table.vectors_of(list(like))
        if not members:
            return []
        c = _unit(np.mean(np.stack(list(members.values())), axis=0))
        q = c if q is None or c is None else _unit(0.5 * q + 0.5 * c)
    direction = None
    if modifiers.get("trajectory_from") and modifiers.get("trajectory_to"):
        doc = embed_doc_fn or embed_fn
        direction = _unit(np.squeeze(doc(modifiers["trajectory_to"])) - np.squeeze(doc(modifiers["trajectory_from"])))
    if q is None and direction is None:
        return {"error": "vec_ops: no similar: text and no centroid: or from:to: token provided"}
    negatives = [n for n in (_unit(embed_fn(t)) for t in (modifiers.get("unlike") or [])) if n is not None]

    limit = modifiers.get("limit")
    diverse = bool(modifiers.get("diverse"))
    half_life = None
    if modifiers.get("recent"):
        requested = modifiers.get("recent_days")
        half_life = float(cfg.get("vec:recent:half_life", 30) if requested is None else requested)
        if half_life <= 0:
            half_life = None

    plain = (q is not None and direction is None and not negatives and half_life is None
             and not pre_filter_sql and limit and not like and not isinstance(table, WorldTable))
    hidden = low.hidden()
    if plain:
        pool = min(int(limit) * 3, 10 ** 9) if diverse else int(limit)
        rows = [(r[1], float(r[2])) for r in conn.execute(table.store().nearest(_blob(q), pool))]
    else:
        def cond(*c):
            c = [x for x in c if x]
            return (" WHERE " + " AND ".join(c)) if c else ""
        pre = table.pre_condition(pre_filter_sql)
        vis = f"x.id NOT IN (SELECT id FROM sv_h)" if hidden else ""
        if hidden:
            prelude.append(f"sv_h AS MATERIALIZED ({hidden})")
        parts = [f"SELECT x.id AS id, x.v AS v FROM {table.vectors} AS x{cond(low.current('x'), pre, vis)}"]
        if table.fresh:
            parts.append(f"SELECT id, v FROM ({low.tail()}) AS x{cond(pre, vis)}")
        terms = []
        if q is not None:
            sim = f"(1 - vec_distance_l2(b.v, {_blob(q)}) * vec_distance_l2(b.v, {_blob(q)}) / 2)"
            if table.windows:
                prelude.append(f"sv_wb AS MATERIALIZED (SELECT w.id AS id, max(1 - vec_distance_l2(w.v, {_blob(q)}) "
                               f"* vec_distance_l2(w.v, {_blob(q)}) / 2) AS s FROM {table.windows} AS w"
                               f"{cond(low.current('w'))} GROUP BY w.id)")
                sim = f"coalesce((SELECT wb.s FROM sv_wb AS wb WHERE wb.id = b.id), {sim})"
            terms.append(sim)
        if direction is not None:
            sdir = f"(1 - vec_distance_l2(b.v, {_blob(direction)}) * vec_distance_l2(b.v, {_blob(direction)}) / 2)"
            # Without a query term the engine's query score is zero: 0.5 * 0 + 0.5 * dir.
            base = f"(0.5 * {terms[0]} + 0.5 * {sdir})" if terms else f"(0.5 * {sdir})"
        else:
            base = terms[0]
        if half_life is not None:
            stamp = (f"(SELECT CASE WHEN b.id IN (SELECT id FROM sv_stale) THEN "
                     f"(SELECT s.timestamp FROM _raw_chunks AS s WHERE s.id = b.id) ELSE m.ts END "
                     f"FROM {table.times} AS m WHERE m.id = b.id)" if table.times and table.fresh else
                     f"(SELECT m.ts FROM {table.times} AS m WHERE m.id = b.id)" if table.times else
                     "(SELECT s.timestamp FROM _raw_chunks AS s WHERE s.id = b.id)")
            # Only a positive number is an age; NULL, 0 or text leaves the row undecayed.
            known = f"(typeof({stamp}) IN ('integer', 'real') AND {stamp} > 0)"
            base = (f"(CASE WHEN {known} THEN {base} * "
                    f"pow(0.5, max(0.0, (unixepoch() - {stamp}) / 86400.0) / {half_life!r}) ELSE {base} END)")
        for n_ in negatives:
            base += f" - 0.5 * (1 - vec_distance_l2(b.v, {_blob(n_)}) * vec_distance_l2(b.v, {_blob(n_)}) / 2)"
        pool = (min(int(limit) * 3, 10 ** 9) if diverse else int(limit)) if limit else -1
        sql = (("WITH " + ", ".join(prelude) + " ") if prelude else "") + (
            f"SELECT b.id, {base} AS score FROM ({' UNION ALL '.join(parts)}) AS b "
            f"ORDER BY score DESC, b.id ASC LIMIT {pool}")
        rows = [(r[0], float(r[1])) for r in conn.execute(sql)]

    undated = 0
    if half_life is not None and rows:
        times = table.times or "(SELECT id, timestamp AS ts FROM _raw_chunks)"
        values = ",".join(f"({literal(i)})" for i, _ in rows)
        undated = conn.execute(
            f"SELECT count(*) FROM (VALUES {values}) AS r LEFT JOIN {times} AS m ON m.id = r.column1 "
            f"WHERE NOT (typeof(m.ts) IN ('integer', 'real') AND m.ts > 0) OR m.ts IS NULL").fetchone()[0]
    if diagnostics is not None:
        diagnostics["undated"] = undated
    threshold = modifiers.get("threshold")
    if threshold:
        rows = [r for r in rows if r[1] >= float(threshold)]

    results = rows
    vectors = None
    if diverse and len(rows) > 1:
        vectors = table.vectors_of([i for i, _ in rows])
    if diverse and len(rows) > 1:
        results = _mmr(rows, vectors, int(limit) if limit else len(rows), lam=0.7)
    else:
        results = rows[: int(limit)] if limit else rows
    out = [{"id": i, "score": s} for i, s in results]
    if token_resolver and modifiers.get("extra_tokens") and out:
        # Structural tokens annotate the rows returned (after MMR when diverse).
        if vectors is None:
            vectors = table.vectors_of([i for i, _ in results])
        cand = [i for i, _ in results if i in vectors]
        cand_vecs = np.stack([vectors[i] for i in cand]) if cand else np.zeros((0, 1), dtype=np.float32)
        extra: dict = {}
        for token in modifiers["extra_tokens"]:
            for pos, cols in (token_resolver(token, cand, cand_vecs, modifiers) or {}).items():
                extra.setdefault(cand[pos], {}).update(cols)
        for item in out:
            item.update(extra.get(item["id"], {}))
    return out


def _mmr(rows, vectors, k, lam=0.7):
    """MMR selection, as the engine's _mmr_select: exact duplicates collapsed,
    relevance normalised for the trade-off only, each pick keeps its score."""
    cand, vecs = [], []
    for i, s in rows:
        v = vectors.get(i)
        if v is None:
            continue
        if vecs and float(np.max(np.stack(vecs) @ v)) >= 0.999999:
            continue
        cand.append((i, s)); vecs.append(v)
    if not cand:
        return []
    V = np.stack(vecs)
    sims = V @ V.T
    rel = np.array([s for _, s in cand], dtype=np.float64)
    rn = (rel - rel.min()) / (rel.max() - rel.min() + 1e-9)
    chosen = [0]
    picked = np.zeros(len(cand), dtype=bool); picked[0] = True
    best_sim = sims[0].copy()
    for _ in range(k - 1):
        if picked.all():
            break
        score = lam * rn - (1 - lam) * best_sim
        score[picked] = -np.inf
        b = int(np.argmax(score))
        if score[b] == -np.inf:
            break
        chosen.append(b); picked[b] = True
        best_sim = np.maximum(best_sim, sims[b])
    return [cand[c] for c in chosen]


def register_vec_ops_sql(conn, table: ServingTable, embed_fn, cell_config: dict | None = None,
                         embed_doc_fn=None, token_resolver=None, coordinates: str | None = None,
                         default_pre_filter_sql: str | None = None):
    """Register vec_ops on conn, scored by SQL over the serving store. With
    coordinates (a world's object table), each row also carries cell_id and
    native_id; token_resolver=False refuses structural tokens."""
    from flex.retrieve.vec_ops import (_registered_token_names, _validate_modulation_tokens,
                                       parse_modifiers)
    cfg = cell_config or {}
    refuse_tokens = token_resolver is False
    if refuse_tokens:
        token_resolver = None
    elif token_resolver is None:
        try:
            from flex.retrieve.vec_ops import _TOKEN_RESOLVER as token_resolver  # noqa: N811
        except ImportError:
            token_resolver = None

    _OK, _DENY = 0, 1
    _READ = {19, 20, 21, 29, 31, 33}

    def _read_only(action, arg1, arg2, db_name, trigger_name):
        if action == 19:
            return _OK if arg1 in ("data_version", "table_info") else _DENY
        return _OK if action in _READ else _DENY

    def vec_ops_fn(*args):
        try:
            return _inner(*args)
        except Exception as error:  # the UDF returns errors as JSON, never raises
            return json.dumps({"error": f"vec_ops failed: {error}"})

    def _inner(*args):
        if not args:
            return json.dumps({"error": "vec_ops requires at least 1 arg: token string"})
        if len(args) >= 2 and args[0] == "_raw_chunks":
            # Legacy form: (table, raw query text, modifiers, pre-filter). The text
            # is taken verbatim, never parsed as tokens.
            token_str = args[2] if len(args) > 2 and args[2] else ""
            pre = args[3] if len(args) > 3 else None
            legacy_text = args[1]
        else:
            token_str, pre = args[0], (args[1] if len(args) > 1 else None)
            legacy_text = None
        if pre is None:
            pre = default_pre_filter_sql
        problem = _validate_modulation_tokens(token_str, _registered_token_names()) if token_str else None
        if problem is not None:
            return json.dumps(problem)
        modifiers = parse_modifiers(token_str, extra_boundaries=_registered_token_names()) if token_str else {}
        if legacy_text is not None:
            modifiers["similar"] = legacy_text
        limit = modifiers.get("limit")
        if refuse_tokens and modifiers.get("extra_tokens"):
            return json.dumps({"error": "vec_ops: structural enrichment tokens are not defined for this retrieval world",
                               "unrecognized_tokens": list(modifiers["extra_tokens"])})
        if modifiers.get("diverse") and not limit:
            return json.dumps({"error": "vec_ops: diverse selects from a pool; bound it with pool:N"})
        if modifiers.get("extra_tokens"):
            from flex.limits import declared
            structure_max = declared("FLEX_STRUCTURE_MAX_CANDIDATES")
            if structure_max and (not limit or int(limit) > structure_max):
                tokens = ", ".join(modifiers["extra_tokens"])
                return json.dumps({"error": (
                    f"vec_ops: {tokens} would compare {limit or 'every'} candidates pairwise; "
                    f"FLEX_STRUCTURE_MAX_CANDIDATES is {structure_max}. Bound the set with pool:N.")})
        conn.set_authorizer(_read_only)
        try:
            diagnostics: dict = {}
            result = score(conn, table, modifiers, embed_fn=embed_fn, embed_doc_fn=embed_doc_fn,
                           config=cfg, pre_filter_sql=pre, token_resolver=token_resolver,
                           diagnostics=diagnostics)
            hidden_sql = table.store().hidden()
            hidden = conn.execute(f"SELECT count(*) FROM ({hidden_sql})").fetchone()[0] if hidden_sql else 0
            if coordinates and not isinstance(result, dict) and result:
                coord = table.resolve([item["id"] for item in result])
                for item in result:
                    if item["id"] not in coord:
                        return json.dumps({"error": "vec_ops: retrieval world result has no native coordinate"})
                    item["id"], item["cell_id"], item["native_id"] = coord[item["id"]]
        finally:
            conn.set_authorizer(None)
        if isinstance(result, dict):
            return json.dumps(result)
        notices = []
        other_width = table.other_width() if hasattr(table, "other_width") else 0
        if other_width:
            notices.append(f"{other_width} embedded row(s) of another vector width are not in the vector "
                           f"index and cannot appear in these results")
        if hidden:
            notices.append(f"{hidden} chunk(s) in hidden sessions are excluded by the cell's visibility policy")
        if diagnostics.get("undated"):
            notices.append(f"temporal decay left {diagnostics['undated']} candidate(s) undecayed: "
                           f"their timestamp is missing or unreadable")
        if notices:
            notice = json.dumps(notices)
            for item in result:
                item["_notices"] = notice
        return json.dumps(result)

    conn.create_function("vec_ops", -1, vec_ops_fn)


def attach(conn, store_path: str) -> ServingTable | None:
    """Load sqlite-vec, attach the store, and return the cell's serving table, or None."""
    from flex.retrieve import sqlvec
    sqlvec.load(conn)
    sqlvec.attach_serving(conn, store_path, SCHEMA)
    name = table_for(conn)
    if not name:
        conn.execute(f"DETACH DATABASE {SCHEMA}")
        return None
    return ServingTable(conn, name)


class WorldTable(ServingTable):
    """A named retrieval world's members read as one table.

    Rows carry a member-qualified id ('<k>:<native id>'), so scoring never joins
    the world's object table; only the rows a query returns are mapped to world
    ids. Each member contributes its serving table, its rows newer than the store
    (from its change log) and its window rows. The members must share one
    embedding contract, every member chunk must be embedded, and each serving
    table must be current to its member's generation or covered by its log.
    """

    def __init__(self, conn, members, objects_table: str):
        self.conn = conn
        self.t = None
        self.tables = set()
        self.ids = self.codes = self.fresh = None
        self.objects_table = objects_table
        self.members = []
        contracts, parts, windows, times = set(), [], [], []
        names = {r[0] for r in conn.execute(f"SELECT name FROM {SCHEMA}.sqlite_schema")}
        for k, member in enumerate(members):
            t = member.cell_name.replace("-", "_")
            if t not in names:
                raise RuntimeError(f"retrieval world semantic unavailable: {member.cell_name} has no serving table")
            alias = '"' + member.schema_alias.replace('"', '""') + '"'
            if conn.execute(f"SELECT 1 FROM {alias}._raw_chunks WHERE embedding IS NULL "
                            f"AND content IS NOT NULL LIMIT 1").fetchone():
                raise RuntimeError(f"retrieval world semantic unavailable: {member.cell_name} embedding "
                                   f"coverage is incomplete")
            row = conn.execute(f"SELECT value FROM {SCHEMA}._meta WHERE key = ?", (f"{t}:contract",)).fetchone()
            contracts.add(row[0] if row else None)
            seen = conn.execute(f"SELECT value FROM {SCHEMA}._meta WHERE key = ?", (f"{t}:generation",)).fetchone()
            try:
                gen = conn.execute(f"SELECT generation FROM {alias}._vector_generations "
                                   f"WHERE relation = '_raw_chunks'").fetchone()
            except sqlite3.OperationalError:
                gen = None   # no generation counter: completeness is checked by count below
            id_cols = {r[1] for r in conn.execute(f'PRAGMA {SCHEMA}.table_info("{t}_ids")')}
            has_log = conn.execute(f"SELECT 1 FROM {alias}.sqlite_schema WHERE name = '_vector_changes'").fetchone()
            tag = literal(f"{k}:")
            if "rid" in id_cols and has_log and seen:
                ch = (f"(SELECT rid FROM {alias}._vector_changes WHERE relation = '_raw_chunks' "
                      f"AND generation > {int(seen[0])})")
                stale = (f'(SELECT id FROM {SCHEMA}."{t}_ids" WHERE rid IN {ch} '
                         f"UNION SELECT c.id FROM {alias}._raw_chunks AS c WHERE c.rowid IN {ch})")
                parts.append(f'SELECT {tag} || x.id AS id, x.v AS v FROM {SCHEMA}."{t}" AS x WHERE x.id NOT IN {stale}')
                parts.append(f"SELECT {tag} || c.id AS id, vec_normalize(vec_slice(c.embedding, 0, 256)) AS v "
                             f"FROM {alias}._raw_chunks AS c WHERE c.rowid IN {ch} AND c.embedding IS NOT NULL")
                win_cond = f" WHERE w.id NOT IN {stale}"
            elif (seen and gen and int(seen[0]) == int(gen[0])) or (gen is None and conn.execute(
                    f'SELECT (SELECT count(*) FROM {SCHEMA}."{t}") = '
                    f"(SELECT count(*) FROM {alias}._raw_chunks WHERE embedding IS NOT NULL)").fetchone()[0]):
                parts.append(f'SELECT {tag} || x.id AS id, x.v AS v FROM {SCHEMA}."{t}" AS x')
                win_cond = ""
            else:
                raise RuntimeError(f"retrieval world semantic unavailable: {member.cell_name} serving table "
                                   f"is behind its source and has no change log to read the rest from")
            if f"{t}_win" in names:
                windows.append(f'SELECT {tag} || w.id AS id, w.w AS w, w.v AS v FROM {SCHEMA}."{t}_win" AS w{win_cond}')
            times.append(f"SELECT {tag} || c.id AS id, c.timestamp AS ts FROM {alias}._raw_chunks AS c")
            self.members.append((member.cell_id, f"{k}:", t, alias))
        if len(contracts) != 1 or None in contracts:
            raise RuntimeError("retrieval world semantic unavailable: member vector contracts are incompatible")
        self.contract = contracts.pop()
        self.vectors = "(" + " UNION ALL ".join(parts) + ")"
        self.times = "(" + " UNION ALL ".join(times) + ")"
        self.windows = ("(" + " UNION ALL ".join(windows) + ")") if windows else None

    def qualified(self, world_ids_sql: str) -> str:
        """Member-qualified ids of the world ids a SQL statement selects."""
        case = " ".join(f"WHEN {literal(m[0])} THEN {literal(m[1])}" for m in self.members)
        return (f"SELECT (CASE o.cell_id {case} END) || o.native_id FROM temp.{self.objects_table} AS o "
                f"WHERE o.object_kind = 'chunk' AND o.id IN ({world_ids_sql})")

    def vectors_of(self, ids: list[str]) -> dict:
        """Vectors by member-qualified id; world ids (as in centroid:) are mapped first.
        Each lookup goes to the member's serving table by native id, then to the
        member's source for a row newer than the store."""
        import re
        by_tag = {m[1]: m for m in self.members}
        qualified = {}
        world_ids = [i for i in ids if not re.match(r"^\d+:", str(i))]
        if world_ids:
            values = ",".join(f"({literal(i)})" for i in world_ids)
            for wid, cid, native in self.conn.execute(
                    f"SELECT o.id, o.cell_id, o.native_id FROM temp.{self.objects_table} AS o "
                    f"WHERE o.object_kind = 'chunk' AND o.id IN (VALUES {values})"):
                tag = next(m[1] for m in self.members if m[0] == cid)
                qualified[wid] = tag + native
        for i in ids:
            qualified.setdefault(i, i)
        out = {}
        for original, q in qualified.items():
            tag, _, native = q.partition(":")
            member = by_tag.get(tag + ":")
            if member is None:
                continue
            _, _, t, alias = member
            row = self.conn.execute(f'SELECT v FROM {SCHEMA}."{t}" WHERE id = ?', (native,)).fetchone()
            if row is None:
                row = self.conn.execute(f"SELECT vec_normalize(vec_slice(embedding, 0, 256)) FROM {alias}._raw_chunks "
                                        f"WHERE id = ? AND embedding IS NOT NULL", (native,)).fetchone()
            if row is not None and row[0] is not None:
                out[original] = np.frombuffer(row[0], dtype=np.float32).copy()
        return out

    def resolve(self, qualified_ids: list[str]) -> dict:
        """Member-qualified id -> (world id, cell id, native id)."""
        tags = {m[1]: m[0] for m in self.members}
        out = {}
        for q in qualified_ids:
            tag, _, native = q.partition(":")
            cid = tags.get(tag + ":")
            row = self.conn.execute(f"SELECT id FROM temp.{self.objects_table} WHERE object_kind = 'chunk' "
                                    f"AND cell_id = ? AND native_id = ?", (cid, native)).fetchone()
            if row:
                out[q] = (row[0], cid, native)
        return out


def register_world_vec_ops_sql(conn, members, store_path: str, embed_fn, cell_config=None, embed_doc_fn=None):
    """vec_ops for a named retrieval world, scored by SQL over its members' serving tables."""
    from flex.meta import RETRIEVAL_WORLD_OBJECTS
    from flex.retrieve import sqlvec
    sqlvec.load(conn)
    sqlvec.attach_serving(conn, store_path, SCHEMA)
    world = WorldTable(conn, tuple(members), RETRIEVAL_WORLD_OBJECTS)
    from flex.meta import RETRIEVAL_WORLD_DEFAULT_EXCLUSIONS
    world.default_exclusion = world.qualified(
        f"SELECT x.id FROM temp.{RETRIEVAL_WORLD_DEFAULT_EXCLUSIONS} AS x WHERE x.object_kind = 'chunk'")
    register_vec_ops_sql(conn, world, embed_fn, cell_config, embed_doc_fn=embed_doc_fn, token_resolver=False,
                         coordinates=RETRIEVAL_WORLD_OBJECTS)
    model, _, dim = world.contract.partition("/")
    return {"model": model, "store_dim": dim, "serve_dim": dim}


class OwnEmbeddings(ServingTable):
    """A cell the serving store does not cover, scored from its own embeddings.

    Rows are _raw_chunks.embedding sliced to the cell's serving width and
    normalised per row, in the same statement; windows come from the cell's
    _raw_chunk_windows. The source is current by construction, so there is no
    tail to read and no codes table.
    """

    def __init__(self, conn, serve_dim: int):
        self.conn = conn
        self.t = None
        self.tables = {r[0] for r in conn.execute("SELECT name FROM main.sqlite_schema")}
        d = int(serve_dim)
        self.vectors = (f"(SELECT id, vec_normalize(vec_slice(embedding, 0, {d})) AS v FROM main._raw_chunks "
                        f"WHERE embedding IS NOT NULL AND length(embedding) >= {4 * d})")
        self.windows = (f"(SELECT chunk_id AS id, window_index AS w, vec_normalize(vec_slice(embedding, 0, {d})) AS v "
                        f"FROM main._raw_chunk_windows WHERE length(embedding) >= {4 * d})"
                        if "_raw_chunk_windows" in self.tables else None)
        self.times = "(SELECT id, timestamp AS ts FROM main._raw_chunks)"
        self.ids = self.codes = self.fresh = None
        self._width = d

    def other_width(self) -> int:
        return self.conn.execute("SELECT count(*) FROM main._raw_chunks WHERE embedding IS NOT NULL "
                                 f"AND length(embedding) < {4 * self._width}").fetchone()[0]


def own_embeddings(conn) -> OwnEmbeddings | None:
    """sqlite-vec loaded and the cell's own embeddings as its serving rows, or None."""
    from flex.retrieve import sqlvec
    from flex.retrieve.embeddings import _serve_dim
    tables = {r[0] for r in conn.execute("SELECT name FROM main.sqlite_schema")}
    if "_raw_chunks" not in tables:
        return None
    try:
        conn.execute("SELECT vec_version()")
    except Exception:
        sqlvec.load(conn)
    return OwnEmbeddings(conn, int(_serve_dim(conn) or 128))


def register_for_cell(conn, store_path: str | None = None) -> bool:
    """Make vec_ops on conn score by SQL: over the store's table for this cell when
    the store holds one, else over the cell's own embeddings. False when the cell
    has no usable vector space (no embeddings, or no embedder for its model)."""
    from pathlib import Path
    from flex.engine import _query_embedder_for, _read_vec_config
    from flex.retrieve.embeddings import _serve_dim, active_model
    if store_path is None:
        from flex.registry import resolve_cell
        found = resolve_cell("v256")
        store_path = str(found) if found is not None else None
    table = attach(conn, store_path) if store_path and Path(store_path).is_file() else None
    if table is None:
        table = own_embeddings(conn)
    if table is None:
        return False
    embed_query, embed_doc = _query_embedder_for(active_model(conn), int(_serve_dim(conn) or 128))
    if not embed_query:
        return False
    register_vec_ops_sql(conn, table, embed_query, _read_vec_config(conn), embed_doc_fn=embed_doc)
    from flex.retrieve import question
    if question.available():
        question.register(conn)
    return True
