"""vec_ops() and keyword() as SQL over the store views, for the flexSQL launcher.

An agent writes the short forms, in a table-source position:

    FROM vec_ops('similar:auth suppress:jwt decay:7 pool:10') v
    FROM vec_ops('similar:auth', 'SELECT id FROM chunks WHERE ...') v
    FROM keyword('install presets', 'SELECT ...') k

This module rewrites each call into a sub-select over the store views a door
creates (serving_rows, serving_windows, serving_hidden), written with the adopted
extensions' own functions only (sqlite-vec, sqlite-ai's llm_embed_generate). The
result is the SQL an agent could have written by hand; nothing in it needs the
engine, so every door answers alike. Tokens stack as terms of one expression:

    similar:TEXT          1 - d(q)^2/2, a long chunk by its best window
    centroid:id1,id2      the unit mean of those chunks' vectors (blended with similar:)
    from:A to:B           0.5 * similar + 0.5 * the cosine with the unit direction B - A
    suppress:TEXT         minus 0.5 * the similarity to TEXT, each token its own term
                          (every term takes a long chunk by its own best window)
    decay[:N]             times 0.5^(age/N days); a row without a timestamp is left undecayed
    pool:N                at most N rows

Forms that select over the result set (diverse, dedup, structural tokens) are post
steps and are refused here: Unsupported names the step. A form that is not a
string literal cannot be compiled before the statement runs and is refused too.

A saved query may also write the words as literals and :parameters joined with ||:

    keyword(:query, '...')      vec_ops('similar:' || :question || ' pool:10', '...')

expand() is given the values the launcher binds. A value is only ever the text of similar:,
suppress:, from: or to: (or keyword()'s term): it is put in after the tokens are read, so
"pool:500" in a question is searched as words.

Standard library only: the launcher loads this file by path with a plain Python.
"""

from __future__ import annotations

import re

DIMENSIONS = 256
DEFAULT_HALF_LIFE = 30.0
# A scope of at most this many ids looks up its windows; a wider one scores every window and tests
# the scope after. It changes the time only, never the answer. Measured warm,
# 82,000 windows take 0.1 s untested and 0.18 s tested: lookups take 0.03 s for 5,000 ids, 0.11 s for
# 20,000 and 0.35 s for 60,000.
WINDOW_LOOKUPS = 20000


class Unsupported(Exception):
    """A form this compiler does not turn into SQL."""


def literal(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


# -- scanning SQL text -------------------------------------------------------

def mask(sql: str) -> str:
    """sql with string contents and comments blanked, the same length, so patterns and
    parentheses can be found without matching inside either."""
    out, i, n = [], 0, len(sql)
    while i < n:
        c = sql[i]
        if c == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    break
                j += 1
            out.append("'" + " " * (j - i - 1) + ("'" if j < n else ""))
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j < 0 else j
            out.append(" " * (j - i))
            i = j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out.append(" " * (j - i))
            i = j
        else:
            out.append(c)
            i += 1
    return "".join(out)


def split_args(inner: str, masked: str) -> list[str]:
    """The top-level comma-separated arguments of a call's text (masked gives the structure)."""
    args, depth, start = [], 0, 0
    for i, c in enumerate(masked):
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        elif c == "," and depth == 0:
            args.append(inner[start:i].strip())
            start = i + 1
    tail = inner[start:].strip()
    if tail or args:
        args.append(tail)
    return args


def string_literal(arg: str) -> str | None:
    """The value of a single SQL string literal, or None when the argument is anything else."""
    a = arg.strip()
    if len(a) >= 2 and a[0] == "'" and a[-1] == "'" and "'" not in a[1:-1].replace("''", ""):
        return a[1:-1].replace("''", "'")
    return None


def find_calls(sql: str, name: str, anywhere: bool = False) -> list[tuple[int, int, list[str]]]:
    """(start, end, arguments) of each name(...) in a table-source position (after FROM, JOIN or a comma), or anywhere."""
    masked = mask(sql)
    calls = []
    for m in re.finditer(r"\b" + re.escape(name) + r"\s*\(", masked, re.IGNORECASE):
        before = masked[:m.start()].rstrip().upper()
        if not (anywhere or before.endswith("FROM") or before.endswith("JOIN") or before.endswith(",")):
            continue
        depth, i = 0, m.end() - 1
        while i < len(masked):
            if masked[i] == "(":
                depth += 1
            elif masked[i] == ")":
                depth -= 1
                if depth == 0:
                    break
            i += 1
        else:
            raise Unsupported(f"{name}(: the parenthesis is not closed")
        inner_start = m.end()
        calls.append((m.start(), i + 1, split_args(sql[inner_start:i], masked[inner_start:i])))
    return calls


# -- the token grammar -------------------------------------------------------

_CORE = r"decay:|suppress:|centroid:|pool:|from:|similar:"
_BARE = ("diverse", "decay", "recent")


def token_text(text: str) -> str:
    """A vec_ops() string ready to be read, on both doors: line breaks are spaces, so a question may
    be a paragraph, and the older names of the tokens become the present ones where they are tokens."""
    s = re.sub(r"\s+", " ", text or "").replace("unlike:", "suppress:")
    s = re.sub(r"(?<![\w:])like:(?=\S)", "centroid:", s)
    s = re.sub(r"\blimit:(?=\d)", "pool:", s)
    return re.sub(r"\brecent:(?=\d)", "decay:", s)


def text_end(reserved=()) -> str:
    """The lookahead that ends a similar:, suppress: or from: to: text, on both doors.

    reserved are the names of structural tokens. They, and diverse, decay and recent, are also
    ordinary words: a bare one is a token only when nothing but other tokens follows it, up to the
    end of the string or the next token with a colon; anywhere else it is part of the text."""
    names = "|".join(re.escape(n) for n in sorted(set(reserved)) if n)
    bare = "|".join(_BARE) + ("|" + names if names else "")
    colon = "similar|suppress|centroid|pool|from|to|decay" + ("|" + names if names else "")
    follows = rf"(?=(?:\s+(?:{bare}))*(?:\s+(?:{colon}):|\s*$))"
    named = rf"|(?:{names}):" if names else ""
    return rf"(?=\s+(?:{_CORE}{named}|(?:{bare}){follows})|\s*$)"


def parse_tokens(text: str, reserved=(), values=()) -> dict:
    """The modulation tokens of a vec_ops() string; the grammar of the engine's parser.

    reserved names structural tokens a host registers (the engine's query modules): they
    end a text span, as in the engine, and land in "extra", which this compiler refuses.
    values are the parameter texts that text's placeholders stand for."""
    out = {"similar": None, "suppress": [], "centroid": None, "from": None, "to": None,
           "decay": False, "decay_days": None, "pool": None, "diverse": False, "extra": []}
    s = token_text(text)
    boundary = text_end(reserved)
    m = re.search(r"similar:(.*?)" + boundary, s)
    if m:
        out["similar"] = m.group(1).strip()
        s = s[:m.start()] + s[m.end():]
    spans = list(re.finditer(r"suppress:(.*?)" + boundary, s))
    for sp in spans:
        if sp.group(1).strip():
            out["suppress"].append(sp.group(1).strip())
    for sp in reversed(spans):
        s = s[:sp.start()] + s[sp.end():]
    m = re.search(r"from:(.*?)\s+to:(.*?)" + boundary, s)
    if m:
        out["from"], out["to"] = m.group(1).strip(), m.group(2).strip()
        s = s[:m.start()] + s[m.end():]
    for token in s.strip().split():
        if token == "diverse":
            out["diverse"] = True
        elif token in ("decay", "recent"):
            out["decay"] = True
        elif token.startswith("decay:"):
            out["decay"] = True
            try:
                out["decay_days"] = float(token.split(":", 1)[1])
            except ValueError:
                out["decay_days"] = None
        elif token.startswith("suppress:"):
            out["suppress"].append(token.split(":", 1)[1])
        elif token.startswith("pool:"):
            try:
                out["pool"] = int(token.split(":", 1)[1])
            except ValueError:
                pass
        elif token.startswith("centroid:"):
            out["centroid"] = [i for i in token.split(":", 1)[1].split(",") if i]
        else:
            out["extra"].append(token)
    if values:
        _fill(out, values)
    return out


# A parameter stands in the token string as a placeholder while the tokens are read, so its
# value is never read as a token. No command line or header can carry the NUL it is made of.
# It begins with a letter because a token name ends the text before it only when one follows.
_PLACEHOLDER = re.compile("p\x00([0-9]+)\x00")


def _fill(out: dict, values) -> None:
    """Put the parameter values into the text spans; refuse one that stands anywhere else."""
    used = []

    def fill(text):
        if text is None:
            return None
        used.extend(_PLACEHOLDER.findall(text))
        return _PLACEHOLDER.sub(lambda m: values[int(m.group(1))], text).strip()

    for key in ("similar", "from", "to"):
        out[key] = fill(out[key])
    out["suppress"] = [fill(s) for s in out["suppress"]]
    if len(used) != len(values):
        raise Unsupported("a parameter can only be the text of similar:, suppress:, from: or to:")


def parameter_text(arg: str, params: dict) -> tuple[str, list[str]] | None:
    """An argument made of string literals and :parameters joined with ||, as (template,
    values) with a placeholder for each parameter; None when it is anything else."""
    masked = mask(arg)
    cuts = [m.start() for m in re.finditer(r"\|\|", masked)]
    template, values = [], []
    for start, end in zip([0] + [c + 2 for c in cuts], cuts + [len(arg)]):
        piece = arg[start:end].strip()
        name = re.fullmatch(r":([A-Za-z_]\w*)", piece)
        if name is None:
            text = string_literal(piece)
            if text is None:
                return None
            template.append(text.replace("\x00", ""))
            continue
        value = params.get(name.group(1))
        # NULL is how a saved query's key=value leaves a parameter unset.
        if value is None or value == "NULL" or not str(value).strip():
            raise Unsupported(f"the words must be a string literal or a set parameter; {piece} is not set")
        template.append(f"p\x00{len(values)}\x00")
        values.append(str(value).replace("\x00", ""))
    return "".join(template), values


# -- vec_ops() ----------------------------------------------------------------

def _sim(alias: str, vector: str) -> str:
    return f"(1 - vec_distance_l2({alias}.v, {vector}) * vec_distance_l2({alias}.v, {vector}) / 2)"


def _embed(text: str, width: int, prefix: str) -> str:
    return f"vec_normalize(vec_slice(llm_embed_generate({literal(prefix + text)}), 0, {int(width)}))"


def _centroid(ids: list[str]) -> str:
    # The ids are a constant list on serving_rows itself: a lookup correlated to a list of ids is not
    # pushed into the view's branches, and read every row of a large database for each id.
    values = ", ".join(literal(i) for i in ids)
    return ("(WITH RECURSIVE m(n, v) AS MATERIALIZED (SELECT row_number() OVER (), v FROM serving_rows "
            f"WHERE id IN ({values}) AND v IS NOT NULL), "
            "f(n, acc) AS (SELECT n, v FROM m WHERE n = 1 "
            "UNION ALL SELECT s.n, vec_add(f.acc, s.v) FROM f JOIN m AS s ON s.n = f.n + 1) "
            "SELECT vec_normalize(acc) FROM f ORDER BY n DESC LIMIT 1)")


def _is_plain(t: dict) -> bool:
    """A plain top-k: one similar: term, a pool and no modulation."""
    return (t["similar"] is not None and bool(t["pool"] and t["pool"] > 0)
            and not t["centroid"] and not t["suppress"] and not t["decay"] and t["from"] is None)


# The length of the query's quantization error, rounded up (see store_sql.query_error): the code of a
# component c stands for (c + 0.5) / 255, and the table's largest stored error e is measured the same
# way, so a row can be left out when d8 - e - eq exceeds the k-th exact distance. A table that does
# not know its largest error (serving_codes.e is NULL) uses the worst case, 32/255.
_QUERY_ERROR = ("(vec_distance_l2(q0.v, vec_f32((SELECT json_group_array((c.value + 0.5) / 255.0) "
                "FROM (SELECT value FROM vec_each(vec_int8(q0.b)) ORDER BY rowid) AS c))) * 1.00001 + 0.000002)")


def _compile_coded(vector: str, k: int, pool: int = 200) -> str:
    """The k nearest rows by the int8 codes: rank the codes, score a small pool exactly for the
    k-th distance, then score exactly every row whose code could still be that close. Equal to
    the full scan, and reads a quarter of the bytes. serving_codes.e is the table's largest quantization error where the store knows it. Windowed chunks score by their best window."""
    pool = max(pool, 4 * k)
    sim = lambda a, v="q.v": f"(1 - vec_distance_l2({a}.v, {v}) * vec_distance_l2({a}.v, {v}) / 2)"
    return (f"WITH q0 AS MATERIALIZED (SELECT v, vec_quantize_int8(vec_add(v, v), 'unit') AS b FROM (SELECT {vector} AS v)), "
            f"q AS MATERIALIZED (SELECT v, b, {_QUERY_ERROR} AS eq, (SELECT e FROM serving_codes LIMIT 1) AS me FROM q0), "
            f"wb AS MATERIALIZED (SELECT w.id AS id, max{sim('w')} AS s FROM serving_windows AS w CROSS JOIN q GROUP BY w.id), "
            "c AS MATERIALIZED (SELECT k.n AS n, vec_distance_l2(vec_int8(k.q), vec_int8(q.b)) / 255.0 AS d8 FROM serving_codes AS k, q), "
            "seed AS MATERIALIZED (SELECT vec_distance_l2(k.v, q.v) AS d FROM serving_codes AS k, q "
            f"WHERE k.n IN (SELECT n FROM c ORDER BY d8 LIMIT {pool}) AND k.live ORDER BY d LIMIT {k}), "
            "cand AS MATERIALIZED (SELECT n FROM c WHERE n < 0 OR d8 - coalesce((SELECT me + eq FROM q), 32 / 255.0) <= (SELECT max(d) FROM seed) + 0.000001 "
            f"OR (SELECT count(*) FROM seed) < {k} OR (SELECT instr(b, x'7f') OR instr(b, x'80') FROM q)) "
            f"SELECT id, score FROM (SELECT k.id AS id, {sim('k')} AS score FROM serving_codes AS k, q "
            "WHERE k.n IN (SELECT n FROM cand) AND k.live UNION ALL SELECT id, s FROM wb) "
            f"ORDER BY score DESC, id LIMIT {k}")


def _compile_scoped(vector: str, k: int, prefilter: str, pool: int = 200) -> str:
    """The k nearest rows of a scope: the bound of _compile_coded over the scope's codes only.

    The scope's ids reach their codes by index (serving_ids); a small pool scored exactly gives the
    k-th distance, and only rows whose code could be that close are read in full precision. A row
    embedded since the store has no stored code, so it is always scored. A windowed chunk scores by
    its best window: in a wide scope, only the chunks with a window that close are looked for in it.
    Repeated ids in the scope are harmless, as every read is by IN."""
    pool = max(pool, 4 * k)
    return (f"WITH q0 AS MATERIALIZED (SELECT v, vec_quantize_int8(vec_add(v, v), 'unit') AS b FROM (SELECT {vector} AS v)), "
            f"q AS MATERIALIZED (SELECT v, b, {_QUERY_ERROR} AS eq, (SELECT e FROM serving_codes LIMIT 1) AS me FROM q0), "
            f"m AS MATERIALIZED (SELECT s.id AS id FROM ({prefilter}) AS s), "
            "f AS MATERIALIZED (SELECT n, id FROM serving_codes WHERE n < 0), "
            "c AS MATERIALIZED (SELECT i.n AS n, vec_distance_l2(vec_int8(i.q), vec_int8(q.b)) / 255.0 AS d8 "
            "FROM m CROSS JOIN serving_ids AS i ON i.id = m.id CROSS JOIN q), "
            "seed AS MATERIALIZED (SELECT vec_distance_l2(k.v, q.v) AS d FROM serving_codes AS k, q "
            f"WHERE k.n IN (SELECT n FROM c ORDER BY d8 LIMIT {pool}) AND k.live ORDER BY d LIMIT {k}), "
            # The k-th distance; without k rows to set it, or with a clamped query code, nothing is left out.
            f"u AS MATERIALIZED (SELECT CASE WHEN count(*) < {k} OR (SELECT instr(b, x'7f') OR instr(b, x'80') FROM q) "
            "THEN 9.0 ELSE max(d) END + 0.000001 AS d FROM seed), "
            "cand AS MATERIALIZED (SELECT n FROM c WHERE d8 - coalesce((SELECT me + eq FROM q), 32 / 255.0) <= (SELECT d FROM u) "
            "UNION ALL SELECT f.n FROM m CROSS JOIN f ON f.id = m.id), "
            "near AS MATERIALIZED (SELECT w.id AS id FROM serving_window_vectors AS w CROSS JOIN q "
            "WHERE vec_distance_l2(w.v, q.v) <= (SELECT d FROM u)), "
            f"ws AS MATERIALIZED (SELECT id FROM m WHERE (SELECT count(*) FROM m) <= {WINDOW_LOOKUPS} OR id IN (SELECT id FROM near)) "
            f"SELECT id, score FROM (SELECT k.id AS id, {_sim('k', 'q.v')} AS score FROM serving_codes AS k, q "
            "WHERE k.n IN (SELECT n FROM cand) AND k.live "
            f"UNION ALL SELECT w.id, max{_sim('w', 'q.v')} FROM serving_windows AS w CROSS JOIN q "
            "WHERE w.id IN (SELECT id FROM ws) GROUP BY w.id) "
            f"ORDER BY score DESC, id LIMIT {k}")


def compile_vec_ops(token_text: str, prefilter: str | None = None, *, width: int = DIMENSIONS,
                    half_life: float = DEFAULT_HALF_LIFE, reserved=(), values=(), shaped=False, embed=_embed) -> str:
    """One SELECT of (id, score), best first, for a vec_ops() string and optional pre-filter SQL.

    For diverse, which the host chooses from these rows, they are the three times pool: best.

    shaped says the host computes the string's registered tokens over these rows itself.
    embed(text, width, prefix) writes a text's vector as SQL; the default embeds it inside the statement."""
    t = parse_tokens(token_text, reserved, values)
    if t["diverse"]:
        if not shaped:
            raise Unsupported("diverse selects over the returned rows, which this caller does not do")
        if not t["pool"] or t["pool"] < 1:
            raise Unsupported("diverse needs the number of rows to choose: add pool:10")
        t["pool"] *= 3
    if t["extra"] and not shaped:
        raise Unsupported("the token " + ", ".join(t["extra"][:3]) + " is not a store-view form")
    if t["similar"] is None and not t["centroid"] and t["from"] is None:
        raise Unsupported("vec_ops needs similar:, centroid: or from: and to:")

    cols, scored = [], t["similar"] is not None or bool(t["centroid"])
    if t["similar"] is not None:
        cols.append(("v", embed(t["similar"], width, "search_query: ")))
    if t["centroid"]:
        c = _centroid(t["centroid"])
        if t["similar"] is not None:
            cols[0] = ("v", f"vec_normalize(vec_add({cols[0][1]}, {c}))")
        else:
            cols.append(("v", c))
    if t["from"] is not None and t["to"] is not None:
        cols.append(("d", "vec_normalize(vec_sub(" + embed(t["to"], width, "search_document: ")
                     + ", " + embed(t["from"], width, "search_document: ") + "))"))
    for k, text in enumerate(t["suppress"]):
        cols.append((f"n{k}", embed(text, width, "search_query: ")))
    q = ", ".join(f"{expr} AS {name}" for name, expr in cols)

    if _is_plain(t):
        return (_compile_scoped(cols[0][1], t["pool"], prefilter) if prefilter
                else _compile_coded(cols[0][1], t["pool"]))

    ctes = [f"q AS MATERIALIZED (SELECT {q})"]
    if prefilter:
        # The scope is read first: its ids are materialized once, and the rows, the windows and the
        # scores below are those of the scoped ids only. No DISTINCT: IN needs none, and it would make
        # SQLite walk the scope's whole table in id order, however narrow the scope.
        ctes.append(f"m AS MATERIALIZED (SELECT s.id AS id FROM ({prefilter}) AS s)")
    # A long chunk takes its best window for each term by itself, as the algebra scores it.
    best = ", ".join(f"max{_sim('w', 'q.' + name)} AS {name}" for name, _ in cols)
    term = lambda name: f"coalesce(wb.{name}, {_sim('r', 'q.' + name)})"
    similarity = term("v") if scored else None
    best = f"SELECT w.id AS id, {best} FROM serving_windows AS w CROSS JOIN q"
    if prefilter:
        # One of the two reads runs: the scope's windows by id, or every window for a wide scope.
        # The size is a row the second read starts from; as a condition on it, SQLite reads
        # every window first and then drops them.
        size = "(SELECT count(*) FROM m)"
        best = (f"{best} WHERE {size} <= {WINDOW_LOOKUPS} AND w.id IN (SELECT id FROM m) GROUP BY w.id "
                f"UNION ALL {best.replace('FROM ', f'FROM (SELECT 1 WHERE {size} > {WINDOW_LOOKUPS}) AS wide CROSS JOIN ', 1)} GROUP BY w.id")
    else:
        best += " GROUP BY w.id"
    ctes.append(f"wb AS MATERIALIZED ({best})")
    if t["from"] is not None:
        sdir = term("d")
        base = f"(0.5 * {similarity} + 0.5 * {sdir})" if scored else f"(0.5 * {sdir})"
    else:
        base = similarity
    if t["decay"]:
        days = t["decay_days"] if t["decay_days"] and t["decay_days"] > 0 else (None if t["decay_days"] == 0 else half_life)
        if days:
            base = (f"(CASE WHEN typeof(r.ts) IN ('integer', 'real') AND r.ts > 0 THEN {base} * "
                    f"pow(0.5, max(0.0, (unixepoch() - r.ts) / 86400.0) / {float(days)!r}) ELSE {base} END)")
    for k in range(len(t["suppress"])):
        base += f" - 0.5 * {term(f'n{k}')}"
    join = " LEFT JOIN wb ON wb.id = r.id"
    where = " WHERE r.id IN (SELECT id FROM m)" if prefilter else ""
    pool = t["pool"] if t["pool"] and t["pool"] > 0 else -1
    source = "serving_rows AS r CROSS JOIN q"
    return ("WITH " + ", ".join(ctes) + f" SELECT r.id AS id, {base} AS score FROM {source}{join}{where} "
            f"ORDER BY score DESC, r.id LIMIT {pool}")


# -- keyword() ----------------------------------------------------------------

def sanitize_fts5(term: str) -> str:
    """A search term as an FTS5 MATCH expression: punctuation is a boundary, one-character
    words are dropped, words are space-joined (AND); a term with FTS5 operators passes through."""
    if re.search(r"\b(AND|OR|NOT|NEAR)\b", term) or "*" in term:
        return term
    if term.count('"') >= 2 and term.count('"') % 2 == 0:
        # A double-quoted run stays an FTS5 phrase; the words around it are cleaned as below.
        units = []
        for i, part in enumerate(term.split('"')):
            if i % 2:
                inner = " ".join(_clean_words(part, keep_short=True))
                if inner:
                    units.append('"' + inner + '"')
            else:
                units += _clean_words(part)
        if units:
            return " ".join(units)
    kept = _clean_words(term)
    return " ".join(kept) if kept else term


def _clean_words(text: str, keep_short: bool = False) -> list[str]:
    """The words of a text. One with a dot or an apostrophe inside, such as plan.md or don't, is a phrase of its
    parts, as the index holds it."""
    words = [w.strip(".'") for w in re.sub(r"[^\w\s.']", " ", text.replace("’", "'")).split()]
    words = [w for w in words if w and (keep_short or len(w) > 1)]
    return words if keep_short else ['"' + w + '"' if re.search(r"[.']", w) else w for w in words]


def compile_keyword(term: str, prefilter: str | None = None, limit: int | None = None, test: str | None = None, *, own: bool = False) -> str:
    """One SELECT of (id, score, bm25, snippet) for a keyword() call; AND first, OR when nothing matches.

    score is ours, 0 to 1 over the matches and best highest, as vec_ops() gives it; bm25 is FTS5's own value, best lowest.

    test is a condition on c, a row of _raw_chunks, asked of each match: a scope too wide to be read first.
    own keeps FTS5's own terms: the words match as written, with no second try, and bm25 is given as it is, lowest best.
    There, limit is how many of the best the caller takes: they come with every row that equals the last of them."""
    also = f" AND {test}" if test else ""
    if not term or not term.strip():
        raise Unsupported("keyword() needs a non-empty search term")
    anded = sanitize_fts5(term)
    units = re.findall(r'"[^"]*"|\S+', anded)
    ored = " OR ".join(units) if (len(units) > 1 and not re.search(r"\bOR\b", re.sub(r'"[^"]*"', "", anded))) else anded
    # A row the caller may not see decides nothing: all the words must match one that can be returned.
    probe = ("(SELECT 1 FROM chunks_fts JOIN _raw_chunks AS c ON c.rowid = chunks_fts.rowid "
             f"WHERE chunks_fts MATCH {literal(anded)} AND c.id NOT IN (SELECT id FROM serving_hidden){also} LIMIT 1)")
    if prefilter:
        # All the words must match a row of the scope, not merely a row somewhere.
        probe = ("(SELECT 1 FROM chunks_fts JOIN kw_scope AS s ON s.rid = chunks_fts.rowid "
                 f"WHERE chunks_fts MATCH {literal(anded)} AND chunks_fts.rowid BETWEEN (SELECT min(rid) FROM kw_scope) "
                 "AND (SELECT max(rid) FROM kw_scope) AND s.id NOT IN (SELECT id FROM serving_hidden) LIMIT 1)")
    match = f"(CASE WHEN EXISTS {probe} THEN {literal(anded)} ELSE {literal(ored)} END)"
    if own:
        match = literal(term)
    lim = f" LIMIT {int(limit)}" if limit is not None else ""
    # Rank and the rescale need every match; the snippet needs only the rows that are returned. So the
    # hits are ranked and rescaled in a materialized, ordered set, and the snippet is a correlated
    # scalar subquery in the select list over that set: SQLite evaluates it for a row only when the
    # caller's ORDER BY ... LIMIT lets the row through, and a caller that does not select it never pays.
    if prefilter:
        # A scope is read first. Its rows, and the span of the index they occupy, bound the match,
        # so a common word costs what the scope holds and not what the whole index holds.
        scope = f"kw_scope AS MATERIALIZED (SELECT c.rowid AS rid, c.id AS id FROM _raw_chunks AS c WHERE c.id IN ({prefilter})), "
        inner = ("SELECT s.id AS id, s.rid AS rid, -bm25(chunks_fts) AS r FROM chunks_fts JOIN kw_scope AS s ON s.rid = chunks_fts.rowid "
                 "WHERE chunks_fts MATCH (SELECT m FROM kw_match) "
                 "AND chunks_fts.rowid BETWEEN (SELECT min(rid) FROM kw_scope) AND (SELECT max(rid) FROM kw_scope) "
                 f"AND s.id NOT IN (SELECT id FROM serving_hidden) ORDER BY bm25(chunks_fts){lim}")
    else:
        # The word index ranks every match by itself. A row of the main table lies behind its text and its vector, and is
        # read only for what is returned: its id, and whatever test asks.
        seen = "chunks_fts.rowid NOT IN (SELECT rid FROM serving_hidden)"
        hits = (f"SELECT chunks_fts.rowid AS rid, -bm25(chunks_fts) AS r FROM chunks_fts WHERE chunks_fts MATCH (SELECT m FROM kw_match) AND {seen} "
                "ORDER BY bm25(chunks_fts), chunks_fts.rowid")
        snippet = ("(SELECT snippet(chunks_fts, 0, '>>>', '<<<', '...', 30) FROM chunks_fts "
                   "WHERE chunks_fts MATCH (SELECT m FROM kw_match) AND chunks_fts.rowid = h.rid) AS snippet")
        if own:
            # In the order of the ranking, so that the walk ends at the last row wanted. LIMIT -1 keeps SQLite from dropping the order.
            found = f"kw_all AS h CROSS JOIN _raw_chunks AS c ON c.rowid = h.rid{' WHERE ' + test if test else ''}"
            least = f"(SELECT h.r FROM {found} LIMIT 1 OFFSET {int(limit) - 1})" if limit else "NULL"
            return (f"WITH kw_match AS MATERIALIZED (SELECT {match} AS m), kw_all AS MATERIALIZED ({hits} LIMIT -1), "
                    f"kw_least AS MATERIALIZED (SELECT {least} AS r), "
                    f"kw_hits AS MATERIALIZED (SELECT c.id AS id, h.rid AS rid, h.r AS r FROM (SELECT * FROM kw_all WHERE r >= coalesce((SELECT r FROM kw_least), -1e999)) AS h "
                    f"CROSS JOIN _raw_chunks AS c ON c.rowid = h.rid{' WHERE ' + test if test else ''}) "
                    f"SELECT h.id AS id, -h.r AS bm25, {snippet} FROM kw_hits AS h")
        if not test:
            return (f"WITH kw_match AS MATERIALIZED (SELECT {match} AS m), kw_all AS MATERIALIZED ({hits}{lim or ' LIMIT -1'}), "
                    "kw_ends AS MATERIALIZED (SELECT count(*) AS n, min(r) AS lo, max(r) AS hi FROM kw_all) "
                    "SELECT (SELECT c.id FROM _raw_chunks AS c WHERE c.rowid = h.rid) AS id, "
                    "CASE WHEN e.n < 2 OR e.hi = e.lo THEN 0.5 ELSE (h.r - e.lo) / (e.hi - e.lo) END AS score, -h.r AS bm25, "
                    f"{snippet} FROM kw_ends AS e CROSS JOIN kw_all AS h")
        scope = ""
        inner = ("SELECT c.id AS id, c.rowid AS rid, -bm25(chunks_fts) AS r "
                 "FROM chunks_fts JOIN _raw_chunks AS c ON chunks_fts.rowid = c.rowid "
                 f"WHERE chunks_fts MATCH (SELECT m FROM kw_match) AND c.id NOT IN (SELECT id FROM serving_hidden){also} "
                 f"ORDER BY bm25(chunks_fts){lim}")
    # The score is bm25 rescaled to 0..1 over the matches (0.5 for one match or all equal), so it adds to a
    # vec_ops() score.
    return (f"WITH {scope}kw_match AS MATERIALIZED (SELECT {match} AS m), "
            "kw_hits AS MATERIALIZED (SELECT id, rid, r, CASE WHEN n < 2 OR hi = lo THEN 0.5 ELSE (r - lo) / (hi - lo) END AS score FROM ("
            f"SELECT id, rid, r, count(*) OVER () AS n, min(r) OVER () AS lo, max(r) OVER () AS hi FROM ({inner})) "
            "ORDER BY r DESC, id) "
            f"SELECT h.id AS id, {'' if own else 'h.score AS score, '}-h.r AS bm25, "
            "(SELECT snippet(chunks_fts, 0, '>>>', '<<<', '...', 30) FROM chunks_fts "
            "WHERE chunks_fts MATCH (SELECT m FROM kw_match) AND chunks_fts.rowid = h.rid) AS snippet FROM kw_hits AS h")


_FILTERED_CHUNKS = re.compile(r"\s*SELECT\s+id\s+FROM\s+(?:all_|historical_)?document_chunks\s*(?:WHERE\b|;?\s*$)", re.IGNORECASE)
_WHOLE_SCOPE = re.compile(r"\b(?:LIMIT|GROUP|HAVING|UNION|INTERSECT|EXCEPT|ORDER|OVER)\b", re.IGNORECASE)


def compile_world_keyword(term: str, prefilter: str | None = None, limit: int | None = None, *, members) -> str:
    """keyword() over several attached databases read as one.

    members are (schema, registered name) pairs, in order. Each database ranks its own matches, and the
    ranks are joined by reciprocal rank, since BM25 scores of two indexes cannot be compared; so no bm25 is given. Without a
    scope the rows are those of document_chunks; a scope may name any row of all_document_chunks. All the
    words must match first; when no row of any member holds them all, any of them may."""
    if not term or not term.strip():
        raise Unsupported("keyword() needs a non-empty search term")
    anded = sanitize_fts5(term)
    units = re.findall(r'"[^"]*"|\S+', anded)
    plain = not re.search(r"\bOR\b", re.sub(r'"[^"]*"', "", anded))
    tries = [anded] + ([" OR ".join(units)] if len(units) > 1 and plain else [])
    # A scope that only filters the chunk views is asked about each matched row, by its id, so its cost follows the
    # matches and not its size. Any other scope (a LIMIT, a join, a group) is read once, whole.
    by_row = bool(prefilter) and _FILTERED_CHUNKS.match(prefilter) is not None and not _WHOLE_SCOPE.search(mask(prefilter))
    ctes = [f"kw_scope AS MATERIALIZED (SELECT s.id AS id FROM ({prefilter}) AS s)"] if prefilter and not by_row else []
    inside = (f"EXISTS (SELECT 1 FROM ({prefilter}) AS s WHERE s.id = d.id)" if by_row
              else "d.id IN (SELECT id FROM kw_scope)")
    relation = "all_document_chunks" if prefilter else "document_chunks"
    lim = f" LIMIT {int(limit)}" if limit is not None else ""
    for t, match in enumerate(tries):
        parts = []
        for k, (schema, name) in enumerate(members):
            before = "" if t == 0 else " AND NOT EXISTS (SELECT 1 FROM kw_0)"
            ctes.append(f"kw_{t}_{k} AS MATERIALIZED (SELECT c.id AS native_id, c.rowid AS rid, bm25(chunks_fts) AS b "
                        f"FROM {schema}.chunks_fts JOIN {schema}._raw_chunks AS c ON c.rowid = chunks_fts.rowid "
                        f"WHERE chunks_fts MATCH {literal(match)}{before})")
            scoped = f" WHERE {inside}" if prefilter else ""
            parts.append(f"SELECT * FROM (SELECT d.id AS id, d.cell_id AS cell_id, h.native_id AS native_id, h.rid AS rid, "
                         f"{k} AS member, {t} AS try, row_number() OVER (ORDER BY h.b, h.native_id) AS place "
                         f"FROM kw_{t}_{k} AS h CROSS JOIN {relation} AS d "
                         f"ON d.cell_name = {literal(name)} AND d.native_chunk_id = h.native_id{scoped} ORDER BY place{lim})")
        ctes.append(f"kw_{t} AS MATERIALIZED ({' UNION ALL '.join(parts)})")
    found = " UNION ALL ".join(f"SELECT * FROM kw_{t}" for t in range(len(tries)))
    ctes.append(f"kw_hits AS MATERIALIZED (SELECT *, 1.0 / (60.0 + place) AS score FROM ({found}) "
                f"ORDER BY score DESC, member, native_id{lim})")
    snippets = " ".join(
        f"WHEN h.member = {k} AND h.try = {t} THEN (SELECT snippet(chunks_fts, 0, '>>>', '<<<', '...', 30) "
        f"FROM {schema}.chunks_fts WHERE chunks_fts MATCH {literal(match)} AND chunks_fts.rowid = h.rid)"
        for t, match in enumerate(tries) for k, (schema, _name) in enumerate(members))
    return (f"WITH {', '.join(ctes)} SELECT h.id AS id, h.score AS score, CASE {snippets} END AS snippet, "
            "h.cell_id AS cell_id, h.native_id AS native_id FROM kw_hits AS h")


# -- what the two searches are, said once ----------------------------------------

# (as it is written, what it gives, what it takes, what a database must have for it). Every orient reads these, through searches().
SEARCHES = (
    ("keyword(words, scope)", "id, score (best highest), bm25 (SQLite's own, best lowest), snippet",
     "words: all must match, any where no row holds all; a phrase, or anything with punctuation, in double quotes; OR, NOT, NEAR and word* as in FTS5. "
     "scope, optional: a SELECT returning ids, as text", "words"),
    ("vec_ops(tokens, scope)", "id, score (best highest)",
     "tokens: similar:TEXT (up to a paragraph, as the text you hope to find would put it), centroid:id1,id2 or from:A to:B; with them suppress:TEXT, "
     "decay:DAYS, pool:N (rows returned; always give one), and diverse, which needs pool. scope as above", "vectors"),
    ("vec_ops(tokens with a word last)", "and a column for the shape of the rows",
     "after pool:N, at most 5,000 rows, 2,000 for homology. communities: _community, 0 the largest. pagerank: _local_centrality. "
     "peaks: _cluster_id, NULL on its own, _is_attractor. mst: _mst_parent, _mst_distance, _mst_degree. homology: _hole_id, _persistence, _significant", "vectors"),
)


def searches(has, several: bool = False) -> str:
    """The searches a database can run, as rows of (name, gives, takes). has holds words, vectors, both or neither.
    several: databases searched as one, whose bm25 cannot be compared and is not given."""
    said = lambda gives: gives.replace("bm25 (SQLite's own, best lowest), ", "") if several else gives
    rows = [f"({', '.join(map(literal, (name, said(gives), takes)))})" for name, gives, takes, needs in SEARCHES if needs in has]
    return ("SELECT column1 AS name, column2 AS gives, column3 AS takes FROM "
            + (f"(VALUES {', '.join(rows)})" if rows else "(VALUES (NULL, NULL, NULL)) WHERE 0"))


# -- the whole statement ------------------------------------------------------

def named(scope: str, columns) -> str:
    """The pre-filter with its ids in a column called id. columns(scope) gives its column names, or None when they cannot be
    read. A single column is the ids whatever it is called. (Written bare, an id that a pre-filter lacks would be taken from
    the row being tested, and the whole database would pass.)"""
    found = columns(scope) if columns else None
    if found is None or "id" in (c.lower() for c in found):
        return scope
    if len(found) == 1:
        return 'SELECT "' + found[0].replace('"', '""') + f'" AS id FROM ({scope})'
    raise Unsupported(f"the pre-filter returns {', '.join(found)}: one of them has to be called id")


def _prefilter(arg: str) -> str:
    sql = string_literal(arg)
    if sql is None:
        raise Unsupported("the pre-filter must be a string literal")
    if not sql.lstrip().upper().startswith("SELECT"):
        raise Unsupported("the second argument is not a pre-filter SELECT")
    return sql


def expand(sql: str, *, width: int = DIMENSIONS, half_life: float = DEFAULT_HALF_LIFE, reserved=(),
           params: dict | None = None, shape=None, narrow=None, keyword=None, columns=None) -> str:
    """sql with each vec_ops() and keyword() table source replaced by its sub-select.

    params are the values bound to the statement's :parameters, for the words of a call.
    shape(select, tokens, pool) returns the select that stands for a vec_ops() call with tokens the
    host computes over its rows; the tokens are reserved names, after diverse:N, which chooses N of the rows.
    narrow(parsed tokens, pre-filter) may give a smaller pre-filter holding the same answer, and the embed
    to write its vectors with.
    columns(pre-filter) gives the names of its columns, or None.
    keyword(term, pre-filter, limit) compiles a keyword() call, when the target is not one database."""
    pieces = []
    for name in ("vec_ops", "keyword"):
        for start, end, args in find_calls(sql, name):
            if name == "vec_ops":
                if not args or len(args) > 2:
                    raise Unsupported("vec_ops takes a token string and an optional pre-filter")
                parsed = parameter_text(args[0], params or {})
                if parsed is None:
                    raise Unsupported("the token string must be a string literal, or literals and :parameters joined with ||")
                tokens, values = parsed
                if ":" not in tokens:
                    raise Unsupported("the legacy vec_ops(table, query, ...) form")
                scope, written = named(_prefilter(args[1]), columns) if len(args) == 2 else None, _embed
                if narrow is not None:
                    scope, written = narrow(parse_tokens(tokens, reserved, values), scope)
                parsed_tokens = parse_tokens(tokens, reserved, values) if shape else {"extra": [], "pool": None}
                extra = parsed_tokens["extra"]
                spread = [f"diverse:{parsed_tokens['pool']}"] if parsed_tokens.get("diverse") else []
                shaped = bool(extra or spread) and all(e.split(":", 1)[0] in reserved for e in extra)
                body = compile_vec_ops(tokens, scope, width=width, half_life=half_life, reserved=reserved, values=values,
                                       shaped=shaped, embed=written)
                if shaped:
                    body = shape(body, [*spread, *extra], parsed_tokens["pool"])
            else:
                if not args:
                    raise Unsupported("keyword() needs a search term")
                parsed = parameter_text(args[0], params or {})
                if parsed is None:
                    raise Unsupported("the search term must be a string literal, or literals and :parameters joined with ||")
                term, values = parsed
                term = _PLACEHOLDER.sub(lambda m: values[int(m.group(1))], term)
                prefilter, limit = None, None
                for arg in args[1:]:
                    value = string_literal(arg)
                    if value is None:
                        raise Unsupported("keyword() arguments after the term must be string literals")
                    if value.lstrip().upper().startswith("SELECT"):
                        prefilter = named(value, columns)
                    else:
                        m = re.search(r"limit:(\d+)", value)
                        if m:
                            limit = int(m.group(1))
                body = (keyword or compile_keyword)(term, prefilter, limit)
            pieces.append((start, end, "(" + body + ")"))
    for start, end, text in sorted(pieces, reverse=True):
        sql = sql[:start] + text + sql[end:]
    return sql
