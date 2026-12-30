"""Searches by meaning written by hand in plain SQL over the store views: what flex's own statements must equal."""
from flex.retrieve.store_sql import literal, query_error


def question(text: str) -> str:
    return _q(text)


def _q(text: str) -> str:
    return "vec_normalize(vec_slice(llm_embed_generate('search_query: ' || %s), 0, 256))" % literal(text)


def _sim(a: str, qv: str = "q.v") -> str:
    return f"(1 - vec_distance_l2({a}.v, {qv}) * vec_distance_l2({a}.v, {qv}) / 2)"


_WB = f"wb AS MATERIALIZED (SELECT w.id AS id, max{_sim('w')} AS s FROM serving_windows AS w CROSS JOIN q GROUP BY w.id)"


def form_plain(text: str, k: int = 10, mask: str | None = None) -> str:
    where = f" WHERE r.id IN ({mask})" if mask else ""
    return (f"WITH q AS MATERIALIZED (SELECT {_q(text)} AS v), {_WB} "
            f"SELECT r.id AS id, coalesce(wb.s, {_sim('r')}) AS score FROM serving_rows AS r CROSS JOIN q "
            f"LEFT JOIN wb ON wb.id = r.id{where} ORDER BY score DESC, r.id LIMIT {k};")


def form_contrast(text: str, minus: str, k: int = 10) -> str:
    both = f"wb AS MATERIALIZED (SELECT w.id AS id, max{_sim('w')} AS s, max{_sim('w', 'q.n')} AS n FROM serving_windows AS w CROSS JOIN q GROUP BY w.id)"
    return (f"WITH q AS MATERIALIZED (SELECT {_q(text)} AS v, {_q(minus)} AS n), {both} "
            f"SELECT r.id AS id, coalesce(wb.s, {_sim('r')}) - 0.5 * coalesce(wb.n, {_sim('r', 'q.n')}) AS score "
            f"FROM serving_rows AS r CROSS JOIN q LEFT JOIN wb ON wb.id = r.id ORDER BY score DESC, r.id LIMIT {k};")


def form_decay(text: str, days: float, k: int = 10) -> str:
    s = f"coalesce(wb.s, {_sim('r')})"
    return (f"WITH q AS MATERIALIZED (SELECT {_q(text)} AS v), {_WB} "
            f"SELECT r.id AS id, CASE WHEN typeof(r.ts) IN ('integer', 'real') AND r.ts > 0 "
            f"THEN {s} * pow(0.5, max(0.0, (unixepoch() - r.ts) / 86400.0) / {float(days)!r}) ELSE {s} END AS score "
            f"FROM serving_rows AS r CROSS JOIN q LEFT JOIN wb ON wb.id = r.id ORDER BY score DESC, r.id LIMIT {k};")


def form_exact(text: str, k: int = 10, pool: int = 200) -> str:
    return (f"WITH q0 AS MATERIALIZED (SELECT v, vec_quantize_int8(vec_add(v, v), 'unit') AS b FROM (SELECT {_q(text)} AS v)), "
            f"q AS MATERIALIZED (SELECT v, b, {query_error('q0.v', 'q0.b')} AS eq, (SELECT e FROM serving_codes LIMIT 1) AS me FROM q0), {_WB}, "
            f"c AS MATERIALIZED (SELECT k.n AS n, vec_distance_l2(vec_int8(k.q), vec_int8(q.b)) / 255.0 AS d8 FROM serving_codes AS k, q), "
            f"seed AS MATERIALIZED (SELECT vec_distance_l2(k.v, q.v) AS d FROM serving_codes AS k, q "
            f"WHERE k.n IN (SELECT n FROM c ORDER BY d8 LIMIT {pool}) AND k.live ORDER BY d LIMIT {k}), "
            f"cand AS MATERIALIZED (SELECT n FROM c WHERE n < 0 OR d8 - coalesce((SELECT me + eq FROM q), 32 / 255.0) <= (SELECT max(d) FROM seed) + 0.000001 "
            f"OR (SELECT count(*) FROM seed) < {k} OR (SELECT instr(b, x'7f') OR instr(b, x'80') FROM q)) "
            f"SELECT id, score FROM (SELECT k.id AS id, {_sim('k')} AS score FROM serving_codes AS k, q "
            f"WHERE k.n IN (SELECT n FROM cand) AND k.live UNION ALL SELECT id, s FROM wb) ORDER BY score DESC, id LIMIT {k};")
