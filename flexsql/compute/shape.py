"""Structural tokens over the rows a flexSQL vec_ops() call returned.

Reads the launcher's JSON rows (``id``, ``score``) on stdin, reads their vectors
from the database, runs the same query modules the engine runs, and writes a
select that stands for the call: the rows with the tokens' columns.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from flex.limits import declared  # noqa: E402
from flex.modules.query import resolve_token  # noqa: E402
from flex.modules.query._tokens import parse_token_params  # noqa: E402
from flex.modules.query.vectors import CellVectors, candidate_matrix  # noqa: E402
from mmr import select as spread  # noqa: E402


def literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (bool, int)):
        return str(int(value))
    if isinstance(value, float):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def shape(rows: list[dict], source, tokens: list[str]) -> list[dict]:
    """rows with each token's columns added; a row without a vector gets none. diverse:N first keeps N of the rows,
    by maximal marginal relevance, each with its own score."""
    if tokens and tokens[0].startswith("diverse:"):
        ids, vecs = candidate_matrix(source, [row["id"] for row in rows])
        at = {id_: i for i, id_ in enumerate(ids)}
        kept = spread([{**row, "embedding": vecs[at[row["id"]]].tolist()} for row in rows if row["id"] in at],
                      int(tokens[0].partition(":")[2]), 0.7)
        rows, tokens = [{k: v for k, v in row.items() if k != "embedding"} for row in kept], tokens[1:]
        if not tokens:
            return rows
    most = declared("FLEX_STRUCTURE_MAX_CANDIDATES")
    if most and len(rows) > most:
        raise ValueError(f"{len(rows)} rows would be compared pairwise; FLEX_STRUCTURE_MAX_CANDIDATES "
                         f"is {most}. Bound the set with pool:N or a pre-filter.")
    ids, vecs = candidate_matrix(source, [row["id"] for row in rows])
    extra: dict = {}
    for token in tokens:
        name, sep, spec = token.partition(":")
        modifiers = {"token_params": {name: parse_token_params(spec)}} if sep else {}
        for pos, cols in resolve_token(name, ids, vecs, modifiers).items():
            extra.setdefault(ids[pos], {}).update(cols)
    return [{**row, **extra.get(row["id"], {})} for row in rows]


def select(rows: list[dict]) -> str:
    if not rows:
        return "SELECT NULL AS id, NULL AS score WHERE 0"
    columns = list(dict.fromkeys(key for row in rows for key in row))
    names = ", ".join(f'column{i} AS "{name}"' for i, name in enumerate(columns, 1))
    values = ", ".join("(" + ", ".join(literal(row.get(c)) for c in columns) + ")" for row in rows)
    return f"SELECT {names} FROM (VALUES {values})"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", required=True)
    parser.add_argument("--width", type=int, required=True)
    parser.add_argument("tokens", nargs="+")
    args = parser.parse_args()
    text = sys.stdin.read()
    try:
        rows = json.loads(text) if text.strip() else []
        print(select(shape(rows, CellVectors(args.database, args.width), args.tokens)))
    except (ValueError, RuntimeError) as error:
        print(f"shape: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
