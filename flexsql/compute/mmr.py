"""MMR over the rows a flexSQL query returned.

Maximal marginal relevance (Carbonell and Goldstein, 1998) is a selection
criterion, not a score. It decides which rows come back and in what order,
then is discarded: every selected row keeps the score its SQL computed, so
`score` means relevance whether or not MMR ran. This mirrors the engine's
fixed `_mmr_select` (the engine's flex/retrieve/score.py, July 2026).

Reads the launcher's JSON rows on stdin; each row needs `id`, `score` and
`embedding` (a float32 BLOB as the SQLite shell prints it, or a JSON array).
Writes the selected rows as JSON on stdout.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

import numpy as np

# Declared resource limit: FLEXSQL_MMR_MAX_ROWS, default below, 0 declares unlimited.
# Exceeding it refuses visibly (exit 1); it never cuts the rows.
DEFAULT_MAX_ROWS = 100_000
DUPLICATE_COSINE = 0.999999


def decode_vector(value) -> np.ndarray:
    if isinstance(value, list):
        return np.asarray(value, dtype=np.float32)
    if isinstance(value, str):
        # The shell's JSON mode prints a BLOB one byte per character.
        return np.frombuffer(value.encode("latin-1"), dtype=np.float32)
    raise ValueError("embedding must be a BLOB or a JSON array")


def declared_max_rows() -> int | None:
    value = os.environ.get("FLEXSQL_MMR_MAX_ROWS", "").strip()
    return (int(value) or None) if value else DEFAULT_MAX_ROWS


def select(rows: list[dict], k: int, lambda_: float, max_rows: int | None = None) -> list[dict]:
    if not rows:
        return []
    for name in ("id", "score", "embedding"):
        if any(name not in row for row in rows):
            raise ValueError(f"every row needs an '{name}' column")
    if max_rows and len(rows) > max_rows:
        raise ValueError(f"MMR was given {len(rows)} rows; the declared limit (FLEXSQL_MMR_MAX_ROWS) is {max_rows}.")

    # Relevance-descending, like the engine's candidate list.
    rows = sorted(rows, key=lambda row: -float(row["score"]))
    vectors = [decode_vector(row["embedding"]) for row in rows]
    widths = {vector.shape[0] for vector in vectors}
    if len(widths) != 1:
        raise ValueError(f"embeddings have mixed widths: {sorted(widths)}")
    matrix = np.stack(vectors)
    norms = np.linalg.norm(matrix, axis=1, keepdims=True)
    matrix = matrix / np.where(norms == 0, 1, norms)

    # Collapse exact duplicates, keeping the most relevant copy.
    keep: list[int] = []
    for index in range(len(rows)):
        if keep and float(np.max(matrix[keep] @ matrix[index])) >= DUPLICATE_COSINE:
            continue
        keep.append(index)
    rows = [rows[i] for i in keep]
    matrix = matrix[keep]

    relevance = np.asarray([float(row["score"]) for row in rows], dtype=np.float64)
    # Normalised for the tradeoff only; the published score is untouched.
    rel_norm = (relevance - relevance.min()) / (relevance.max() - relevance.min() + 1e-9)

    # One similarity row per chosen row, computed when chosen: memory stays linear in the rows.
    chosen = [0]
    taken = np.zeros(len(rows), dtype=bool)
    taken[0] = True
    max_similarity = matrix @ matrix[0]
    for _ in range(k - 1):
        if taken.all():
            break
        objective = lambda_ * rel_norm - (1 - lambda_) * max_similarity
        objective[taken] = -np.inf
        best = int(np.argmax(objective))
        chosen.append(best)
        taken[best] = True
        max_similarity = np.maximum(max_similarity, matrix @ matrix[best])
    return [rows[i] for i in chosen]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--lambda", dest="lambda_", type=float, default=0.7)
    parser.add_argument("--keep-embedding", action="store_true")
    args = parser.parse_args()
    if args.k < 1 or not 0.0 <= args.lambda_ <= 1.0:
        print("mmr: k must be at least 1 and lambda between 0 and 1", file=sys.stderr)
        return 1
    text = sys.stdin.read()
    try:
        rows = json.loads(text) if text.strip() else []
        selected = select(rows, args.k, args.lambda_, declared_max_rows())
    except (ValueError, json.JSONDecodeError) as error:
        print(f"mmr: {error}", file=sys.stderr)
        return 1
    if not args.keep_embedding:
        selected = [{key: value for key, value in row.items() if key != "embedding"} for row in selected]
    print(json.dumps(selected, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
