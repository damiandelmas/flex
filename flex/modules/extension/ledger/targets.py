"""Resolve where each Ledger note's target sits: its session and the time of its message.

A note names its target only by cell id and chunk id. This reads the target cell, read-only,
and fills `target_source_id` (the session) and `target_time` (the message's Unix time) on the
note's target edge, so that notes are read by when the work happened with no id slicing.

    # One-off repair for notes written without their location (the normal insert supplies it).
    python -m flex.modules.extension.ledger.targets            # print the UPDATE statements
    python -m flex.modules.extension.ledger.targets --apply    # run them through flexsql (tracked write)

Only notes not yet resolved (target_time IS NULL) are read. A target whose chunk is gone stays
NULL and is looked at again on the next run.
"""

from __future__ import annotations

import argparse
import sqlite3
import subprocess
import sys
from pathlib import Path

from flex.registry import _open_registry_readonly


def _cell_paths() -> dict[str, Path]:
    conn = _open_registry_readonly()
    try:
        return {str(r[0]): Path(r[1]) for r in conn.execute("SELECT id, path FROM cells WHERE path IS NOT NULL")}
    finally:
        conn.close()


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def update_statements(ledger: Path, limit: int | None = None) -> tuple[list[str], dict]:
    """Return (UPDATE statements, counts) for every unresolved target that can be read."""
    paths = _cell_paths()
    led = sqlite3.connect(f"file:{ledger}?mode=ro", uri=True, timeout=60)
    statements: list[str] = []
    counts = {"resolved": 0, "unresolved": 0, "unknown_cell": 0}
    try:
        cells = [r[0] for r in led.execute(
            "SELECT DISTINCT target_cell_id FROM _edges_annotation_target WHERE target_time IS NULL")]
        for cell_id in cells:
            path = paths.get(cell_id)
            n = led.execute("SELECT COUNT(*) FROM _edges_annotation_target WHERE target_time IS NULL AND target_cell_id=?",
                            (cell_id,)).fetchone()[0]
            if path is None or not path.exists():
                counts["unknown_cell"] += n
                continue
            tgt = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=60)
            try:
                raw_columns = {r[1] for r in tgt.execute("PRAGMA table_info(_raw_chunks)")}
                if not {"id", "timestamp"} <= raw_columns:
                    counts["unknown_cell"] += n
                    continue
                has_source = tgt.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='_edges_source'").fetchone() is not None
                time_of = {}
                rows = led.execute(
                    "SELECT chunk_id, target_chunk_id FROM _edges_annotation_target "
                    "WHERE target_time IS NULL AND target_cell_id=?", (cell_id,)).fetchall()
                for start in range(0, len(rows), 500):
                    batch = rows[start:start + 500]
                    marks = ",".join("?" * len(batch))
                    ids = [b[1] for b in batch]
                    ts = dict(tgt.execute(f"SELECT id, timestamp FROM _raw_chunks WHERE id IN ({marks})", ids))
                    src = {}
                    if has_source:
                        src = dict(tgt.execute(
                            f"SELECT chunk_id, MIN(source_id) FROM _edges_source WHERE chunk_id IN ({marks}) GROUP BY chunk_id", ids))
                    for chunk_id, target_chunk_id in batch:
                        t = ts.get(target_chunk_id)
                        if t is None:
                            counts["unresolved"] += 1
                            continue
                        s = src.get(target_chunk_id)
                        statements.append(
                            "UPDATE _edges_annotation_target SET target_time=%d, target_source_id=%s WHERE chunk_id=%s;"
                            % (int(t), _quote(s) if s else "NULL", _quote(chunk_id)))
                        counts["resolved"] += 1
                        if limit and counts["resolved"] >= limit:
                            return statements, counts
            finally:
                tgt.close()
    finally:
        led.close()
    return statements, counts


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--apply", action="store_true", help="run the statements through flexsql")
    p.add_argument("--ledger", default=str(Path.home() / ".flex/cells/ledger.db"))
    p.add_argument("--limit", type=int, default=None)
    args = p.parse_args()
    statements, counts = update_statements(Path(args.ledger), args.limit)
    print(counts, file=sys.stderr)
    if not statements:
        return
    script = "\n".join(statements) + "\n"
    if args.apply:
        out = subprocess.run(["flexsql", args.ledger], input=script, text=True, capture_output=True)
        sys.stderr.write(out.stdout + out.stderr)
        raise SystemExit(out.returncode)
    sys.stdout.write(script)


if __name__ == "__main__":
    main()
