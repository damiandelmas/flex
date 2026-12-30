"""Build the index that keeps reads of Claude Code's own records fast.

Run once, by hand, outside capture: the build reads every line of _raw_entries and
holds the database's write lock while it runs, so it never runs inside the worker,
whose sync children are killed after 300 s.

    python -m flex.modules.claude_code.manage.index_raw_entries <database path>
"""
import sqlite3
import sys
import time

# The expressions are exactly those of the entries view, so its readers can use the
# index; json_valid guards the lines the worker could not parse (stored as _unparsed).
INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS idx_raw_entries_kind ON _raw_entries("
    "entry_type, "
    "CASE WHEN json_valid(content) THEN json_extract(content,'$.subtype') END, "
    "CASE WHEN json_valid(content) THEN json_extract(content,'$.attachment.type') END)"
)


def build(path: str, busy_timeout_ms: int = 30000) -> float:
    """Create the index on the database at path; return the seconds it took."""
    conn = sqlite3.connect(path, timeout=busy_timeout_ms / 1000)
    try:
        start = time.monotonic()
        conn.execute(INDEX_SQL)
        conn.commit()
        return time.monotonic() - start
    finally:
        conn.close()


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    seconds = build(argv[1])
    print(f"idx_raw_entries_kind on {argv[1]}: {seconds:.1f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
