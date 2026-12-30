"""Window vectors: every chunk embedded in full, every window's vector kept.

A chunk longer than the embedding model's window is tiled into token windows
(flex/onnx/embed.py). The chunk's ``_raw_chunks.embedding`` is the pooled
vector (the token-weighted mean of its windows), kept for compatibility. Each
window's own vector lives in ``_raw_chunk_windows`` and retrieval scores a
chunk by its best window (flex/retrieve/store_sql.py).

A chunk that fits one window has exactly one vector, its pooled embedding, and
no row here: the table holds only chunks with more than one window.
"""

import hashlib

import numpy as np

WINDOW_TABLE = "_raw_chunk_windows"

_DDL = f"""
CREATE TABLE IF NOT EXISTS {WINDOW_TABLE} (
    chunk_id TEXT NOT NULL,
    window_index INTEGER NOT NULL,
    embedding BLOB NOT NULL,
    PRIMARY KEY (chunk_id, window_index)
) WITHOUT ROWID
"""


def ensure_window_table(db) -> None:
    db.execute(_DDL)


def has_window_table(db) -> bool:
    return db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (WINDOW_TABLE,)
    ).fetchone() is not None


def embed_with_windows(embed_doc, texts, **kwargs):
    """Embed texts whole; return ``(pooled, windows)``.

    ``embed_doc`` may be window-aware (accepts ``return_windows``) or a plain
    encoder returning one vector per text, in which case each text has one
    window.
    """
    try:
        result = embed_doc(texts, return_windows=True, **kwargs)
    except TypeError:
        result = embed_doc(texts, **kwargs)
    if isinstance(result, tuple) and len(result) == 2:
        return result
    pooled = np.asarray(result)
    return pooled, [pooled[i:i + 1] for i in range(len(pooled))]


def store_windows(db, chunk_id: str, windows) -> int:
    """Replace the window rows of a chunk. Only multi-window chunks get rows.

    Returns the number of rows written.
    """
    db.execute(f"DELETE FROM {WINDOW_TABLE} WHERE chunk_id = ?", (chunk_id,))
    if windows is None or len(windows) < 2:
        return 0
    db.executemany(
        f"INSERT INTO {WINDOW_TABLE} (chunk_id, window_index, embedding) VALUES (?,?,?)",
        [(chunk_id, i, np.asarray(w, dtype=np.float32).tobytes())
         for i, w in enumerate(windows)],
    )
    return len(windows)


# Set in a database whose texts open with a paragraph that stands for the whole,
# as a Ledger summary opens with its description.
PARTS_KEY = "vec:parts"


def in_parts(db) -> bool:
    from flex.core import get_meta
    return get_meta(db, PARTS_KEY) == "1"


def parts_of(text: str) -> list[str]:
    """The first paragraph, with a heading that stands before it, and the rest; or the text alone."""
    if isinstance(text, bytes):         # stored from a file without a cast to text
        text = text.decode("utf-8", "replace")
    at = 0
    while (gap := text.find("\n\n", at)) >= 0:
        first, rest = text[:gap], text[gap:].strip()
        if any(line.strip() and not line.startswith("#") and line.strip() != "Overview:" for line in first.splitlines()):
            return [first, rest] if rest else [text]
        at = gap + 2
    return [text]


def join_parts(cut: list[list[str]], pooled, windows) -> tuple[list, list]:
    """Each text's vector and windows, from those of its parts in order."""
    from flex.onnx.embed import pool_windows
    vectors, joined, at = [], [], 0
    for parts in cut:
        n = len(parts)
        joined.append(np.concatenate([np.atleast_2d(w) for w in windows[at:at + n]]))
        vectors.append(pooled[at] if n == 1 else
                       pool_windows(np.stack(pooled[at:at + n]), [len(p) for p in parts]).astype(np.float32))
        at += n
    return vectors, joined


# A long text's windows, kept as they are made until it has them all.
PROGRESS_TABLE = "_embedding_progress"


def embed_long_text(db, chunk_id: str, text: str, encode_range, count: int) -> bool:
    """Embed the next ``count`` windows of one text and commit them.

    ``encode_range(text, start, count)`` returns (vectors, weights, total). When
    the last window is in, the text gets its vector and windows, the same as from
    one call, and True is returned. A job cut off between calls loses only what
    the last call was making.
    """
    from flex.onnx.embed import pool_windows
    from flex.retrieve.vector_generation import bump_vector_generation
    db.execute(f"CREATE TABLE IF NOT EXISTS {PROGRESS_TABLE} (chunk_id TEXT NOT NULL, window_index INTEGER NOT NULL, "
               "weight INTEGER NOT NULL, embedding BLOB NOT NULL, text_hash TEXT NOT NULL, "
               "PRIMARY KEY (chunk_id, window_index)) WITHOUT ROWID")
    digest = hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()
    db.execute(f"DELETE FROM {PROGRESS_TABLE} WHERE chunk_id = ? AND text_hash <> ?", (chunk_id, digest))
    db.commit()
    start = db.execute(f"SELECT count(*) FROM {PROGRESS_TABLE} WHERE chunk_id = ?", (chunk_id,)).fetchone()[0]
    vectors, weights, total = encode_range(text, start, count)     # no transaction is open meanwhile
    db.executemany(f"INSERT OR REPLACE INTO {PROGRESS_TABLE} VALUES (?,?,?,?,?)",
                   [(chunk_id, start + i, w, np.asarray(v, dtype=np.float32).tobytes(), digest)
                    for i, (v, w) in enumerate(zip(vectors, weights))])
    whole = start + len(weights) >= total
    if whole:
        rows = db.execute(f"SELECT embedding, weight FROM {PROGRESS_TABLE} WHERE chunk_id = ? ORDER BY window_index",
                          (chunk_id,)).fetchall()
        windows = np.stack([np.frombuffer(r[0], dtype=np.float32) for r in rows])
        vector = windows[0] if len(windows) == 1 else pool_windows(windows, [r[1] for r in rows])
        ensure_window_table(db)
        if db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = ? AND embedding IS NULL AND content = ?",
                      (vector.astype(np.float32).tobytes(), chunk_id, text)).rowcount:
            store_windows(db, chunk_id, windows)
            bump_vector_generation(db, "_raw_chunks")
        db.execute(f"DELETE FROM {PROGRESS_TABLE} WHERE chunk_id = ?", (chunk_id,))
    db.commit()
    return whole


# What the embedder used to cut. These describe the past, to find the chunks
# whose stored vector covers only a prefix of their text; they limit nothing.
LEGACY_CUT_CHARS = 4096     # text was clipped to this many characters (prefix included)
LEGACY_CUT_TOKENS = 512     # then to this many tokens ([CLS] and [SEP] included)


def chunks_cut_by_legacy_limit(db, tokenizer, prefix: str = "search_document: ",
                               batch: int = 2000):
    """Yield ids of chunks whose stored vector covers only a prefix of the text.

    A chunk was cut when its prefixed text exceeded LEGACY_CUT_CHARS characters
    or tokenized past LEGACY_CUT_TOKENS tokens. A chunk of at most
    LEGACY_CUT_TOKENS - 2 - (prefix tokens) characters cannot have been cut, so
    shorter ones are not even tokenized.
    """
    tokenizer.no_truncation()
    tokenizer.no_padding()
    # Characters are never fewer than tokens, so a chunk shorter than this
    # (less the prefix and [CLS]/[SEP]) fits the old token limit.
    shortest = LEGACY_CUT_TOKENS - 10
    last = 0
    while True:
        rows = db.execute(
            "SELECT rowid, id, content FROM _raw_chunks "
            "WHERE rowid > ? AND content IS NOT NULL AND length(content) > ? "
            "ORDER BY rowid LIMIT ?", (last, shortest, batch)).fetchall()
        if not rows:
            return
        last = rows[-1][0]
        texts = [prefix + (r[2] or "") for r in rows]
        encoded = tokenizer.encode_batch(texts)
        for row, text, enc in zip(rows, texts, encoded):
            if len(text) > LEGACY_CUT_CHARS or len(enc.ids) > LEGACY_CUT_TOKENS:
                yield row[1]


def reembed_cut_chunks(db, embed_doc, tokenizer, *, batch_size: int = 16,
                       commit_every: int = 200, dry_run: bool = False,
                       prefix: str = "search_document: ") -> dict:
    """Re-embed, whole and as windows, the chunks the old limit cut.

    Rewrites each such chunk's pooled vector and its window rows, then
    recomputes the pooled embedding of every source that holds one of them.
    ``dry_run`` only counts. Safe to repeat: a chunk already embedded whole
    simply gets the same vectors again.
    """
    ids = list(chunks_cut_by_legacy_limit(db, tokenizer, prefix))
    stats = {"cut_chunks": len(ids), "reembedded": 0, "window_rows": 0,
             "sources_repooled": 0}
    if dry_run or not ids:
        return stats
    ensure_window_table(db)
    touched_sources = set()
    for start in range(0, len(ids), commit_every):
        part = ids[start:start + commit_every]
        marks = ",".join("?" * len(part))
        rows = db.execute(
            f"SELECT id, content FROM _raw_chunks WHERE id IN ({marks})", part
        ).fetchall()
        pooled, windows = embed_with_windows(
            embed_doc, [r[1] or "" for r in rows], batch_size=batch_size)
        for (chunk_id, _content), vector, wins in zip(rows, pooled, windows):
            db.execute("UPDATE _raw_chunks SET embedding = ? WHERE id = ?",
                       (np.asarray(vector, dtype=np.float32).tobytes(), chunk_id))
            stats["window_rows"] += store_windows(db, chunk_id, wins)
            stats["reembedded"] += 1
        for (source_id,) in db.execute(
            f"SELECT DISTINCT source_id FROM _edges_source WHERE chunk_id IN ({marks})",
            part,
        ):
            touched_sources.add(source_id)
        from flex.retrieve.vector_generation import bump_vector_generation
        bump_vector_generation(db, "_raw_chunks")
        db.commit()
    if touched_sources and db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='_raw_sources'"
    ).fetchone():
        from flex.compile.embed import _mean_pool_sources
        marks = ",".join("?" * len(touched_sources))
        db.execute(f"UPDATE _raw_sources SET embedding = NULL "
                   f"WHERE source_id IN ({marks})", list(touched_sources))
        _mean_pool_sources(db, [(s,) for s in touched_sources])
        stats["sources_repooled"] = len(touched_sources)
        db.commit()
    return stats


def main(argv=None) -> int:
    """Re-embed the chunks of one cell that the old limit cut.

        python -m flex.compile.windows /path/to/cell.db [--dry-run]

    Reads the cell's own vec:model tag, embeds whole and as windows, and keeps
    every window's vector. It changes only chunks the old 4,096-character /
    512-token cut had clipped, and the pooled vector of their sources.
    """
    import argparse
    import sqlite3

    parser = argparse.ArgumentParser(prog="python -m flex.compile.windows")
    parser.add_argument("cell", help="path to the database")
    parser.add_argument("--dry-run", action="store_true",
                        help="count the chunks that need re-embedding; change nothing")
    parser.add_argument("--batch-size", type=int, default=16)
    args = parser.parse_args(argv)

    db = sqlite3.connect(args.cell, timeout=60)
    from flex.compile.embed import _resolve_ingest_target
    from flex.onnx.embed import _get_tokenizer

    embed_doc, _dim, tag = _resolve_ingest_target(db)
    stats = reembed_cut_chunks(db, embed_doc, _get_tokenizer(),
                               batch_size=args.batch_size, dry_run=args.dry_run)
    print({"cell": args.cell, "vec_model": tag, **stats})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
