"""Where the structural tokens get their vectors.

Both doors call ``candidate_matrix``.  A source is anything with
``vectors_of(ids) -> {id: unit vector}``: the engine's serving table, a
database file read directly (``CellVectors``), or another vector store.
"""

import sqlite3

import numpy as np


def candidate_matrix(source, ids):
    """(ids that have a vector, their vectors as one float32 matrix), in the order given."""
    found = source.vectors_of(list(ids))
    kept = [i for i in ids if i in found]
    if not kept:
        return kept, np.zeros((0, 1), dtype=np.float32)
    return kept, np.stack([found[i] for i in kept])


class CellVectors:
    """A database's own embeddings, cut to its serving width and made unit length."""

    def __init__(self, path, width: int):
        self.path, self.width = path, width

    def vectors_of(self, ids):
        out = {}
        db = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True)
        try:
            for start in range(0, len(ids), 900):
                batch = list(ids[start:start + 900])
                marks = ",".join("?" * len(batch))
                for identity, blob in db.execute(
                        f"SELECT id, embedding FROM _raw_chunks WHERE id IN ({marks}) "
                        f"AND embedding IS NOT NULL", batch):
                    v = np.frombuffer(blob, dtype=np.float32)[:self.width]
                    norm = float(np.linalg.norm(v))
                    if norm > 0:
                        out[identity] = v / norm
        finally:
            db.close()
        return out
