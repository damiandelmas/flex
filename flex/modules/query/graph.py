"""The similarity graph the structural tokens read."""

import numpy as np


def similarity_graph(vecs, threshold: float, k: int):
    """A networkx graph over the rows of ``vecs`` (unit vectors).

    Each row keeps edges to its ``k`` most similar rows (an edge either end keeps
    is kept), and only those more similar than ``threshold``.  ``k=0`` keeps
    every pair above the threshold.  Text embeddings are nearly all alike, so a
    threshold alone gives an almost complete graph with no structure in it.
    """
    import networkx as nx

    n = len(vecs)
    sims = vecs @ vecs.T
    np.fill_diagonal(sims, -np.inf)
    keep = sims > threshold
    if 0 < k < n - 1:
        nearest = np.zeros_like(keep)
        np.put_along_axis(nearest, np.argpartition(-sims, k - 1, axis=1)[:, :k], True, axis=1)
        keep &= nearest | nearest.T
    rows, cols = np.where(np.triu(keep, k=1))
    graph = nx.Graph()
    graph.add_nodes_from(range(n))
    graph.add_weighted_edges_from(
        (int(r), int(c), float(sims[r, c])) for r, c in zip(rows, cols))
    return graph
