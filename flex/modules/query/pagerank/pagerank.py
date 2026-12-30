"""Query-time PageRank on candidate embedding subgraph."""

from flex.modules.query.graph import similarity_graph
from flex.modules.query._tokens import no_structure, too_few_candidates

# Parameters this token reads: ``pagerank:k=10,threshold=0.3,min_candidates=3``.
PARAMS = {'min_candidates': int, 'threshold': float, 'k': int}
MAX_CANDIDATES = 5000


def compute_on_candidates(cand_ids, cand_vecs, modifiers=None,
                          min_candidates=3, threshold=0.3, k=10):
    """Run PageRank on pairwise similarity of candidate vectors.

    Returns {position: {_local_centrality: float}} enrichment dict, or a
    ``_pagerank_notice`` on every candidate when it cannot run.
    """
    if len(cand_ids) < min_candidates:
        return too_few_candidates('pagerank', len(cand_ids), min_candidates)

    import networkx as nx

    G = similarity_graph(cand_vecs, threshold, k)
    if G.number_of_edges() == 0:
        return no_structure(
            'pagerank', len(cand_ids),
            f'no pair of candidates is more similar than {threshold}')

    pr = nx.pagerank(G, weight='weight')
    return {int(node): {'_local_centrality': float(val)}
            for node, val in pr.items()}
