"""Query-time Louvain community detection on candidate embeddings."""

from flex.modules.query.graph import similarity_graph
from flex.modules.query._tokens import no_structure, too_few_candidates

# Parameters this token reads: ``communities:k=10,threshold=0.5,min_candidates=3``.
PARAMS = {'min_candidates': int, 'threshold': float, 'k': int}
MAX_CANDIDATES = 5000


def compute_on_candidates(cand_ids, cand_vecs, modifiers=None,
                          min_candidates=3, threshold=0.5, k=10):
    """Run Louvain on pairwise similarity of candidate vectors.

    Returns {position: {_community: int}} enrichment dict, or a
    ``_communities_notice`` on every candidate when it cannot run.
    """
    if len(cand_ids) < min_candidates:
        return too_few_candidates('communities', len(cand_ids), min_candidates)

    import networkx as nx

    G = similarity_graph(cand_vecs, threshold, k)
    if G.number_of_edges() == 0:
        return no_structure(
            'communities', len(cand_ids),
            f'no pair of candidates is more similar than {threshold}')

    comms = sorted(nx.community.louvain_communities(G, seed=42),
                   key=lambda c: (-len(c), min(c)))   # 0 is the largest
    enrichment = {}
    for ci, comm in enumerate(comms):
        for node in comm:
            enrichment[int(node)] = {'_community': ci}
    return enrichment
