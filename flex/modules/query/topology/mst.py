"""Query-time minimum spanning tree on candidate embeddings."""

from flex.modules.query._tokens import too_few_candidates

# Parameters this token reads: ``mst:threshold=0.3,min_candidates=5``.
PARAMS = {'min_candidates': int, 'threshold': float}
MAX_CANDIDATES = 5000


def compute_on_candidates(cand_ids, cand_vecs, modifiers=None,
                          min_candidates=5, threshold=0.3):
    """Compute MST spine, leaves, and hubs on candidate vectors.

    Returns {position: {_mst_role, _mst_degree, _spine_position, _mst_parent,
    _mst_distance}} enrichment dict: the tree's edges are (id, _mst_parent),
    or a ``_mst_notice`` on every candidate when there are too few of them.
    """
    if len(cand_ids) < min_candidates:
        return too_few_candidates('mst', len(cand_ids), min_candidates)

    from flex.manage.topology import compute_mst

    mst_result = compute_mst(cand_ids, cand_vecs, threshold=threshold)
    spine_order = {sid: i for i, sid in enumerate(mst_result.get('spine', []))}
    leaf_set = set(mst_result.get('leaves', []))
    degree = mst_result.get('degree', {})
    parent = mst_result.get('parent', {})

    enrichment = {}
    for pos, sid in enumerate(cand_ids):
        role = ('spine' if sid in spine_order else 'leaf' if sid in leaf_set
                else 'isolated' if degree.get(sid) == 0 else 'inner')
        up, distance = parent.get(sid, (None, None))
        enrichment[pos] = {
            '_mst_role': role,
            '_mst_degree': degree.get(sid, 0),
            '_spine_position': spine_order.get(sid),
            '_mst_parent': up,
            '_mst_distance': distance,
        }
    return enrichment
