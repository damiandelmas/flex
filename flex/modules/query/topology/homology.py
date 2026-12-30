"""Query-time persistent homology on candidate embeddings."""

from flex.modules.query._tokens import too_few_candidates

# Parameters this token reads: ``homology:max_holes=20,min_candidates=10``.
# ``max_holes`` is unlimited unless set.
PARAMS = {'min_candidates': int, 'max_holes': int}
MAX_CANDIDATES = 2000


def compute_on_candidates(cand_ids, cand_vecs, modifiers=None,
                          min_candidates=10, max_holes=None):
    """Detect persistent holes in the candidate embedding space.

    Returns {position: {_hole_id, _persistence, _is_boundary, _significant}}
    enrichment dict.  When ``max_holes`` limits the holes kept, every candidate
    also carries ``_holes_found`` (how many there were) so the limit is visible.
    """
    if len(cand_ids) < min_candidates:
        return too_few_candidates('homology', len(cand_ids), min_candidates)

    from flex.manage.topology import compute_homology

    hom_result = compute_homology(cand_ids, cand_vecs, max_holes=max_holes)
    enrichment = {}

    for index, hole in enumerate(hom_result.get('holes', [])):
        for bid in hole.get('boundary_ids', []):
            # Holes come most persistent first; a row on several keeps that one.
            if bid in cand_ids and cand_ids.index(bid) not in enrichment:
                pos = cand_ids.index(bid)
                enrichment[pos] = {
                    '_hole_id': hole.get('hole_id', index),
                    '_persistence': hole['persistence'],
                    '_is_boundary': 1,
                    '_significant': 1 if hole.get('significant') else 0,
                }

    # Non-boundary chunks get defaults
    for pos in range(len(cand_ids)):
        if pos not in enrichment:
            enrichment[pos] = {
                '_hole_id': None, '_persistence': None,
                '_is_boundary': 0, '_significant': 0,
            }
    if max_holes is not None:
        found = hom_result.get('stats', {}).get('h1_total')
        if found is None:
            found = len(hom_result.get('holes', []))
        for pos in enrichment:
            enrichment[pos]['_holes_found'] = int(found)
    return enrichment
