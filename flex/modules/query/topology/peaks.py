"""Query-time HDBSCAN density peaks on candidate embeddings."""

import numpy as np

from flex.modules.query._tokens import too_few_candidates

# Parameters this token reads:
# ``peaks:min_cluster_size=5,min_samples=3,min_candidates=20``.
PARAMS = {'min_candidates': int, 'min_cluster_size': int, 'min_samples': int}
MAX_CANDIDATES = 5000


def compute_on_candidates(cand_ids, cand_vecs, modifiers=None,
                          min_candidates=20, min_cluster_size=5, min_samples=3):
    """Find HDBSCAN cluster extremes (strange attractors) on candidate vectors.

    Returns {position: {_cluster_id, _is_attractor}} enrichment dict, or a
    ``_peaks_notice`` on every candidate when there are too few of them.  A
    missing scikit-learn is an error, not an empty result.
    """
    if len(cand_ids) < min_candidates:
        return too_few_candidates('peaks', len(cand_ids), min_candidates)

    try:
        from sklearn.cluster import HDBSCAN
    except ImportError as exc:
        raise RuntimeError(
            f"the peaks token needs scikit-learn, which is not installed ({exc})"
        ) from exc

    clusterer = HDBSCAN(
        min_cluster_size=min_cluster_size, min_samples=min_samples,
        metric='euclidean', copy=True)
    cluster_labels = clusterer.fit_predict(cand_vecs)

    # Per cluster, find the point farthest from centroid (strange attractor)
    unique_labels = set(cluster_labels)
    unique_labels.discard(-1)  # noise
    attractors = set()
    for cl in unique_labels:
        members = np.where(cluster_labels == cl)[0]
        centroid = cand_vecs[members].mean(axis=0)
        dists = np.linalg.norm(cand_vecs[members] - centroid, axis=1)
        attractor_pos = members[np.argmax(dists)]
        attractors.add(int(attractor_pos))

    enrichment = {}
    for pos in range(len(cand_ids)):
        enrichment[pos] = {
            '_cluster_id': int(cluster_labels[pos]) if cluster_labels[pos] >= 0 else None,
            '_is_attractor': 1 if pos in attractors else 0,
        }
    return enrichment
