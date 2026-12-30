"""
Flex Topology — structural analysis of knowledge spaces.

Two consumers of the same embedding matrix that meditate.py builds:

1. Minimum Spanning Tree (MST)
   The "spine" of a knowledge space — the shortest path that connects
   all concepts. Diameter path = main conceptual arc. Leaves = terminal
   concepts. High-degree nodes = conceptual hubs.

2. Persistent Homology (H0, H1)
   Topological features of the knowledge space. H0 = connected components
   (how knowledge clusters). H1 = holes/loops (knowledge gaps — topics
   surrounded by related content but with nothing in the center).

Both accept token-modulated embeddings. Apply unlike/trajectory/diverse
modulation BEFORE feeding embeddings here to see different topologies:

    raw embeddings    → obvious structure
    unlike:X          → structure hidden under dominant theme X
    from:A to:B       → structure along a conceptual arc
    decay:N           → structure weighted by temporal decay

Output: dicts suitable for persistence or JSON serialization.
No side effects — caller decides what to persist.
"""

import numpy as np
import sqlite3
from typing import Optional


# ---------------------------------------------------------------------------
# Lazy imports
# ---------------------------------------------------------------------------

_ripser_mod = None


def _get_ripser():
    global _ripser_mod
    if _ripser_mod is None:
        try:
            import ripser
        except ImportError as exc:
            raise RuntimeError(
                "homology needs the ripser package; install getflex[shape]") from exc
        _ripser_mod = ripser
    return _ripser_mod


# ---------------------------------------------------------------------------
# Embedding loading + modulation
# ---------------------------------------------------------------------------

def load_embeddings(db: sqlite3.Connection, table: str = '_raw_sources',
                    id_col: str = 'source_id', embedding_col: str = 'embedding',
                    where: str = None, limit: int = None,
                    center: bool = False):
    """
    Load and normalize embeddings from a cell.

    Returns:
        (ids: list[str], emb_matrix: np.ndarray[N, D])
    """
    query = (
        f"SELECT [{id_col}], [{embedding_col}] FROM [{table}] "
        f"WHERE [{embedding_col}] IS NOT NULL"
    )
    if where:
        query += f" AND ({where})"
    if limit:
        query += f" LIMIT {limit}"
    rows = db.execute(query).fetchall()

    if not rows:
        return [], np.array([])

    # Detect embedding dimension from first valid row
    first_blob = rows[0][1]
    dim = len(first_blob) // 4  # float32

    ids = []
    embs = []
    for row in rows:
        blob = row[1]
        if blob and len(blob) == dim * 4:
            ids.append(row[0])
            embs.append(np.frombuffer(blob, dtype=np.float32))

    emb_matrix = np.vstack(embs)
    norms = np.linalg.norm(emb_matrix, axis=1, keepdims=True)
    emb_matrix = emb_matrix / (norms + 1e-10)

    if center:
        corpus_mean = emb_matrix.mean(axis=0)
        emb_matrix = emb_matrix - corpus_mean
        norms = np.linalg.norm(emb_matrix, axis=1, keepdims=True)
        norms[norms == 0] = 1
        emb_matrix = emb_matrix / norms

    return ids, emb_matrix


def _question(text: str, dim: int) -> np.ndarray:
    """A question vector at dim: sqlite-ai where it is installed, else the ONNX embedder."""
    from flex.retrieve import question
    if question.available():
        return question.embed(text, dim)
    from flex.onnx.embed import encode
    return encode(text, prefix='search_query: ', matryoshka_dim=dim)


def modulate_unlike(emb_matrix: np.ndarray, concept_text: str,
                    strength: float = 0.7) -> np.ndarray:
    """
    Suppress a concept direction from the embedding space.

    Projects each embedding onto the concept vector and subtracts
    a fraction of that projection. Re-normalizes after.

    Args:
        emb_matrix: [N, D] normalized embeddings
        concept_text: text to suppress
        strength: 0.0 = no effect, 1.0 = full suppression
    """
    concept_vec = np.squeeze(_question(concept_text, emb_matrix.shape[1]))
    concept_vec = concept_vec / (np.linalg.norm(concept_vec) + 1e-8)

    projections = emb_matrix @ concept_vec  # [N]
    modulated = emb_matrix - strength * np.outer(projections, concept_vec)

    norms = np.linalg.norm(modulated, axis=1, keepdims=True)
    norms[norms == 0] = 1
    return modulated / norms


def modulate_trajectory(emb_matrix: np.ndarray,
                        from_text: str, to_text: str) -> np.ndarray:
    """
    Project embeddings onto a conceptual direction vector.

    Computes from→to direction, projects all embeddings onto it.
    Retains only the component along that direction + a small
    residual to preserve some original structure.

    Args:
        emb_matrix: [N, D] normalized embeddings
        from_text: starting concept
        to_text: ending concept
    """
    from_vec = np.squeeze(_question(from_text, emb_matrix.shape[1]))
    to_vec = np.squeeze(_question(to_text, emb_matrix.shape[1]))
    direction = to_vec - from_vec
    direction = direction / (np.linalg.norm(direction) + 1e-8)

    # Project onto direction, keep 30% residual for structure
    projections = emb_matrix @ direction  # [N]
    projected = np.outer(projections, direction)
    modulated = 0.7 * projected + 0.3 * emb_matrix

    norms = np.linalg.norm(modulated, axis=1, keepdims=True)
    norms[norms == 0] = 1
    return modulated / norms


# ---------------------------------------------------------------------------
# Consumer 1: Minimum Spanning Tree
# ---------------------------------------------------------------------------

def compute_mst(ids: list, emb_matrix: np.ndarray,
                threshold: float = 0.3) -> dict:
    """
    Minimum spanning tree over the candidates, distance 1 - cosine.

    Pairs less similar than threshold have no edge, so the result can be a
    forest: the spine is the longest path of its largest tree.

    Returns:
        {
            'spine': [id, ...],           # diameter path, in order
            'leaves': [id, ...],          # degree-1 nodes
            'degree': {id: int},
            'parent': {id: (id, distance)},  # every edge once; roots absent
            'hubs': [(id, degree), ...],
            'edges': [(id_a, id_b, distance), ...],
            'stats': {nodes, edges, diameter, components, leaf_ratio}
        }
    """
    import networkx as nx
    from scipy.sparse.csgraph import minimum_spanning_tree

    n = len(ids)
    sims = emb_matrix @ emb_matrix.T
    # csgraph reads 0 as "no edge", so identical rows keep a tiny distance.
    distance = np.clip(1.0 - sims, 1e-9, None)
    distance[sims < threshold] = 0
    np.fill_diagonal(distance, 0)
    rows, cols = np.nonzero(np.triu(distance, k=1))
    tree = nx.Graph()
    tree.add_nodes_from(range(n))
    if len(rows):
        found = minimum_spanning_tree(np.triu(distance, k=1)).tocoo()
        tree.add_weighted_edges_from(
            (int(i), int(j), float(w)) for i, j, w in zip(found.row, found.col, found.data))

    trees = sorted(nx.connected_components(tree), key=lambda c: (-len(c), min(c))) if n else []
    spine = []
    if trees and len(trees[0]) > 1:
        # Two sweeps find a tree's longest path.
        def farthest(source):
            steps = nx.single_source_shortest_path_length(tree, source)
            return max(steps, key=steps.get)
        one = farthest(min(trees[0]))
        spine = nx.shortest_path(tree, one, farthest(one))

    parent = {}
    for i, members in enumerate(trees):
        root = spine[0] if i == 0 and spine else min(members)
        for up, node in nx.bfs_edges(tree, root):
            parent[ids[node]] = (ids[up], tree[up][node]['weight'])

    degree = {ids[i]: tree.degree(i) for i in range(n)}
    leaves = [i for i, d in degree.items() if d == 1]
    hubs = sorted(degree.items(), key=lambda x: x[1], reverse=True)[:max(5, n // 20)]
    return {
        'spine': [ids[i] for i in spine],
        'leaves': leaves,
        'degree': degree,
        'parent': parent,
        'hubs': hubs,
        'edges': [(ids[u], ids[v], d['weight']) for u, v, d in tree.edges(data=True)],
        'stats': {
            'nodes': n,
            'edges': tree.number_of_edges(),
            'diameter': len(spine),
            'components': len(trees),
            'leaf_ratio': len(leaves) / max(1, n),
        }
    }


# ---------------------------------------------------------------------------
# Consumer 2: Persistent Homology
# ---------------------------------------------------------------------------

def _loop_through(distance: np.ndarray, birth: float) -> list:
    """The vertices of one loop born at ``birth``: the edge of that length plus
    the shortest path (fewest edges) between its ends over edges no longer.

    A hole is a class of loops; this is one of them, not the only one.
    """
    born = np.argwhere(np.triu(distance == np.float32(birth), k=1))
    if not len(born):
        return []
    start, end = (int(i) for i in born[0])
    near = distance <= np.float32(birth)
    np.fill_diagonal(near, False)
    near[start, end] = near[end, start] = False   # the path goes the other way round
    came_from = np.full(len(distance), -1)
    came_from[start] = start
    frontier = [start]
    while frontier and came_from[end] < 0:
        reached = []
        for node in frontier:
            new = np.nonzero(near[node] & (came_from < 0))[0]
            came_from[new] = node
            reached.extend(int(i) for i in new)
        frontier = reached
    if came_from[end] < 0:
        return [start, end]
    loop = [end]
    while loop[-1] != start:
        loop.append(int(came_from[loop[-1]]))
    return loop


def compute_homology(ids: list, emb_matrix: np.ndarray,
                     max_holes: int = 20) -> dict:
    """
    Compute persistent homology of the knowledge space.

    H0 (dimension 0): connected components — how knowledge clusters merge.
    H1 (dimension 1): loops/holes — knowledge gaps surrounded by related
    content with nothing in the center.

    Each hole is characterized by:
    - birth/death: the similarity thresholds where it appears/closes
    - persistence: death - birth (higher = more significant gap)
    - boundary: chunks at the edge of the hole (topics surrounding the gap)

    Returns:
        {
            'holes': [
                {
                    'birth': float,
                    'death': float,
                    'persistence': float,
                    'boundary_ids': [id, ...],
                },
                ...
            ],
            'stats': {
                'h0_merges': int,
                'h1_total': int,
                'h1_significant': int,
                'max_persistence': float,
                'mean_persistence': float,
            }
        }
    """
    ripser = _get_ripser()

    n = len(ids)
    if n < 5:
        return {'holes': [], 'stats': {'h0_merges': 0, 'h1_total': 0}}

    # Distance matrix (1 - cosine similarity)
    sim_matrix = emb_matrix @ emb_matrix.T
    dist_matrix = 1.0 - sim_matrix
    np.fill_diagonal(dist_matrix, 0)
    dist_matrix = np.maximum(dist_matrix, 0)
    dist_matrix = (dist_matrix + dist_matrix.T) / 2

    # Run Rips filtration up to H1
    dist32 = dist_matrix.astype(np.float32)   # the precision ripser computes in
    result = ripser.ripser(dist_matrix, maxdim=1, distance_matrix=True)

    h0 = result['dgms'][0]
    h1 = result['dgms'][1]

    h0_finite = h0[np.isfinite(h0[:, 1])]

    if len(h1) == 0:
        return {
            'holes': [],
            'stats': {
                'h0_merges': len(h0_finite),
                'h1_total': 0,
                'h1_significant': 0,
                'max_persistence': 0,
                'mean_persistence': 0,
            }
        }

    # Rank holes by persistence
    persistence = h1[:, 1] - h1[:, 0]
    top_idx = np.argsort(-persistence)[:max_holes]

    # Significance threshold: mean + 1 std
    sig_threshold = persistence.mean() + persistence.std()

    holes = []
    for idx in top_idx:
        birth, death = float(h1[idx, 0]), float(h1[idx, 1])
        pers = death - birth

        boundary_ids = [ids[i] for i in _loop_through(dist32, birth)]

        holes.append({
            'birth': birth,
            'death': death,
            'persistence': pers,
            'significant': bool(pers >= sig_threshold),
            'boundary_ids': boundary_ids,
        })

    return {
        'holes': holes,
        'stats': {
            'h0_merges': len(h0_finite),
            'h1_total': len(h1),
            'h1_significant': int((persistence >= sig_threshold).sum()),
            'max_persistence': float(persistence.max()),
            'mean_persistence': float(persistence.mean()),
            'std_persistence': float(persistence.std()),
        }
    }


# ---------------------------------------------------------------------------
# Combined topology analysis
# ---------------------------------------------------------------------------

def analyze(db: sqlite3.Connection, table: str = '_raw_sources',
            id_col: str = 'source_id', limit: int = 500,
            center: bool = True, unlike: str = None,
            trajectory: tuple = None,
            mst_threshold: float = 0.3,
            max_holes: int = 20,
            where: str = None) -> dict:
    """
    Full topology analysis of a cell.

    Args:
        db: SQLite connection to cell
        table: embedding source table
        id_col: ID column name
        limit: max embeddings to load (homology is O(n^3))
        center: subtract corpus mean before analysis
        unlike: concept text to suppress (token modulation)
        trajectory: (from_text, to_text) for directional projection
        mst_threshold: minimum similarity for MST edges
        max_holes: max holes to report from homology
        where: SQL WHERE fragment to filter sources

    Returns:
        {
            'modulation': str,  # what modulation was applied
            'mst': {...},       # from compute_mst()
            'homology': {...},  # from compute_homology()
            'sample_size': int,
        }
    """
    ids, emb_matrix = load_embeddings(
        db, table=table, id_col=id_col, where=where,
        limit=limit, center=center
    )

    if len(ids) < 5:
        return {'error': 'insufficient_embeddings', 'count': len(ids)}

    # Token modulation
    modulation = 'raw'
    if unlike and trajectory:
        emb_matrix = modulate_unlike(emb_matrix, unlike)
        emb_matrix = modulate_trajectory(emb_matrix, *trajectory)
        modulation = f'unlike:{unlike} + from:{trajectory[0]} to:{trajectory[1]}'
    elif unlike:
        emb_matrix = modulate_unlike(emb_matrix, unlike)
        modulation = f'unlike:{unlike}'
    elif trajectory:
        emb_matrix = modulate_trajectory(emb_matrix, *trajectory)
        modulation = f'from:{trajectory[0]} to:{trajectory[1]}'

    mst = compute_mst(ids, emb_matrix, threshold=mst_threshold)
    homology = compute_homology(ids, emb_matrix, max_holes=max_holes)

    return {
        'modulation': modulation,
        'mst': mst,
        'homology': homology,
        'sample_size': len(ids),
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    """CLI entry point for topology analysis."""
    import argparse
    import json

    parser = argparse.ArgumentParser(
        description='Topology analysis of a flex database')
    parser.add_argument('cell', help='Database name')
    parser.add_argument('--unlike', default=None,
                        help='Concept to suppress (token modulation)')
    parser.add_argument('--from-concept', dest='from_concept', default=None,
                        help='Trajectory start concept')
    parser.add_argument('--to-concept', dest='to_concept', default=None,
                        help='Trajectory end concept')
    parser.add_argument('--limit', type=int, default=500,
                        help='Max embeddings to sample (default: 500)')
    parser.add_argument('--threshold', type=float, default=0.3,
                        help='MST similarity threshold (default: 0.3)')
    parser.add_argument('--holes', type=int, default=20,
                        help='Max holes to report (default: 20)')
    parser.add_argument('--json', action='store_true',
                        help='Output raw JSON instead of formatted report')
    parser.add_argument('--no-center', action='store_true',
                        help='Skip mean centering')
    args = parser.parse_args()

    # Resolve cell
    from flex.registry import resolve_cell
    cell_path = resolve_cell(args.cell)
    if not cell_path:
        print(f"Database '{args.cell}' not found.")
        return

    db = sqlite3.connect(str(cell_path))

    trajectory = None
    if args.from_concept and args.to_concept:
        trajectory = (args.from_concept, args.to_concept)

    result = analyze(
        db, limit=args.limit, center=not args.no_center,
        unlike=args.unlike, trajectory=trajectory,
        mst_threshold=args.threshold, max_holes=args.holes,
    )
    db.close()

    if args.json:
        # Serialize (skip non-JSON-safe bits)
        print(json.dumps(result, indent=2, default=str))
        return

    # Formatted report
    mod = result.get('modulation', 'raw')
    print(f"\nTopology Analysis (n={result['sample_size']}, modulation={mod})")

    # MST
    mst = result['mst']
    stats = mst.get('stats', {})
    print(f"\n{'=' * 60}")
    print(f"MINIMUM SPANNING TREE")
    print(f"{'=' * 60}")
    print(f"  Nodes: {stats.get('nodes', 0)}")
    print(f"  Components: {stats.get('components', 0)}")
    print(f"  Diameter: {stats.get('diameter', 0)} hops")
    print(f"  Leaf ratio: {stats.get('leaf_ratio', 0):.1%}")

    spine = mst.get('spine', [])
    if spine:
        print(f"\n  SPINE ({len(spine)} nodes):")
        for i, sid in enumerate(spine):
            c = "  ├── " if i < len(spine) - 1 else "  └── "
            print(f"{c}{sid[:80]}")

    hubs = mst.get('hubs', [])
    if hubs:
        print(f"\n  MST HUBS:")
        for sid, deg in hubs[:5]:
            print(f"    [{deg} branches] {sid[:80]}")

    # Homology
    hom = result['homology']
    hstats = hom.get('stats', {})
    print(f"\n{'=' * 60}")
    print(f"PERSISTENT HOMOLOGY")
    print(f"{'=' * 60}")
    print(f"  H1 holes: {hstats.get('h1_total', 0)}")
    print(f"  Significant: {hstats.get('h1_significant', 0)}")
    print(f"  Max persistence: {hstats.get('max_persistence', 0):.3f}")
    print(f"  Mean persistence: {hstats.get('mean_persistence', 0):.3f}")

    holes = hom.get('holes', [])
    sig_holes = [h for h in holes if h.get('significant')]
    if sig_holes:
        print(f"\n  SIGNIFICANT HOLES ({len(sig_holes)}):")
        for i, hole in enumerate(sig_holes):
            print(f"\n  Hole #{i + 1}: persistence={hole['persistence']:.3f} "
                  f"(birth={hole['birth']:.3f} death={hole['death']:.3f})")
            for bid in hole.get('boundary_ids', [])[:4]:
                print(f"    - {bid[:80]}")


if __name__ == '__main__':
    main()
