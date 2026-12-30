"""Structural tokens give the known answer on a known shape, and refuse a size
beyond their limit."""

import numpy as np
import pytest

from flex.modules.query import registered_token_names, resolve_token


def _unit(m):
    m = np.asarray(m, dtype=np.float32)
    return m / np.linalg.norm(m, axis=1, keepdims=True)


def _run(token, vecs, **params):
    ids = [f"r{i}" for i in range(len(vecs))]
    out = resolve_token(token, ids, vecs, {"token_params": {token: params}} if params else {})
    return ids, [out[i] for i in range(len(vecs))]


def _two_clusters(n=30):
    """Two groups, every pair alike enough that a threshold alone keeps them all."""
    rng = np.random.default_rng(0)
    centres = np.array([[1, 1, 0] + [0] * 13, [1, 0, 1] + [0] * 13], dtype=float)
    return _unit(np.vstack([c + 0.08 * rng.standard_normal((n, 16)) for c in centres]))


def _ring(n=24):
    turn = np.linspace(0, 2 * np.pi, n, endpoint=False)
    return _unit(np.c_[np.cos(turn), np.sin(turn), np.full(n, 0.8)])


def _star(spokes=8):
    """Row 0 is alike to every other; the others are not alike to each other."""
    vecs = np.zeros((spokes + 1, spokes + 1), dtype=np.float32)
    vecs[0, 0] = 1
    for i in range(1, spokes + 1):
        vecs[i, 0], vecs[i, i] = 0.5, np.sqrt(0.75)
    return vecs


def test_every_token_is_registered():
    assert {"communities", "pagerank", "mst", "homology", "peaks",
            "local_communities", "local_pagerank"} <= registered_token_names()


def test_two_clusters_are_two_communities():
    _, rows = _run("communities", _two_clusters())
    found = [r["_community"] for r in rows]
    assert len(set(found[:30])) == 1 and len(set(found[30:])) == 1
    assert found[0] != found[30]


def test_two_clusters_are_two_peak_clusters():
    pytest.importorskip("sklearn")
    _, rows = _run("peaks", _two_clusters())
    first = {r["_cluster_id"] for r in rows[:30]} - {None}
    second = {r["_cluster_id"] for r in rows[30:]} - {None}
    assert first and second and not first & second
    assert any(r["_is_attractor"] for r in rows)


def test_the_neighbour_graph_cuts_what_a_threshold_keeps():
    from flex.modules.query.graph import similarity_graph

    vecs = _two_clusters()
    assert similarity_graph(vecs, 0.3, 0).number_of_edges() > 60 * 20
    assert similarity_graph(vecs, 0.3, 10).number_of_edges() <= 60 * 10


def test_the_centre_of_a_star_ranks_first_and_is_the_trees_hub():
    ids, rank = _run("pagerank", _star())
    assert max(range(9), key=lambda i: rank[i]["_local_centrality"]) == 0

    ids, tree = _run("mst", _star())
    assert tree[0]["_mst_degree"] == 8
    # The root is an end of the longest path, a spoke; every other edge meets the centre.
    assert sum(row["_mst_parent"] == ids[0] for row in tree) == 7
    assert [row["_mst_degree"] for row in tree[1:]] == [1] * 8


def test_the_spanning_tree_of_an_arc_is_the_arc_in_order():
    turn = np.linspace(0, 1.2, 12)
    order = np.random.default_rng(3).permutation(12)
    vecs = _unit(np.c_[np.cos(turn), np.sin(turn)])[order]
    _, rows = _run("mst", vecs)
    spine = [int(order[i]) for i in sorted(range(12), key=lambda i: rows[i]["_spine_position"])]
    assert spine in (list(range(12)), list(range(11, -1, -1)))
    assert sum(r["_mst_parent"] is not None for r in rows) == 11   # every edge once


def test_a_ring_is_one_hole_and_its_loop_goes_round_it():
    pytest.importorskip("ripser")
    ids, rows = _run("homology", _ring())
    assert {r["_hole_id"] for r in rows} == {0}
    assert all(r["_is_boundary"] and r["_significant"] and r["_persistence"] > 0.3 for r in rows)


def test_a_blob_has_no_loop_round_it():
    pytest.importorskip("ripser")
    vecs = _unit(np.c_[np.ones(20), np.linspace(-0.2, 0.2, 20)])
    _, rows = _run("homology", vecs)
    assert not any(r["_is_boundary"] for r in rows)


@pytest.mark.parametrize("token", ["communities", "pagerank", "mst", "homology", "peaks"])
def test_a_size_beyond_the_limit_is_refused_in_words(token):
    with pytest.raises(ValueError, match=f"{token} is limited to 20 rows and was given 24"):
        _run(token, _ring(), max_candidates="20")


NAMES = ["communities", "local_communities", "pagerank", "local_pagerank", "mst", "homology", "peaks"]


@pytest.mark.parametrize("written, text, tokens", [
    ("similar:how the mst works pool:50", "how the mst works", []),
    ("similar:what peaks in usage mean peaks pool:50", "what peaks in usage mean", ["peaks"]),
    ("similar:communities pool:20 communities", "communities", ["communities"]),
    ("similar:why pagerank changed", "why pagerank changed", []),
    ("similar:what we built mst homology diverse pool:5", "what we built", ["mst", "homology"]),
    ("similar:cats communities:threshold=0.4 mst", "cats", ["communities", "mst"]),
])
def test_a_shape_word_is_a_token_only_when_only_tokens_follow_it(written, text, tokens):
    from flex.retrieve.vec_compile import parse_tokens

    shell = parse_tokens(written, NAMES)

    assert shell["similar"] == text
    assert [token.split(":")[0] for token in shell["extra"]] == tokens


def test_the_same_holds_in_a_suppressed_text_and_a_direction():
    from flex.retrieve.vec_compile import parse_tokens

    written = "similar:x suppress:the peaks of usage from:old mst code to:new mst code pool:5"
    shell = parse_tokens(written, NAMES)

    assert shell["suppress"] == ["the peaks of usage"]
    assert (shell["from"], shell["to"]) == ("old mst code", "new mst code")
    assert shell["extra"] == []
