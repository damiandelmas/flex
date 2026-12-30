"""General presets: no fixed row cap, cut or rounding; limits are declared
parameters, and a preset states what it returns."""

import sqlite3
import struct
from pathlib import Path

import pytest

from flex.retrieve.presets import PresetLoader, install_presets, parse_preset
from tests.through_flexsql import ask

PRESETS = Path(__file__).resolve().parents[1] / "flex" / "retrieve" / "presets" / "general"


@pytest.fixture
def cell():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(
        """
        CREATE TABLE _presets (name TEXT PRIMARY KEY, description TEXT, params TEXT, sql TEXT);
        CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp INTEGER);
        CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, title TEXT, embedding BLOB, file_date TEXT);
        CREATE TABLE _edges_source (chunk_id TEXT, source_id TEXT);
        CREATE TABLE _enrich_source_graph (
            source_id TEXT PRIMARY KEY, centrality REAL, community_id INTEGER,
            is_hub INTEGER, is_bridge INTEGER);
        CREATE TABLE _ops (operation TEXT, target TEXT, timestamp INTEGER, rows_affected INTEGER);
        """
    )
    install_presets(db, PRESETS, record_operation=False)
    return db


def _run(db, query, params=None):
    return ask(db, query + "".join(f" {k}={v}" for k, v in (params or {}).items()))


def _graph(db, n):
    for i in range(n):
        source = f"{i:02d}-" + "abcdef0123456789" * 2   # long source ids
        db.execute("INSERT INTO _raw_sources VALUES (?,?,NULL,NULL)", (source, f"s{i}"))
        db.execute(
            "INSERT INTO _enrich_source_graph VALUES (?,?,?,?,?)",
            (source, 0.123456789 + i / 1000, i, 1, 1),
        )
    return n


# --- bridges ---------------------------------------------------

def test_bridges_returns_every_bridge_with_full_ids_and_unrounded_centrality(cell):
    _graph(cell, 30)

    rows = _run(cell, "@bridges")

    assert len(rows) == 30                       # not the top 20
    assert all(len(r["session"]) == 35 for r in rows)  # the whole source_id
    assert rows[-1]["centrality"] == pytest.approx(0.123456789)
    assert any(round(r["centrality"], 4) != r["centrality"] for r in rows)


def test_bridges_limit_is_a_declared_parameter(cell):
    _graph(cell, 30)

    assert len(_run(cell, "@bridges limit=5")) == 5
    assert len(_run(cell, "@bridges", params={"limit": 7})) == 7


def test_bridges_session_joins_back_to_raw_sources(cell):
    _graph(cell, 3)

    rows = _run(cell, "@bridges")

    for row in rows:
        assert cell.execute(
            "SELECT 1 FROM _raw_sources WHERE source_id = ?", (row["session"],)
        ).fetchone()


# --- genealogy -------------------------------------------------

def _chunks(db, n, text="x" * 1000):
    _graph(db, 3)
    sources = [r[0] for r in db.execute("SELECT source_id FROM _raw_sources")]
    for i in range(n):
        db.execute("INSERT INTO _raw_chunks VALUES (?,?,NULL,?)",
                   (f"c{i}", f"concept {text} {i}", 1_700_000_000 + i))
        db.execute("INSERT INTO _edges_source VALUES (?,?)", (f"c{i}", sources[i % 3]))


def test_genealogy_returns_every_matching_chunk_whole_by_default(cell):
    _chunks(cell, 12)

    out = {q["query"]: q["results"] for q in _run(cell, "@genealogy concept=concept")}

    assert len(out["excerpts"]) == 12            # not the 5 most recent
    assert all(r["chars"] == len(r["excerpt"]) for r in out["excerpts"])  # not cut at 300
    assert max(r["chars"] for r in out["excerpts"]) > 1000
    assert len(out["hub_sources"]) == 3          # all hubs, not 10 (only 3 exist)


def test_genealogy_hub_cap_is_not_ten(cell):
    _graph(cell, 14)
    for i, (sid,) in enumerate(cell.execute("SELECT source_id FROM _raw_sources").fetchall()):
        cell.execute("INSERT INTO _raw_chunks VALUES (?,?,NULL,?)", (f"h{i}", "concept", i))
        cell.execute("INSERT INTO _edges_source VALUES (?,?)", (f"h{i}", sid))

    out = {q["query"]: q["results"] for q in _run(cell, "@genealogy concept=concept")}

    assert len(out["hub_sources"]) == 14


def test_genealogy_limits_and_cut_are_declared_and_labelled(cell):
    _chunks(cell, 12)

    out = {q["query"]: q["results"] for q in _run(
        cell, "@genealogy concept=concept excerpt_limit=3 excerpt_chars=40")}

    assert len(out["excerpts"]) == 3
    row = out["excerpts"][0]
    assert len(row["excerpt"]) == 40 and row["chars"] > 1000   # the cut says what it cut
    assert row["chunk_id"] == "c11"                            # newest first


# --- health ------------------------------------------------------------

def _ops(db, n):
    db.executemany("INSERT INTO _ops VALUES (?,?,?,?)",
                   [("op", f"t{i}", 1_700_000_000 + i, i) for i in range(n)])


def test_health_recent_ops_states_its_ten_and_can_be_changed(cell):
    _ops(cell, 25)
    preset = PresetLoader(cell).load("health")

    out = {q["query"]: q["results"] for q in _run(cell, "@health")}

    assert "10 newest" in preset["description"]
    assert len(out["recent_ops"]) == 10
    out = {q["query"]: q["results"] for q in _run(cell, "@health recent_ops=-1")}
    assert len(out["recent_ops"]) == 25


# --- orient ----------------------------------------------------

def _orient(db, **params):
    return {q["query"]: q["results"] for q in _run(db, "@orient", params=params or None)}


def test_orient_lists_every_hub_and_community_by_default(cell):
    _graph(cell, 15)

    out = _orient(cell)

    assert len(out["hubs"]) == 15                # not 10
    assert len(out["communities"]) == 15         # not 8
    assert all(round(r["centrality"], 4) != r["centrality"] for r in out["hubs"][:5])


def test_orient_limits_are_declared_parameters(cell):
    _graph(cell, 15)

    out = _orient(cell, hub_limit=4, community_limit=2)

    assert len(out["hubs"]) == 4 and len(out["communities"]) == 2


def test_orient_description_does_not_claim_to_be_full_while_cut(cell):
    assert "Full" not in PresetLoader(cell).load("orient")["description"]


def _vec(n):
    return struct.pack(f"{n}f", *([0.5] * n))


def test_orient_states_the_cells_own_serving_dimension(cell):
    cell.execute("INSERT INTO _raw_chunks VALUES ('a','x',?,1)", (_vec(8),))
    cell.execute("INSERT INTO _meta VALUES ('vec:serve_dim','4')")

    rows = _orient(cell)["query_surface"]
    text = " ".join(f"{r['name']} {r['columns']} {r['note']}" for r in rows)

    assert "text -> float32[8]" in text           # the column's actual width
    assert "vec_slice(llm_embed_generate('search_query: ' || :q), 0, 4)" in text
    assert "768" not in text and "256" not in text


def test_orient_falls_back_to_the_stored_width_when_no_serving_dimension_is_declared(cell):
    cell.execute("INSERT INTO _raw_chunks VALUES ('a','x',?,1)", (_vec(12),))

    rows = _orient(cell)["query_surface"]
    text = " ".join(f"{r['name']} {r['columns']} {r['note']}" for r in rows)

    assert "0, 12)" in text


def test_preset_descriptions_name_their_parameters():
    for name in ("bridges", "genealogy", "health", "orient"):
        parsed = parse_preset((PRESETS / f"{name}.sql").read_text(), name)
        assert parsed["params"], name
