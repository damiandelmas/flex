"""Contract tests for .flexpresets.json validation.

These assert the validation contract the compile build path relies on:
  - a user/late-bind preset survives validation (=> survives a rebuild once inserted)
  - stock presets are never shadowed
  - a malformed .flexpresets.json fails SAFE (never raises, never yields bad rows)
"""

import json
import pytest

from flex.retrieve.flexpresets import (
    validate_flexpresets,
    _sql_is_read_only,
    FLEXPRESETS_FILENAME,
)

STOCK = {"orient", "health", "digest", "story", "callers", "callees", "impact", "subtree"}


def _payload(*presets):
    return {"version": 1, "presets": list(presets)}


# --- happy path -------------------------------------------------------------

def test_valid_prose_preset_passes():
    r = validate_flexpresets(_payload({
        "name": "summaries", "description": "window summaries only", "params": "query",
        "sql": "SELECT k.snippet, c.source_id FROM keyword(:query) k JOIN chunks c ON k.id=c.id "
               "WHERE c.source_id LIKE '%/corpus/log-%-summary.md' LIMIT 20",
    }), stock_names=STOCK)
    assert r.ok
    assert len(r.valid) == 1
    row = r.valid[0]
    assert row["name"] == "summaries"
    assert row["source"] == "cell"          # provenance stamp for @orient labeling
    assert row["params"] == "query"


def test_late_bind_code_preset_passes_without_symbols_table():
    """CRITICAL: a code-cell @callers referencing _symbols (built later) must validate
    WITHOUT the table existing — validation is static, never executed."""
    r = validate_flexpresets(_payload({
        "name": "callers-of", "description": "who calls a symbol (late-bind via _symbols)",
        "params": "symbol",
        "sql": "WITH RECURSIVE c AS (SELECT caller FROM _symbols WHERE callee = :symbol) "
               "SELECT * FROM c",
    }), stock_names=STOCK)
    assert r.ok, r.skipped
    assert r.valid[0]["name"] == "callers-of"


def test_json_string_input_is_parsed():
    r = validate_flexpresets(json.dumps(_payload({
        "name": "x", "description": "d", "sql": "SELECT 1",
    })), stock_names=STOCK)
    assert r.ok and len(r.valid) == 1


# --- fail-closed per entry --------------------------------------------------

def test_stock_name_is_never_shadowed():
    r = validate_flexpresets(_payload({
        "name": "orient", "description": "hijack", "sql": "SELECT 1",
    }), stock_names=STOCK)
    assert r.valid == []
    assert any("shadow" in reason for _, reason in r.skipped)


@pytest.mark.parametrize("sql", [
    "DELETE FROM _raw_chunks",
    "SELECT 1; DROP TABLE _meta",
    "UPDATE _meta SET value='x' WHERE key='embed'",
    "INSERT INTO _presets VALUES ('x','x','','SELECT 1')",
    "ATTACH DATABASE 'evil.db' AS e",
    "PRAGMA writable_schema=1",
    "CREATE TABLE t(x)",
])
def test_mutating_sql_rejected(sql):
    r = validate_flexpresets(_payload({
        "name": "bad", "description": "d", "sql": sql,
    }), stock_names=STOCK)
    assert r.valid == []
    assert r.skipped


def test_forbidden_keyword_inside_string_literal_is_allowed():
    """A legit SELECT whose LIKE body or column name merely CONTAINS a forbidden word
    must NOT be false-rejected (skeleton strips literals before scanning)."""
    ok, _ = _sql_is_read_only("SELECT updated_at FROM chunks WHERE content LIKE '%please update now%'")
    assert ok


def test_bad_name_rejected():
    for bad in ["Summaries", "sum maries", "@x", "-x", "sum;drop"]:
        r = validate_flexpresets(_payload({"name": bad, "description": "d", "sql": "SELECT 1"}),
                                 stock_names=STOCK)
        assert r.valid == [], bad


def test_missing_fields_rejected():
    r = validate_flexpresets(_payload(
        {"name": "a", "description": "d"},                 # no sql
        {"name": "b", "sql": "SELECT 1"},                   # no description
        {"description": "d", "sql": "SELECT 1"},            # no name
    ), stock_names=STOCK)
    assert r.valid == []
    assert len(r.skipped) == 3


def test_duplicate_name_within_file_rejected_second():
    r = validate_flexpresets(_payload(
        {"name": "dup", "description": "first", "sql": "SELECT 1"},
        {"name": "dup", "description": "second", "sql": "SELECT 2"},
    ), stock_names=STOCK)
    assert len(r.valid) == 1
    assert r.valid[0]["description"] == "first"
    assert any("duplicate" in reason for _, reason in r.skipped)


def test_one_bad_entry_does_not_sink_the_good_ones():
    r = validate_flexpresets(_payload(
        {"name": "good", "description": "d", "sql": "SELECT 1"},
        {"name": "orient", "description": "d", "sql": "SELECT 1"},   # shadow -> skipped
        {"name": "alsogood", "description": "d", "sql": "SELECT 2"},
    ), stock_names=STOCK)
    assert {row["name"] for row in r.valid} == {"good", "alsogood"}
    assert len(r.skipped) == 1


# --- malformed file fails SAFE (never raises, never corrupts) ---------------

@pytest.mark.parametrize("raw", [
    "{ not valid json",
    "[]",                       # not an object
    json.dumps({"presets": []}),                 # no version
    json.dumps({"version": 99, "presets": []}),  # unknown version
    json.dumps({"version": 1}),                  # no presets key
    json.dumps({"version": 1, "presets": "nope"}),
    "null",
])
def test_malformed_file_fails_safe(raw):
    r = validate_flexpresets(raw, stock_names=STOCK)   # must not raise
    assert r.valid == []
    assert r.skipped                                    # and says why


def test_default_filename():
    assert FLEXPRESETS_FILENAME == ".flexpresets.json"


# --- read-only is the authorizer's, not a word list's -----------------

def test_a_string_function_named_replace_is_a_valid_read():
    ok, reason = _sql_is_read_only("SELECT replace(title, 'a', 'b') AS t FROM chunks")
    assert ok, reason


def test_cte_bodies_and_function_calls_do_not_trip_the_shape_check():
    ok, reason = _sql_is_read_only(
        "WITH x AS (SELECT replace(a, 'b', 'c') AS a FROM t) SELECT a FROM x")
    assert ok, reason


def test_a_with_query_that_ends_in_a_write_is_refused_by_shape():
    ok, reason = _sql_is_read_only("WITH x AS (SELECT 1) DELETE FROM t")
    assert not ok and "DELETE" in reason


def test_what_the_shape_check_lets_through_is_still_denied_at_runtime():
    import sqlite3
    from flex.mcp_core import search_authorizer

    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE t (a)")
    db.execute("INSERT INTO t VALUES (1)")
    # Whatever the install-time check admits, writes are denied where they run.
    db.set_authorizer(search_authorizer)
    with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
        db.execute("DELETE FROM t")
    db.set_authorizer(None)
    assert db.execute("SELECT count(*) FROM t").fetchone()[0] == 1
