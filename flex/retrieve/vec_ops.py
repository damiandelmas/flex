"""
Flex Vector Operations — SQL-accessible semantic search.

Bridges the scoring engine into SQLite via virtual table registration.
The scoring engine lives in score.

SQL usage (new — token-based):
    vec_ops('similar:auth')                                   -- cosine search
    vec_ops('similar:auth diverse suppress:jwt decay:7')       -- composed
    vec_ops('centroid:id1,id2 diverse')                       -- centroid search
    vec_ops('similar:auth diverse', 'SELECT id FROM chunks WHERE type = ''file''')

SQL usage (legacy — still supported):
    vec_ops('_raw_chunks', 'auth')
    vec_ops('_raw_chunks', 'auth', 'diverse unlike:jwt', 'SELECT id FROM ...')
"""

import json
import hashlib
import os
import re
import sqlite3
import sys
import tempfile
import time
import uuid
from datetime import datetime
from pathlib import Path

import numpy as np
from typing import Optional, List, Dict, Any

from flex.retrieve.score import parse_modifiers, score_candidates, _mmr_select

_TOKEN_RESOLVER = None
_EXTRA_BOUNDARIES = None


try:
    from flex.modules.query import resolve_token, registered_token_names
    _TOKEN_RESOLVER = resolve_token
    _EXTRA_BOUNDARIES = registered_token_names()
except ImportError:
    pass


def _registered_token_names():
    if _TOKEN_RESOLVER is None:
        return _EXTRA_BOUNDARIES
    try:
        from flex.modules.query import registered_token_names
        return registered_token_names()
    except ImportError:
        return _EXTRA_BOUNDARIES


# ── Modulation-token validation (Issue 2) ──────────────────────────────────
# Directive names that take an integer value.
_INT_DIRECTIVES = {'decay', 'pool', 'recent', 'limit'}
# All recognized directive names (canonical + legacy aliases).
_KNOWN_DIRECTIVES = {
    'similar', 'decay', 'suppress', 'centroid', 'pool', 'from', 'to',
    'diverse', 'recent', 'unlike', 'like', 'limit',
}
# Names eligible for typo (edit-distance) matching. Short names (from, to, pool,
# like) are excluded — they false-positive against ordinary colon tokens
# (e.g. 'foo:' is edit-distance 2 from 'pool'). Only names len>=5 participate,
# and only candidate tokens len>=5 are checked, so kind:/community:/frobnicate:
# stay treated as query text, not flagged.
_FUZZY_DIRECTIVES = {
    'similar', 'suppress', 'centroid', 'diverse', 'recent', 'unlike', 'decay',
    'limit',
}


def _is_int(value: str) -> bool:
    try:
        int(value)
        return True
    except (TypeError, ValueError):
        return False


def _levenshtein(a: str, b: str) -> int:
    if a == b:
        return 0
    if not a:
        return len(b)
    if not b:
        return len(a)
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        cur = [i]
        for j, cb in enumerate(b, 1):
            cur.append(min(prev[j] + 1, cur[j - 1] + 1,
                           prev[j - 1] + (ca != cb)))
        prev = cur
    return prev[-1]


def _strip_text_directive_bodies(token_str, known_names):
    """Remove the multi-word free-text bodies of the text directives
    (similar:/suppress:/centroid: and the from:…to: trajectory) up to the next
    directive boundary, mirroring parse_modifiers()'s span extraction. Those
    bodies are query text, not structured tokens, so the validator must not
    inspect the `word:value` shapes inside them (e.g. 'similar:car decal:sticker
    printing' — 'decal:sticker' is query text, not a typo'd directive)."""
    s = token_str.replace('unlike:', 'suppress:').replace('like:', 'centroid:') \
                 .replace('limit:', 'pool:')
    s = re.sub(r'\brecent:', 'decay:', s)
    core = r'diverse|decay:|suppress:|centroid:|pool:|from:|similar:'
    if known_names:
        core = core + '|' + '|'.join(re.escape(n) for n in known_names)
    # from:…to:… trajectory (spans two directives) then the single-body directives
    s = re.sub(r'from:.*?\s+to:.*?(?=\s+(?:' + core + r')\b|\s*$)', ' ', s)
    for name in ('similar', 'suppress'):
        s = re.sub(name + r':.*?(?=\s+(?:' + core + r')\b|\s*$)', ' ', s)
    # centroid: is a SINGLE whitespace-delimited token (centroid:id1,id2), not a
    # multi-word span — mirror parse_modifiers()'s split() so a typo directly
    # following it (centroid:id1 decey:5) is not absorbed and still gets flagged.
    s = re.sub(r'\bcentroid:\S*', ' ', s)
    return s


def _validate_modulation_tokens(token_str, known_names):
    """Detect typo'd or malformed modulation tokens BEFORE they silently
    degrade a vec_ops query (Issue 2). Returns an error dict, or None if clean.

    Flags only high-confidence mistakes:
      - a known integer directive with a non-integer value (decay:notanumber),
      - a colon token (len>=5) that is edit-distance <=2 from a known directive
        but not an exact match (decey: -> decay, supress: -> suppress).

    Arbitrary unknown colon tokens far from any directive (kind:, community:,
    frobnicate:) and the multi-word values of text directives (similar:/suppress:
    /from:/to:/centroid:) are left untouched as query text.
    """
    if not token_str:
        return None
    # Text-directive bodies are free query text — strip them first so their
    # word:value spans aren't validated as structured tokens (parity with parser).
    token_str = _strip_text_directive_bodies(token_str, known_names)
    known = set(_KNOWN_DIRECTIVES)
    known.update(n.lower() for n in (known_names or []))
    problems = []
    for tok in token_str.split():
        if ':' not in tok:
            continue
        name, _, value = tok.partition(':')
        name_l = name.lower()
        if name_l in _INT_DIRECTIVES:
            if value != '' and not _is_int(value):
                problems.append({
                    "token": tok,
                    "reason": f"'{name}:' expects an integer value, got '{value}'",
                })
            continue
        if name_l in known:
            continue  # recognized directive or registered structural token
        if len(name_l) >= 5:
            best_d, best_name = min(
                ((_levenshtein(name_l, d), d) for d in _FUZZY_DIRECTIVES),
                default=(99, None))
            if best_d <= 2:
                problems.append({
                    "token": tok,
                    "reason": f"unknown directive '{name}:' — did you mean "
                              f"'{best_name}:'?",
                })
    if problems:
        return {
            "error": "vec_ops: unrecognized or malformed modulation token(s). "
                     "Fix or remove the token — it would otherwise be embedded "
                     "as query noise or silently ignored.",
            "unrecognized_tokens": problems,
        }
    return None


def _coerce_timestamp(value) -> Optional[float]:
    """Best-effort timestamp coercion for mixed-format legacy cells."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)

    text = str(value).strip()
    if not text:
        return None

    try:
        return float(text)
    except ValueError:
        pass

    # Legacy markdown/doc cells sometimes stored human-readable timestamps.
    cleaned = re.sub(r'\s*\([^)]+\)\s*', ' ', text).strip()
    for fmt in (
        "%Y/%m/%d %H:%M",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M:%S",
    ):
        try:
            return datetime.strptime(cleaned, fmt).timestamp()
        except ValueError:
            continue

    # Unparseable: the row keeps an unknown (NaN) timestamp.  It is never
    # turned into 0.0 (1970), and temporal decay reports how many rows it
    # could not date.
    print(f"VectorCache: non-epoch timestamp {text!r} kept as unknown", file=sys.stderr)
    return None


def _mask_sql_data(sql: str) -> str:
    """Blank SQL strings, quoted identifiers, and comments without moving bytes.

    Materializers only need to recognize calls in executable SQL.  Keeping the
    result the same length lets matches found in the mask slice the original SQL
    directly, avoiding a parser dependency and the false positives caused by
    documentation literals in presets.
    """
    masked = list(sql)
    i = 0
    while i < len(sql):
        c = sql[i]
        if c == '-' and i + 1 < len(sql) and sql[i + 1] == '-':
            end = sql.find('\n', i + 2)
            end = len(sql) if end < 0 else end
            masked[i:end] = ' ' * (end - i)
            i = end
            continue
        if c == '/' and i + 1 < len(sql) and sql[i + 1] == '*':
            end = sql.find('*/', i + 2)
            end = len(sql) if end < 0 else end + 2
            masked[i:end] = ' ' * (end - i)
            i = end
            continue
        if c in ("'", '"', '`'):
            quote = c
            start = i
            i += 1
            while i < len(sql):
                if sql[i] == quote:
                    if i + 1 < len(sql) and sql[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            masked[start:i] = ' ' * (i - start)
            continue
        if c == '[':
            start = i
            end = sql.find(']', i + 1)
            i = len(sql) if end < 0 else end + 1
            masked[start:i] = ' ' * (i - start)
            continue
        i += 1
    return ''.join(masked)


_VEC_OPS_CALL_RE = re.compile(r'\bvec_ops\s*\(', re.IGNORECASE)


def _find_vec_ops_call(sql: str):
    """Return the executable-SQL mask and first vec_ops call, if present."""
    code = _mask_sql_data(sql)
    return code, _VEC_OPS_CALL_RE.search(code)


def query_uses_vec_ops(sql: str) -> bool:
    """Whether executable SQL contains a vec_ops call.

    Strings, quoted identifiers, and comments are excluded using the same
    byte-preserving mask as the materializer, so query intent cannot drift
    from the syntax the materializer recognizes.
    """
    _code, call = _find_vec_ops_call(sql)
    return call is not None


# Forms other than vec_ops() that score against a cell's vectors. A module
# whose materializer does so declares its form here; the query path then warms
# the cell's cache for it and refreshes that cache when the cell has moved on,
# exactly as it does for vec_ops().
# The adopted extensions' own functions are vector forms too: a query that embeds
# a question with sqlite-ai or scores with sqlite-vec gets the same connection
# setup as vec_ops(), so the same SQL runs on the engine as on the flexSQL shell.
_VECTOR_FORMS: set[str] = {
    "llm_embed_generate",
    "vec_distance_l2", "vec_distance_cosine", "vec_distance_l1", "vec_distance_hamming",
    "vec_normalize", "vec_slice", "vec_add", "vec_sub", "vec_quantize_int8", "vec_f32",
}


def declare_vector_form(name: str) -> None:
    if name and name.isidentifier():
        _VECTOR_FORMS.add(name.lower())


def query_uses_vector_form(sql: str) -> bool:
    """Whether executable SQL calls vec_ops() or a declared vector form."""
    if query_uses_vec_ops(sql):
        return True
    if not _VECTOR_FORMS:
        return False
    pattern = r"\b(?:" + "|".join(sorted(_VECTOR_FORMS)) + r")\s*\("
    return re.search(pattern, _mask_sql_data(sql), re.IGNORECASE) is not None


def materialize_vec_ops(db, sql: str) -> str:
    """Transparently materialize vec_ops() as a temp table.

    AI writes:  FROM vec_ops('_raw_chunks', 'query') v
    Becomes:    FROM _vec_results v  (temp table with id TEXT, score REAL)

    Returns original SQL unchanged if no vec_ops table source found.
    Returns JSON error string if vec_ops returns an error (bad pre-filter, etc).
    Skips if wrapped in json_each() (backward compat).
    Only triggers when vec_ops appears as a table source (after FROM/JOIN).
    """
    code, start = _find_vec_ops_call(sql)
    lower = code.lower()

    # json_each(vec_ops(...)) — explicit pattern, don't touch
    if 'json_each' in lower:
        return sql

    # Find vec_ops(...) call — balanced paren matching for quoted strings
    if not start:
        return sql

    # Only materialize when used as a table source
    before = code[:start.start()].rstrip().upper()
    if not (before.endswith('FROM') or before.endswith('JOIN') or before.endswith(',')):
        return json.dumps({"error":
            "vec_ops must be used as a table source (after FROM or JOIN), "
            "not as a scalar expression. "
            "Correct: SELECT v.id, v.score FROM vec_ops('similar:query text') v"})

    # Parentheses inside data/comments are blank in ``code``, so balance only
    # executable punctuation while slicing the corresponding original text.
    paren_start = start.end() - 1
    depth = 0
    end_pos = None
    i = paren_start
    while i < len(code):
        c = code[i]
        if c == '(':
            depth += 1
        elif c == ')':
            depth -= 1
            if depth == 0:
                end_pos = i + 1
                break
        i += 1
    if end_pos is None:
        return sql

    # Execute the vec_ops call as a scalar to get JSON
    call_expr = sql[start.start():end_pos]
    try:
        row = db.execute(f"SELECT {call_expr}").fetchone()
        if not row or not row[0]:
            return sql
        results = json.loads(row[0])
    except Exception as e:
        return json.dumps({"error": f"vec_ops execution failed: {e}"})

    # Handle error JSON from vec_ops — surface it directly
    if not isinstance(results, list):
        if isinstance(results, dict) and 'error' in results:
            return json.dumps(results)
        return sql
    # An empty result is an empty set, not an error: the query ran and
    # nothing matched.  The relation below keeps its columns so the outer SQL
    # still runs against it.

    # Populate temp table (unique name per call for HTTP concurrency)
    # Dynamic column construction: discover all _-prefixed columns
    # and build the schema automatically. Any enrichment can emit columns.
    tmp_name = f"_vec_results_{uuid.uuid4().hex[:8]}"

    base_cols = [('id', 'TEXT PRIMARY KEY'), ('score', 'REAL')]
    try:
        from flex.meta import has_retrieval_world

        is_world = has_retrieval_world(db)
    except (ImportError, sqlite3.DatabaseError):
        is_world = False
    if is_world:
        if any(
            result.get('cell_id') is None or result.get('native_id') is None
            for result in results
        ):
            return json.dumps({
                "error": "retrieval world vec_ops returned incomplete coordinates"
            })
        base_cols.extend([('cell_id', 'TEXT'), ('native_id', 'TEXT')])
    extra_cols = []
    if results:
        # Enrichment keys can differ per row (a notice may sit on some rows),
        # so take the union rather than the first row's keys.
        keys = sorted({k for r in results for k in r})
        for key in keys:
            if key.startswith('_'):
                # Find first non-None value across results for type inference
                val = next((r[key] for r in results if r.get(key) is not None), None)
                if val is None or isinstance(val, (bool, int)):
                    extra_cols.append((key, 'INTEGER'))
                elif isinstance(val, float):
                    extra_cols.append((key, 'REAL'))
                else:
                    extra_cols.append((key, 'TEXT'))

    all_cols = base_cols + extra_cols
    col_defs = ', '.join(f'[{name}] {typ}' for name, typ in all_cols)
    db.execute(f"CREATE TEMP TABLE [{tmp_name}] ({col_defs})")

    col_names = [c[0] for c in all_cols]
    placeholders = ', '.join('?' * len(col_names))
    db.executemany(
        f"INSERT INTO [{tmp_name}] ({', '.join(f'[{c}]' for c in col_names)}) VALUES ({placeholders})",
        [tuple(r.get(c) for c in col_names) for r in results]
    )

    # Rewrite: replace vec_ops(...) with temp table
    return sql[:start.start()] + tmp_name + sql[end_pos:]


