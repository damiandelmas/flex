---
name: flex
description: Query any named self-describing Flex database through its live SQL contract. Use when the user asks to search, inspect, traverse, compare, or recover knowledge from conversations, documents, code, context, wiki, Ledger, or another Flex database.
allowed-tools:
  - mcp__flex__flex
user-invocable: true
argument-hint: "database and request, e.g. 'ledger @orient', 'products about training', 'codex session 123'"
---

# Flex

Flex is a queryable world of registered knowledge databases. A database is a
self-describing SQLite database that retains its own objects, schema, authority,
and lifecycle. Databases may expose captured source material, compiled navigation,
authored annotations, relationships, full-text retrieval, semantic retrieval, or
some subset of those capabilities.

Use this skill for the general case: query the named database as it actually is.
Do not force a routing taxonomy, assume a universal schema, or flatten different
providers into one truth model. Narrower skills can add domain methodology when a
task clearly needs it; this remains the arbitrary-database doorway.

The normal transport is `mcp__flex__flex` with:

- `database`: the registered database name;
- `query`: ordinary SQL or a database-defined `@preset`.

## Start with the live contract

Run `@orient` before the first substantive query against a database in a turn:

```text
database=<name>
query=@orient
```

Orientation is the contract. It explains the live representation, scope,
capabilities, lifecycle/freshness, tables and views, retrieval functions, saved
queries, source-recovery route, and any database-specific cautions. Do not guess a
table, column, preset, `keyword()`, `vec_ops()`, graph relation, or write surface
that `@orient` has not established.

`@orient` describes a database; it is not a content dump. If a database offers `@index`,
use it for its compact navigational map. Use SQL, FTS, or vectors to retrieve and
test content.

## Saved SQL

Reusable SQL is stored in the selected database's `_presets` relation. Files
may seed defaults while compiling a database, but runtime discovery and editing are
ordinary SQL against the database—not skill frontmatter, filesystem scanning,
or precedence rules. The existing `@name` spelling remains a compatibility
invocation while Flex moves toward a single SQL execution surface.

## Choose the smallest honest query mode

1. **Known identity, path, date, type, or relation**: use ordinary SQL.
2. **Known literal**—an identifier, filename, error, UUID, name, or phrase: use
   `keyword()` if the database advertises it.
3. **Conceptual or fuzzy question**: use `vec_ops()` only if the database advertises
   semantic retrieval.
4. **Need both**: compose them with SQL.

Start structural, then retrieve meaning, then open the exact source object before
making a consequential claim. A query may combine those stages, but it should not
hide which evidence established the result.

## SQL first

Structural queries are inexpensive and establish the shape of the question. The
actual relation names are database-specific; these are patterns only when `@orient`
advertises equivalent fields:

```sql
SELECT type, COUNT(*) AS n
FROM chunks
GROUP BY type
ORDER BY n DESC;
```

```sql
SELECT created_at, id, substr(content, 1, 500) AS preview
FROM chunks
WHERE created_at >= :since
ORDER BY created_at DESC
LIMIT 25;
```

Use explicit IDs, source addresses, provider identity, and ordering columns when
they exist. An empty result is an honest result; inspect the database's scope and
lifecycle before treating it as evidence of absence.

## Exact retrieval with FTS

If `@orient` advertises `keyword()`, it is a table source that can be joined to
the database's native objects. Use it for exact language and compose all known scope
constraints in SQL:

```sql
SELECT k.id, k.score, k.snippet, c.content
FROM keyword(:terms) AS k
JOIN chunks AS c ON c.id = k.id
WHERE c.type = :type
ORDER BY k.score DESC
LIMIT 20;
```

`score` is best at its highest, as `vec_ops()` gives it; `bm25` is SQLite's own
value, best at its lowest. FTS-visible text and structured metadata should be available as soon as a
database publishes them. Do not wait for embeddings when exact or structural evidence
answers the question.

## Semantic retrieval when available

`vec_ops()` is also a table source. It ranks objects in the shared embedding
space, but only where the database advertises vectors. Scores are meaningful within
one query, not as absolute measurements or cross-query facts.

Push known constraints into its candidate-selection SQL rather than filtering a
small ranked result afterward:

```sql
SELECT v.id, v.score, c.content
FROM vec_ops(
  'similar:how the deployment design changed and why pool:20',
  'SELECT id FROM chunks WHERE timestamp >= unixepoch(''now'', ''-30 days'')'
) AS v
JOIN chunks AS c ON c.id = v.id
ORDER BY v.score DESC
LIMIT 15;
```

`pool:N` is how many rows come back; always give one. Say what you hope to find in the words
it would use, in a sentence or two. Use any modulation tokens
only when that database's `@orient` documents them. Vectors may converge after a
database's text, metadata, FTS, and relations have already become queryable; report
that freshness boundary rather than silently substituting an older result.

## Compose retrieval modes

SQL composes the results; it is not a separate feature layer. For example, where
the database supports both functions:

```sql
SELECT k.id, k.score AS word_score, v.score, c.content
FROM keyword(:exact_terms) AS k
JOIN vec_ops('similar:the surrounding architectural rationale pool:20') AS v
  ON v.id = k.id
JOIN chunks AS c ON c.id = k.id
ORDER BY v.score DESC
LIMIT 20;
```

If the intersection is empty, that says the two retrieval criteria did not
overlap. It does not prove either retrieval surface is broken.

## Compose databases with Flex Meta

When one question genuinely spans databases, use registered, query-local composition
rather than copying material into a new database. Attach by registered database name,
not filesystem path, and keep every source's identity visible:

```sql
ATTACH 'ledger' AS ledger;

SELECT a.note, a.weight, m.position, m.content
FROM annotations AS a
JOIN main.messages AS m ON m.id = a.target_chunk_id
WHERE a.target_cell_id = :main_cell_id
ORDER BY m.position;
```

The primary database remains `main`; attached databases are read-only and exist only for
the query. Their schemas, authority, and retrieval capabilities remain separate.
Use the live Meta/database contract for attachment availability and aliases.

## Navigation, recovery, and proof

- `@index` is a database-specific navigational projection when offered. It should
  return a map, not replace exact evidence.
- Follow documented native recovery routes—such as `@full id=...`, source IDs,
  file UUIDs, or database-defined drill-down presets—to inspect the canonical object.
- State the database/provider used and retain stable addresses in consequential
  answers.
- Preserve disagreements between providers instead of smoothing them into a
  synthetic consensus.

## Lifecycle and authority

Querying is not compilation. Do not manually rebuild a database merely because a
result is empty or vectors are pending; first inspect its advertised scope,
freshness, and last-good state. For a requested mutation, use only the target
database's live, documented SQL mutation contract and the authority the user granted.
Do not write raw projection tables or invent a generic write API.

## Working method

1. Identify the source database that owns the object or claim.
2. `@orient` that database.
3. Use structural SQL to establish scope.
4. Use `keyword()` for literals or `vec_ops()` for meaning only when advertised.
5. Join, group, compare, or attach databases through ordinary SQL as needed.
6. Recover the canonical source before asserting a decision, release, count,
   identity, or other consequential fact.
7. Report observations crisply; qualify interpretations and hypotheses.

Every Flex answer should leave a reader able to see what was queried, which database
owned the evidence, and how to reopen the source object.
