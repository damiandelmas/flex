# FlexSQL

The `sqlite3` launcher is the single SQLite interface for flexSQL. Give it an
existing database path or an alias from the registry (`~/.flex/registry.db`, or `$FLEX_HOME/registry.db`), followed
by ordinary SQL:

```bash
flexsql recall "SELECT count(*) FROM messages;"
flexsql /path/to/data.db "SELECT * FROM products LIMIT 10;"
```

Physical aliases resolve through the registry (its table is named `cells`). An alias
stored in the registry's `_presets(name,sql)` table runs its setup SQL once on
an in-memory connection before the caller's SQL. This supports read-only
`ATTACH` and TEMP views without copying or materializing another database.

The launcher uses the pinned SQLite build with FTS5 and the Session Extension
enabled. Options may appear before or after the target, as in the `sqlite3`
shell. Every query first runs as a full read-only shell: dot-commands such as
`.parameter`, `.read` and `.tables`, `-cmd`, `ATTACH`, and TEMP tables all work.
SQL reaches SQLite on stdin on every path, including explicit `-readonly`. A
failed read runs again on the write path only when SQLite refused it as
read-only, or when it is plain SQL with a writing statement; SQL with shell
commands reports its own error. Schema errors and unknown names come back with
a hint about where to look. Writes to
any existing physical database path enter automatic mutation history; registered
databases keep their stable ID, while other paths use a deterministic
path-derived ID. Setup aliases are ephemeral and read-only.

```bash
flexsql notes -cmd ".parameter set :kind 'memo'" \
  "SELECT count(*) FROM documents WHERE document_kind = :kind;"
```

Set `FLEXSQLITE_BIN` to use another compatible SQLite shell, or
`FLEXSQLITE_EXTENSIONS` to use another extension directory. With no extensions
present, the launcher is just the normal SQLite shell. Explicit `-readonly`
still bypasses mutation tracking for a physical database.

With sqlite-vec loaded (every database, no setup), ordinary SQL does all three
retrieval phases: scope the candidates, score them, compose the result. Flex
databases store 768-dim float32 Nomic BLOBs in `_raw_chunks.embedding`, served at
256 dims; `vec_slice` reads them in place. `_raw_chunks.timestamp` is an integer
Unix time, so recency arithmetic uses `unixepoch()`, not `julianday()`:

```sql
WITH scope AS MATERIALIZED (            -- 1. arbitrary SQL picks the candidates
  SELECT rowid, id, timestamp FROM _raw_chunks
  WHERE timestamp > unixepoch('now', '-30 days') AND embedding IS NOT NULL
), scored AS (                          -- 2. the vector operation over that scope
  SELECT s.id, s.timestamp,
         vec_distance_cosine(vec_slice(c.embedding, 0, 256), vec_slice(:query_vector, 0, 256)) AS d
  FROM scope AS s JOIN _raw_chunks AS c ON c.rowid = s.rowid
)
SELECT id, (1.0 - d) / (1 + (unixepoch() - timestamp) / 86400.0 / 7) AS score   -- 3. compose: 7-day decay
FROM scored ORDER BY score DESC LIMIT 20;
```

The scalar form above is exact and scores only the scoped rows. For a whole-database top-k, build a `vec0` index once on
a copy or a derived database and query it with `MATCH`:

```sql
CREATE VIRTUAL TABLE vec_idx USING vec0(id TEXT PRIMARY KEY, embedding float[256] distance_metric=cosine);
INSERT INTO vec_idx SELECT id, vec_slice(embedding, 0, 256) FROM _raw_chunks WHERE embedding IS NOT NULL;
SELECT id, distance FROM vec_idx WHERE embedding MATCH vec_slice(:query_vector, 0, 256) AND k = 10;
```

`distance_metric=cosine` is required: the 256-dim slices are not unit-norm, and
the L2 default silently lowers recall. sqlite-vec 0.1.9 has no approximate
index, so `MATCH` is a flat scan: exact, about 0.5 s p95 over 1.1M vectors.

### Fast exact search: `v256`

The registered `v256` database holds every embedded database's vectors in
serving form, one table per source (for example `v256.claude_code`, `v256.codex`),
each `(id, v)` with `v` the first 256 dimensions scaled to unit length. On unit
vectors L2 distance ranks exactly as cosine does, and it takes sqlite-vec's
AVX path, so rank by `vec_distance_l2` and recover cosine as `1 - d*d/2`:

```sql
WITH q AS MATERIALIZED (
  SELECT vec_normalize(vec_slice(llm_embed_generate('search_query: ' || :question), 0, 256)) AS v
), top AS (
  SELECT x.id, 1 - vec_distance_l2(x.v, q.v) * vec_distance_l2(x.v, q.v) / 2 AS score
  FROM v256.claude_code AS x, q
  ORDER BY score DESC LIMIT 10
)
SELECT top.id, top.score, c.content
FROM top JOIN _raw_chunks AS c ON c.id = top.id ORDER BY top.score DESC;
```

Measured on 2026-10-23 over 1.13M `claude_code` vectors, 20 queries, with a
backfill running: p50 0.63 s against 3.44 s for cosine on slices, and 0.36 s
against 0.73 s masked to user prompts. Results match the cosine form except for
the order of exact ties. A mask is a join to the source before scoring, as
anywhere else.

#### Faster, still exact: the codes

Beside each table, `v256` keeps a compact copy: `<table>_ids(n, id)` numbers
the rows and `<table>_i8(n, q)` holds each vector doubled and quantized to 256
signed bytes, `vec_quantize_int8(vec_add(v, v), 'unit')`, a quarter of the
bytes a full scan reads. A code's distance is within 16/255 of the true
distance for each vector (the quantizer truncates; doubling is safe because no
component reaches 0.5, which the refresh enforces). So: rank the codes, score a
small pool exactly to learn how far the k-th answer is, then score exactly
every row whose code could still be that close. Every true answer is in that
last set, so the result equals the full scan:

```sql
WITH q AS MATERIALIZED (
  SELECT vec_normalize(vec_slice(llm_embed_generate('search_query: ' || :question), 0, 256)) AS v
), q8 AS MATERIALIZED (
  SELECT q.v, vec_quantize_int8(vec_add(q.v, q.v), 'unit') AS b FROM q
), codes AS MATERIALIZED (
  SELECT c.n, vec_distance_l2(vec_int8(c.q), vec_int8(q8.b)) / 255.0 AS d8
  FROM v256.claude_code_i8 AS c, q8
), seed AS MATERIALIZED (
  SELECT vec_distance_l2(x.v, q8.v) AS d
  FROM (SELECT n FROM codes ORDER BY d8 LIMIT 200) AS a
  CROSS JOIN v256.claude_code_ids AS m ON m.n = a.n
  CROSS JOIN v256.claude_code AS x ON x.id = m.id, q8
  ORDER BY d LIMIT 10
), cand AS MATERIALIZED (
  SELECT n FROM codes
  WHERE d8 <= (SELECT max(d) FROM seed) + 32 / 255.0
     OR (SELECT instr(b, x'7f') OR instr(b, x'80') FROM q8)  -- a clipped question: score everything
), top AS (
  SELECT x.id, 1 - vec_distance_l2(x.v, q8.v) * vec_distance_l2(x.v, q8.v) / 2 AS score
  FROM cand CROSS JOIN v256.claude_code_ids AS m ON m.n = cand.n
  CROSS JOIN v256.claude_code AS x ON x.id = m.id, q8
  ORDER BY score DESC LIMIT 10
)
SELECT top.id, top.score, c.content
FROM top JOIN _raw_chunks AS c ON c.id = top.id ORDER BY top.score DESC;
```

The two `LIMIT 10`s are k; change both together. `vec_int8(...)` is needed on
both sides: a blob read from a table has no vector type. The bound holds for
plain nearest neighbours only; a score bent by decay, suppression or a
trajectory uses the full scan above. So does a masked search: joining the mask
into `codes` gives the same rows, but reading the mask costs what the codes
save (measured equal on three `claude_code` queries masked to assistant rows).

Measured on 2026-11-07, 10 stored prompt vectors per source, each query one
launcher call, load average 15 to 22; "cold" evicts `v256.db` and the codes
from the Linux page cache before every call (on WSL2 the host may still cache).
Every result equalled the full scan.

| p50 (p95) | full scan, cold | codes, cold | full scan, warm | codes, warm |
|---|---|---|---|---|
| `claude_code`, 1.40M | 3.05 s (3.47) | 1.41 s (2.93) | 0.66 s (0.77) | 0.58 s (0.70) |
| `pi`, 2.09M | 4.37 s (5.32) | 1.49 s (2.32) | 0.99 s (1.15) | 0.84 s (0.91) |
| `codex`, 2.07M | 4.15 s (4.23) | 1.40 s (5.37) | 0.96 s (1.08) | 0.86 s (0.98) |

Rows rescored per query: median 52 to 1,716, at most 57,912 (the slow `codex`
tail). Codes must be written in key order: inserted out of order, a cold scan
of `pi`'s codes took 10 s instead of 0.7 s.

`v256` is a deliberate second copy. `vectors/refresh-all.sh` keeps it current,
every two hours from `vectors/flexsql-v256-refresh.timer`, so a vector embedded
since the last refresh is found by the cosine form but not yet by this one; the
count in each table against the source's embedded count shows the lag. It
retires when ingestion stores this form in `_raw_chunks.embedding` itself.

`vector.so` (sqliteai SQLite-Vector, Elastic License 2.0) is no longer pinned.
A copy left on disk is loaded only for a database that carries its
`_sqliteai_vector` metadata; it is not the retrieval path for anything.

## Getting the binaries

The pinned binaries are not committed. They are published as GitHub releases of this project: a bundle (`flexsql-bin-vN`: the SQLite shell, `eval.so`, `vec0.so`, `ai.so`,
`fileio.so`, `MANIFEST.txt`) and the Nomic model as its own release (`flexsql-model-<first 12
characters of its sha256>`). `PINS.txt` names both (`# BUNDLE=`, `# MODEL_RELEASE=`) and holds every
sha256. Linux x86_64 only; `vec0.so` needs AVX2 and FMA.

```bash
gh auth status                             # or export GH_TOKEN=... for a private mirror
flexsql/fetch-binaries.sh                  # download what is missing, verify every pin, safe to re-run
```

The script puts the shell at `flexsql/bin/sqlite3`, where the launcher looks first; the launcher also finds
`FLEXSQLITE_BIN` if you set it.

To cut a build: change the pinned files and `PINS.txt`, bump `# BUNDLE=` when any pin changes (and
`# MODEL_RELEASE=` when the model changes), commit, push the branch, then run
`flexsql/release-binaries.sh` (a dry run) and `flexsql/release-binaries.sh --publish`. An existing
release is never overwritten. FlexWS snapshots take their binaries from the same release.

## Embedding a question in SQL

`llm_embed_generate(text)` (sqlite-ai, `extensions/ai.so`) embeds text inside
SQL with the pinned Nomic v1.5 model, so a semantic search from a typed question
is one statement. The launcher loads the model only when the SQL calls the
function. It is not deterministic, so compute the query vector once in a
`MATERIALIZED` CTE; questions take the `search_query: ` prefix:

```sql
WITH q AS MATERIALIZED (
  SELECT vec_slice(llm_embed_generate('search_query: ' || :question), 0, 256) AS v
)
SELECT c.id, 1 - vec_distance_cosine(vec_slice(c.embedding, 0, 256), q.v) AS score
FROM _raw_chunks AS c, q
WHERE c.embedding IS NOT NULL
ORDER BY score DESC LIMIT 10;
```

Parity with the engine's embedder on 2026-10-22: stored documents re-embedded
at cosine ≥ 0.999999 (200 chunks); query vectors at ≥ 0.9999992 and top-10
overlap 10/10 on 50 real questions; a full search over 152k chunks
in 0.56 s median.

## Composing retrieval

Retrieval is SQL arithmetic over scored rows, in three stages whose order is
the contract:

```text
mask      choose the eligible rows       WHERE / JOIN / IN (...)        removes rows
compose   compute one score per row      cosine terms, weights, decay   reshapes, never removes
select    choose the result              ORDER BY score DESC, id LIMIT k
```

Select last. Subtracting two already-truncated top-k lists is a different,
lossier operation than subtracting the scores and then choosing. The `score`
column carries relevance and nothing else, because everything downstream
(fusion with `bm25()`, weights, reranking) reweights it.

Mask on base-table columns that have an index, such as
`_raw_chunks.timestamp`, `_edges_source.source_id` and `_types_message.type`.
Never filter or join on a column a view computes per row, such as the `created_at`
or `id` of a convenience view. SQLite cannot use an index there and reads
every row.

The engine's modulations are ordinary SQL here (`d(x)` is
`vec_distance_cosine(vec_slice(c.embedding,0,256), x)`):

| Engine token | SQL |
|---|---|
| `similar:TEXT` | `1 - d(:q)` with `:q` embedded in a `MATERIALIZED` CTE |
| `suppress:TEXT` | `(1 - d(:q)) - 0.5 * (1 - d(:x))` |
| `decay:N` | `* power(0.5, (unixepoch() - c.timestamp) / 86400.0 / :n)` |
| `centroid:ids` | query vector `vec_normalize(vec_add(:a, :b))` (nest `vec_add` for more) |
| `from:A to:B` | query vector `vec_normalize(vec_sub(:b, :a))` |
| `diverse` | `-post 'mmr ...'` (below) |
| `pool:N`, a pre-filter | the mask: `WHERE` / `JOIN` before scoring |

Full-text hits work as a mask too: join `chunks_fts MATCH :terms` to the rows
before scoring.

## Presets

A database's saved SQL lives in its `_presets(name, description, params, sql)`
table. `@` lists them; `@name key=value ...` runs one:

```bash
flexsql claude_code @
flexsql claude_code @story session=<session-id>
flexsql claude_code @message-index session=<session-id> limit=20 -json
```

Defaults come from the preset's `params` (`limit (default: 1000)`). A missing
required parameter is refused with the preset's own parameter list, and an
unknown name suggests close ones. Values are bound as literals: integers as
numbers, everything else as text, never as SQL. Multi-query presets
(`-- @multi: true`) print each `-- @query:` section after its label. Presets
run on the read path, under the caller's scope, exactly like typed SQL. `key=NULL` binds SQL NULL, for
filters written as `:key IS NULL OR ...`.

### Preset files

Any `.sql` file runs the same way, by path:

```bash
flexsql presets/recent.sql limit=5        # runs on the database its header names
flexsql codex presets/recent.sql          # a database argument overrides the header
```

The file's header uses the same lines as a stored preset, plus `-- @cell:`
naming the database it runs on:

```sql
-- @name: recent-sessions
-- @description: Newest sessions
-- @cell: claude_code
-- @params: limit (default: 3)
SELECT source_id FROM _raw_sources ORDER BY end_time DESC LIMIT :limit;
```

The file is read on every call, so an edit is live immediately and nothing is
installed. Without `-- @cell:` the database must be given. Parameters,
defaults, refusals, `@multi` sections, scope and `-post` behave exactly as for
stored presets.

## Diverse results (MMR)

`-post 'mmr lambda=0.7 k=10'` runs maximal marginal relevance over the rows
the SQL returned. The SQL returns `id`, `score` and `embedding`; the step takes
every row unless `FLEXSQL_MMR_MAX_ROWS` declares a limit. MMR chooses which rows come back and in what order, then is discarded:
each row keeps the score its SQL computed. Exact duplicates collapse to their
most relevant copy. `keep_embedding=1` keeps the vector column in the output.
The step runs from `compute/` on its pinned NumPy (`uv run --project compute`)
and only on the read path; the plain launcher stays standard-library only.

```bash
flexsql claude_code -post 'mmr lambda=0.5 k=10' <<'SQL'
.parameter set :q 'how presets bind parameters'
WITH q AS MATERIALIZED (SELECT vec_slice(llm_embed_generate('search_query: ' || :q), 0, 256) AS v)
SELECT c.id, 1 - vec_distance_cosine(vec_slice(c.embedding,0,256), q.v) AS score,
       vec_slice(c.embedding,0,256) AS embedding
FROM _raw_chunks AS c, q WHERE c.embedding IS NOT NULL
ORDER BY score DESC LIMIT 200;
SQL
```

## Database scope

`FLEXSQL_DATABASES=name,name,…` (or `-databases`, which can only narrow it)
limits a call to those registered databases. The target must be one of them,
the others are attached read-only under their names (a hyphen becomes an
underscore), and reads run under SQLite's `-safe` mode. `fsdir`, `zipfile`,
`sqlar`, `eval()` and the sqlite-ai functions that load files are refused by
name; scoped writes are still tracked and refuse anything that could reach
another file. A setup alias in scope attaches its own sources.

```bash
FLEXSQL_DATABASES=ledger,claude_code flexsql ledger \
  "SELECT count(*) FROM annotations a JOIN claude_code.messages m ON m.id = a.target_chunk_id;"
```

## Stored SQL evaluation

The bundled SQLite `eval()` extension executes SQL text in the same SQLite
connection. This lets one ordinary query select a saved SQL program from
`_presets` and run it without an MCP server, CLI query service, or separate
execution engine:

```sql
SELECT eval(sql, '|') AS result
FROM _presets
WHERE name = 'keep_upper';
```

`eval()` is a scalar function: it returns one string, and the statement it runs
does not see the caller's bound parameters. To run a saved query and get rows
back, use `@name key=value` (see Presets).

`eval(SQL[, SEPARATOR])` is registered with SQLite's `DIRECTONLY` flag, so it
may be called only from top-level SQL rather than indirectly through a schema
object such as a view or trigger. Use it through a read-only flexSQL invocation
for saved query contracts; submit database mutations directly so flexSQL can
record their exact SQL and history.

The executable extension is `extensions/eval.so`, built from the matching
SQLite 3.53.4 `ext/misc/eval.c`; its vendored public-domain source is
`extensions/eval.c`.

## Tracked mutations

The ordinary launcher tracks writes automatically for every existing physical
database path. The caller supplies SQL exactly as before; no separate write
command or receipt path exists. A query reaches this path only after its
read-only run was refused for writing; it then runs once more inside the tracked
transaction, where shell dot-commands, `-cmd`, and explicit transaction control
are unavailable because flexSQL owns the session and the transaction.

```bash
flexsql ~/.flex/cells/ledger.db \
  "UPDATE annotations SET weight=5 WHERE annotation_id='…';"
```

The history row contains the database ID, parent revision, actor session,
submitted SQL, native changeset BLOB, and schema hashes before and after the
mutation. Ordinary primary-key table inserts, updates, and deletes are captured
by SQLite Sessions. If SQLite cannot produce a native changeset, observed row
changes or a changed schema still produce a SQL history receipt with an empty
changeset BLOB. Such a receipt records what ran but is not a reversible row
patch.

The launcher initializes `~/.flex/cells/history.db` and registers it as
the active history database on the first tracked write. After a successful
mutation, it checkpoints and truncates the target WAL before
returning so subsequent `immutable=1` readers see the committed database bytes.
A busy or failed checkpoint reports that the mutation already committed. A SQL
or history failure before commit rolls back both. The history database can be
queried normally but cannot mutate itself through flexSQL.

SQLite Session changesets require usable primary keys and do not cover every
virtual module or database-header operation. flexSQL preserves the submitted SQL
and its bounded receipt; it does not claim a byte-level audit of every SQLite
side effect.

## Limits that are contract

flexSQL limits no content in its mechanism: a result is whatever SQLite prints and
a request is any SQL. What a request may cost the machine is a declared resource
limit (next section). What remains is authority and meaning, stated here:

- **Which databases a call may touch.** `FLEXSQL_DATABASES` and `-databases` are an
  allowlist; a target outside it is refused, naming the allowed databases.
- **Read-only by default.** Other in-scope databases attach read-only, reads run
  under `-safe`, and a write is tracked or refused (see Database scope).
- **Availability.** A registry row with `active = 0` is refused; an alias name may not
  also be a database name.
- **Dependency limits stay theirs.** SQLite's ten attached databases and
  sqlite-vec's `k` cap of 4096 are stated by those systems; flexSQL does not restate
  them as its own.

The same kinds of limit in the Flex engine (its cell allowlist, active flag,
read-only attach, registration checks and reserved aliases) are the engine's
contract and are documented there.

## Resource limits

A resource limit is a declared value, stated here, overridden by the environment, and `0` declares it
unlimited. Exceeding one refuses visibly with a clear error; nothing is ever
cut. The tests pin these values.

| Setting | Default | Meaning |
|---|---|---|
| `FLEXSQL_MMR_MAX_ROWS` | 100000 | rows MMR may be given; it exits 1 above this |
| `FLEXSQL_BUSY_TIMEOUT_MS` | 30000 | how long a call waits on a locked database |

The request limit of 64 MiB belongs to the Flex engine's embed and query
endpoints (`FLEX_MAX_REQUEST_BYTES`), not to flexSQL.

## Large results

flexSQL returns exactly what SQLite prints. Page a large result in SQL: order
by a stable key and use `LIMIT` with `OFFSET`, or a keyset cursor such as
`WHERE (position, id) > (:last_position, :last_id)`.
