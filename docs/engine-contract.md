# Engine contract: declared values, refusals and authority

This page states the engine's limits where meaning is stated. The mechanism
holds none of them: a limit is a declared value (unlimited unless set), a
refusal at a boundary, a notice in the result, or authority granted to a caller.

## Declared values

A resource limit says what a request may cost the machine; it never cuts what a
caller receives. Every resource limit is a declared value with a default stated
here and in one place in code, `flex/limits.py` (`SETTINGS`). The environment of
the process that owns the thing it governs overrides the default. Unset or empty
means the default. `0` means no limit, an explicit operator choice. A value that
cannot be read is an error at start, never a silent fall-back. Exceeding a value
refuses visibly at the boundary that owns it, naming the value and the limit;
nothing is cut. `tests/test_declared_limits.py` pins this table against the code.

| Value | Governs | Default | Exceeded |
|---|---|---|---|
| `FLEX_QUERY_TIMEOUT_S` | seconds one query may run | 120 | error `Query timed out after Ns` |
| `FLEX_QUERY_CONCURRENCY` | queries in flight | 8 | error naming `declared_by` (429 over HTTP) |
| `FLEX_HTTP_CONCURRENCY` | connections in flight (uvicorn) | 200 | 503 |
| `FLEX_HTTP_KEEPALIVE_S` | idle seconds before a connection closes | 120 | connection closed |
| `FLEX_EXECUTOR_THREADS` | worker threads running queries and encodes | 28 | work waits for a thread |
| `FLEX_MAX_QUERY_BYTES` | largest query text | 16 MiB (16777216) | error with `limit_bytes` |
| `FLEX_MAX_REQUEST_BYTES` | largest HTTP request body, including an embedding request | 64 MiB (67108864) | 413 with `limit_bytes` |
| `FLEX_RESULT_MAX_BYTES` | largest serialised result | 512 MiB (536870912) | error `result too large` with `result_bytes`, `limit_bytes`; refused whole, never cut |
| each structural token | rows one token takes in one call: 5000, and 2000 for `homology`; `token:max_candidates=N` changes it for that call | 5000 / 2000 | error naming the token, its limit and the rows given |
| `FLEX_STRUCTURE_MAX_CANDIDATES` | candidates a structural token (`pagerank`, `communities`, `mst`, `peaks`, `homology`) may compare pairwise in one query | 5000 | error naming the candidate count and the value; bound the set with `pool:N` or a pre-filter |
| `FLEX_SCOPE_MAX_SCORED` | rows of a pre-filter scored one by one when `vec_ops()` gives no `pool:` on a database in Qdrant | 50000 | error naming the rows and the value; add `pool:N` or narrow the pre-filter |
| `FLEX_VECTOR_TIMEOUT_S` | seconds one search by meaning may wait for Qdrant and the embedding service | 60 | the search fails and says which did not answer |
| `FLEX_QUERY_LOG_MAX_BYTES`, `FLEX_QUERY_LOG_MAX_AGE_DAYS` | size and age at which a database's query history rotates | 50 MiB (52428800), 7 days | the file is renamed to `<database>-history.<date>.jsonl` |
| `FLEX_QUERY_LOG_KEEP_DAYS` | how long a query history file is kept after its last entry | 30 days | the file is deleted when a log next rotates; 0 keeps every one |
| `FLEX_EMBED_MAX_TEXTS` | texts in one embedding request; advertised at `/internal/embed/limits`; clients split a commit | 64 | 400 with `limit_texts` |
| `FLEX_EMBED_TIMEOUT_S` | base seconds one embedding request may run | 300 | `RuntimeError` |
| `FLEX_EMBED_PER_WINDOW_TIMEOUT_S` | seconds added per estimated window beyond the first (3 characters a token) | 30 | `RuntimeError` |
| `FLEX_EMBED_QUERY_BATCH`, `FLEX_EMBED_DOC_SLICE` | texts per model call for queries and documents | 64, 8 | not applicable (batching) |
| `FLEX_EMBED_WINDOW_TOKENS` | window of a NEW database only (see below) | 2048 | `ValueError` outside 8..8192 |
| `FLEX_SESSION_FILE_MAX_BYTES` | largest session file read whole by the Claude Code worker | 512 MiB (536870912) | refused and not read; a row in `_ingest_debt` (`claude_code.session_file_refused`) and a line on stderr |
| `FLEX_FILE_BODY_MAX_CHARS` | largest file body indexed (a content-adjacent value, unset by default) | unset | body skipped and recorded in `_ingest_debt` (`file_body_skipped`, reason `body_over_declared_limit`) |
| `FLEX_DEFAULT_CELL` | the database a call addresses when it names none (shown in the tool schema) | `claude_code` | not applicable |
| `FLEX_REGISTRY_LOCK_TIMEOUT_S`, `FLEX_CELL_PROBE_TIMEOUT_S` | SQLite lock waits (infrastructure) | 5 s, 2 s | `OperationalError` |

The request size has one name. Ingestion no longer has `FLEX_EMBED_REQUEST_BYTES`
and the client holds no copy of the batch size: it reads the owner's
`/internal/embed/limits` and, when the owner does not answer, the same declared
defaults.

On a database: `refresh_stale_after_s` (registry column, `register_cell(...,
refresh_stale_after_s=N)`) is the number of seconds a running refresh may run
before it is reported `stale-running`, after which a second run may start. It is
declared for every database: 3600 by default, 14400 for `pi`, `codex` and
`claude_code` (their full refresh runs for hours). The registry declares it on
every database that has none when it is opened; a value a database carries is never
changed.

On a database, the embedding window is declared in `_meta` as `vec:window_tokens`,
beside `vec:model`. It decides how a long text is tiled into windows, so it
decides what the stored vectors mean; it is therefore a property of the database,
not of a process. Every embedding request carries the window of the database it is
for, and the owner tiles by it. A new database is stamped with `FLEX_EMBED_WINDOW_TOKENS`
(2048) with its model; a database that predates the declaration has none and keeps
the behaviour it has (the embedder's own window). A declared value is never
changed by a process setting and must be within 8..8192, the model's own limit.

The content limits that stay declared, kept and visible (each says what
it left out, and each is narrowed by the reader, never silently):

1. `homology:max_holes`: unset by default; a cut is stated in the result.
2. `keyword()` drops one-character words from a search of several words.
3. `health` returns the 10 most recent operations by default (`recent_ops`; -1
   for all); `orient` shows a labelled random sample of 3 chunks.
4. Per-token `min_candidates` and thresholds, declared in each token's `PARAMS`,
   with a `_<token>_notice` column when unmet.
5. A search by meaning without `pool:` scores at most `FLEX_SCOPE_MAX_SCORED` rows of its
   pre-filter, and says to add `pool:` past it. `diverse` chooses from the best 3N rows.

Dependency limits stated by their owners and kept: sqlite-vec `k` 4096, SQLite's
ten attached databases and the legacy MiniLM window of 512 tokens (`window_tokens=512`, the model's own).


## Result contract

- A BLOB renders as SQLite's shell writes it in JSON: a string with one `\u00XX` for each byte.
  `hex(column)` or `base64(column)` gives it as text.
- Scores are returned whole, not rounded. An empty match is an empty set.
- A timestamp that is missing or unreadable is unknown (NaN in the vector
  cache), never 1970.
- What flexSQL says beside an answer, such as rows of a pre-filter with no vector yet,
  is in the header line of the tool's reply.
- Parameters keep their type end to end. The MCP `params` object is bound as
  given; plain SQL binds it by name. `name=value` words in preset text are
  integers only where the preset declares an integer default, or (with no
  default) when written as a canonical integer.
- Structural tokens take parameters as `name:key=value,...`, for example
  `communities:threshold=0.4`. Each token module declares them in `PARAMS`; an
  undeclared parameter is refused by name. A token that has too few candidates
  or finds no structure reports it in a `_<token>_notice` column. A missing
  dependency or unimportable token module raises.
- The general presets (`bridges`, `genealogy`, `health`, `orient`) return every
  row and whole text by default. Their limits are parameters stated in the
  preset description.

## Authority and refusals (kept)

These are contract. Each is a statement of what a caller may reach, a write
check at a boundary, or a documented refusal. They are kept as they are.

- **Allowlist by caller** (`mcp_server.py`, `flexsql/sqlite3`): when the caller supplies `--database`, a database
  outside the list is refused with the allowlist named.
- **Availability** (`flexsql/sqlite3`, `registry.py`): an unknown or inactive database is
  refused. `active` is a declared availability state; `unlisted` hides a database
  from discovery and never from exact-name access.
- **Read-only attachment** (`flexsql/sqlite3`): every attached database opens `mode=ro`. This
  is the authority a query holds over other databases. The read-only authorizer, not
  a keyword list, decides what a statement may do.
- **Reserved aliases** (`flexsql/sqlite3`): `main` and `temp` are SQLite's own and cannot
  be attached under.
- **Database location** (`registry.py`): a database path must lie within `FLEX_HOME`
  unless the row carries the explicit, durable `allow_external` opt-in.
- **Self-describing databases** (`registry.py`): a database is listed only if it carries
  `_meta`; one that does not is registered unlisted with the reason on stderr.
- **Identity** (`registry.py`): re-registering a name under a different database id
  is refused.
- **Residency is not authority** (`registry.py`): `prewarm` is resource policy and
  never grants or removes access.
- **One owner per file** (`registry.py`): a file belongs to the database whose
  `corpus_path` is its longest match. Where corpora overlap, the longest match
  wins; that is the rule.
