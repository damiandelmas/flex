# flexSQL

flexSQL is how flex's databases are asked and changed. It is a launcher (`flexsql/sqlite3`, a Python script) around a
pinned SQLite shell. It adds extensions, names for databases, two search forms, saved queries and a history of writes.
The `flex` tool that agents use hands its calls to the same launcher.

## Install

Installing flex gives you the `flexsql` command. From a checkout, run `python3 flexsql/sqlite3` in its place.

The SQLite shell, the extensions, Qdrant and the embedding model are not in the repository. Setting up flex fetches
them. In a checkout you can fetch them yourself:

```bash
python3 flexsql/fetch_binaries.py
```

It covers Linux on Intel/AMD and ARM, Macs with Apple chips, and Windows on Intel/AMD. `PINS.txt` holds each part's
address and sha256. A download that does not match is not used. A part already in place is skipped, so you can run it
again. `--keep FOLDER` keeps a copy for the next install. `--from PLACE` (or `FLEX_PARTS_FROM`) takes parts from a
folder or web address. `--json` answers in JSON.

Fetching the parts does not start anything. Search by meaning also needs Qdrant running, or a database set to
sqlite-vec (see below). The diversity and shape steps also need [uv](https://docs.astral.sh/uv/).

## Call it

Give a database, then SQL. The database is a file path or a registered name.

```bash
flexsql claude_code "SELECT count(*) FROM messages"
flexsql /path/to/data.db "SELECT * FROM products LIMIT 10"
flexsql -json claude_code "SELECT * FROM searches()"
echo "SELECT 1" | flexsql claude_code
```

SQLite shell options such as `-json`, `-header`, `-cmd` and `-readonly` go before the SQL. With a database and no SQL at
a terminal, you get the plain SQLite shell, read-only. It takes a file path there, not a registered name.

A registered name is looked up in `registry.db` under `FLEX_HOME` (`~/.flex` by default). To list the names:

```bash
flexsql ~/.flex/registry.db "SELECT name, description FROM cells WHERE active = 1 ORDER BY name"
```

A database marked inactive is refused. `@orient` describes a database: what can be read and how it can be searched.

```bash
flexsql claude_code @orient
```

The launcher loads every extension in `extensions/`. These give you sqlite-vec (`vec_distance_cosine`, `vec_slice`
and others), `llm_embed_generate()`, `eval()` and file functions. FTS5 is built into the shell. Dot commands such as
`.parameter`, `.read` and `.tables` work in reads.

## Reads and writes

Every call is first run read-only. It runs again as a write if SQLite refused it as read-only, or if it is plain SQL
containing a writing statement and no parameters. With `-readonly` it is never run as a write.

Only the databases named by the setting `writable` may be changed, in the terminal as well as by the flex tool. By
default that is only the Ledger. You change the list, which is replaced as a whole:

```bash
flex settings set writable ledger,notes
flex settings set writable '*'
```

In a write:

- flexSQL owns the transaction, so `BEGIN`, `COMMIT` and the like are refused.
- Dot commands are refused, except `.parameter set` lines before the SQL. `-cmd` is refused.
- Unless `writable` is `*`, `ATTACH`, `DETACH`, `VACUUM`, `eval()`, `writefile()` and `load_extension()` are refused.

Each write that changes something is recorded in the `history` database (`~/.flex/cells/history.db`). A record holds
the SQL, the session that ran it, the schema hashes before and after, and a SQLite changeset. The changeset can be
empty, for example for a change to a table without a primary key. The call prints a receipt after any rows. A failed
write is rolled back. `history` can be read but not written through flexSQL.

## Parameters

```bash
flexsql -cmd ".parameter set :kind 'memo'" notes "SELECT count(*) FROM documents WHERE kind = :kind"
```

`.parameter set` lines can also be written at the start of the SQL. A parameter with no value is read as NULL, and
flexSQL says so.

## Saved queries

A database keeps saved queries in its `_presets(name, description, params, sql)` table.

```bash
flexsql claude_code @                                    # list them
flexsql claude_code @story session=SESSION_ID limit=20   # run one (yours will have other names)
```

Values are bound, never pasted in as SQL. Integers stay numbers, `key=NULL` is NULL and everything else is text.
Defaults come from `params`, written as `limit (default: 100)`. A missing required value is refused. A saved query runs
under the same rules as typed SQL.

A `.sql` file runs the same way, and is read again on each call:

```sql
-- @database: claude_code
-- @params: limit (default: 3)
SELECT source_id FROM _raw_sources ORDER BY end_time DESC LIMIT :limit;
```

```bash
flexsql recent.sql limit=5        # on the database the file names
flexsql codex recent.sql          # on another one
```

A file with `-- @multi: true` holds several queries, each begun by `-- @query: name` and printed under that name.

## Searching

`keyword()` searches by words and `vec_ops()` by meaning. Write them where a table goes. They work on databases built
for search, with a `_raw_chunks` table and, for words, a `chunks_fts` index. `SELECT * FROM searches()` says what a
database supports.

```sql
SELECT v.id, v.score, c.content
FROM vec_ops('similar:how sessions expire pool:10') v
JOIN _raw_chunks c ON c.id = v.id
ORDER BY v.score DESC;
```

The words given to either form must be string literals, or literals and `:parameters` joined with `||`. Both take an
optional second argument, a `SELECT` returning ids, which limits what is searched.

### keyword(words, scope, 'limit:N')

It returns `id`, `score`, `bm25` and `snippet`. `score` runs from 0 to 1 over the matches, best highest. `bm25` is
SQLite's own value, best lowest. All words must match. If no row holds them all, any of them may. One-letter words are
dropped. Put a phrase in double quotes. `OR`, `NOT`, `NEAR` and `word*` work as in FTS5. The scope and limit are
optional.

### vec_ops(tokens, scope)

It returns `id` and `score`, best highest. The first argument is a string of words called tokens.

| Token | Meaning |
|---|---|
| `similar:TEXT` | Rows near the text. Write it as the text you hope to find would put it |
| `centroid:id1,id2` | Rows near those rows |
| `from:A to:B` | Rows that lean from A towards B |
| `suppress:TEXT` | Score down rows near this text. May be repeated |
| `decay:DAYS` | Halve the score for each half-life of age. Bare `decay` uses the database's own, 30 days if it names none |
| `pool:N` | Return at most N rows. Always give one |
| `diverse` | Choose N rows that differ from each other. Needs `pool:N` |

One of `similar:`, `centroid:` or `from:`/`to:` is needed. A word added after `pool:N` adds columns about the shape of
the rows: `communities` (`_community`), `pagerank` (`_local_centrality`), `peaks` (`_cluster_id`, `_is_attractor`), `mst`
(`_mst_parent`, `_mst_distance`, `_mst_degree`) and `homology` (`_hole_id`, `_persistence`, `_significant`). When there
are too few rows for one, a column says so.

### Where the search runs

Qdrant finds the nearest rows and SQLite scores them from the database. A database whose `_meta` says
`vec:search = 'sqlite-vec'` is searched inside SQLite instead. Where a database says nothing, the setting
`vec_search` decides, and it is `qdrant` by default. If Qdrant cannot answer, the search fails and says why. See
`qdrant/README.md`.

With Qdrant:

- A scope is run before the statement, so it cannot use temporary tables, and its parameters need `.parameter set`
  lines or a saved query's values.
- Without `pool:`, you need a scope, and every row in it is scored.

The question is embedded in the call itself, or by the flex server at `127.0.0.1:7134` if `_meta` says
`vec:embed = 'server'`. Rows without a vector cannot be found by meaning. flexSQL says when there are some.

### Raw vectors

You can also score by hand. `llm_embed_generate()` runs the local model. Embed a question once, with the
`search_query: ` prefix:

```sql
WITH q AS MATERIALIZED (
  SELECT vec_slice(llm_embed_generate('search_query: how sessions expire'), 0, 256) AS v
)
SELECT c.id, 1 - vec_distance_cosine(vec_slice(c.embedding, 0, 256), q.v) AS score
FROM _raw_chunks AS c, q
WHERE c.embedding IS NOT NULL
ORDER BY score DESC LIMIT 10;
```

The views `serving_rows`, `serving_windows`, `serving_codes`, `serving_ids`, `serving_hidden` and
`serving_window_vectors` appear in a read that names them. The search forms are built on them.

## Diverse rows from any query

`-post 'mmr lambda=0.7 k=10'` picks rows that are relevant and unlike each other, from the rows a read returned. The
SQL must return `id`, `score` and `embedding`. Scores are unchanged. Add `keep_embedding=1` to keep the vectors.

```bash
flexsql -post 'mmr lambda=0.5 k=10' notes "SELECT id, 1.0 AS score, embedding FROM _raw_chunks LIMIT 200"
```

## Several databases in one question

Begin the SQL with `ATTACH` and a registered name. The database is attached read-only.

```sql
ATTACH 'codex' AS c;
SELECT count(*) FROM c._raw_chunks;
```

`keyword()` and `vec_ops()` search the target database, the one named on the command line.

A name can also stand for a setup. A row `(name, sql)` in the registry's own `_presets` table is run on an empty
in-memory database before your SQL, so it can attach databases and make temporary views. Such a name is read-only.

## Limiting a call to some databases

`FLEXSQL_DATABASES=name,name` limits a call to those databases. `-databases name,name`, before the SQL, does the same
and can only narrow the environment's list.

```bash
FLEXSQL_DATABASES=ledger,claude_code flexsql ledger "SELECT count(*) FROM claude_code.messages"
```

- The target must be in the list. The others are attached read-only under their registered names (quote a name with
  a hyphen). A setup name attaches what its setup says.
- Reads run in SQLite's `-safe` mode. `fsdir`, `zipfile`, `sqlar`, `eval()` and the other model functions are refused.
  `llm_embed_generate()` is allowed.
- Writes also refuse `ATTACH`, `VACUUM`, `readfile()`, `writefile()` and the like, and still obey `writable`.
- On Linux 6.2 or later the kernel also stops the process from opening other files. There, a database must be in WAL
  mode to be written.

## The flex tool

The tool is named `flex`. It takes `database` (default `claude_code`), `query` and `params`, and passes them to
`flexsql -request`. You can call that yourself:

```bash
echo '{"database": "claude_code", "query": "@orient"}' | flexsql -request
```

The answer is JSON: the rows, or `{"error": ...}`. A tool call reads and writes databases as above, under the same
`writable` setting. It is not meant to run programs or write other files:

| Computer | What holds that |
|---|---|
| Linux 6.2 or later, Intel/AMD or ARM | The kernel, which also blocks the network |
| Mac | The Mac sandbox, which also blocks the network |
| Windows | A SQLite add-on, and dot commands are refused except `.parameter set` |
| Otherwise | SQLite's `-safe` mode, which also refuses reading files |

A `flexsql` command you type is not held this way.

## Limits

Set any of these in the environment. `0` means no limit. A limit refuses with a message and does not cut a result.

| Setting | Default | What it limits |
|---|---|---|
| `FLEXSQL_READ_TIMEOUT_SECONDS` (or `-timeout S`) | none | Time for a read. `.progress`, `.limit` and `.read` are refused while set |
| `FLEXSQL_MMR_MAX_ROWS` | 100000 | Rows given to `-post mmr` |
| `FLEX_VECTOR_TIMEOUT_S` | 60 | Seconds a search may wait for Qdrant and the embedding server |
| `FLEX_SCOPE_MAX_SCORED` | 50,000 | Rows of a scope scored without `pool:`, with Qdrant |
| `FLEX_STRUCTURE_MAX_CANDIDATES` | 5,000 | Rows a shape word compares. `homology` takes at most 2,000 |
| `FLEX_RESULT_MAX_BYTES` | 512 MiB | Size of a `-request` answer |
| `FLEX_QUERY_TIMEOUT_S` | 120 | Time for one flex tool call |
| `FLEX_QUERY_CONCURRENCY` | 8 | Flex tool calls at once |
| `FLEX_MAX_QUERY_BYTES` | 16 MiB | Size of a flex tool query |

A command in the terminal has no limit on result size. Page a large result with `ORDER BY` and `LIMIT`.

## Exit codes

`0` means it worked. `1` means it was refused or failed, with the reason on standard error. With `-request` the reason
is in the JSON answer. In a plain read or write, a failing status from the SQLite shell is passed on as it is.

## Other environment variables

| Variable | Default |
|---|---|
| `FLEX_HOME` | `~/.flex` |
| `FLEXSQL_REGISTRY` | `$FLEX_HOME/registry.db` |
| `FLEXSQL_HISTORY_DB` | `$FLEX_HOME/cells/history.db` |
| `FLEXSQLITE_BIN` | `flexsql/bin/sqlite3` |
| `FLEXSQLITE_EXTENSIONS` | `flexsql/extensions` |
| `FLEXSQL_EMBED_MODEL` | the model under `flexsql/models/` |
| `FLEXSQL_QDRANT` | `127.0.0.1:7341` |
| `FLEXSQL_EMBEDDER` | `127.0.0.1:7134` |
| `FLEXSQL_ACTOR_SESSION` | the agent's session id, where one is set |
