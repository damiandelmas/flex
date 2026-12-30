# Search by meaning through Qdrant

Qdrant holds a copy of a database's vectors and finds the nearest messages; SQLite keeps the record and gives the answer. Every database is searched through it unless its `_meta` says `vec:search` = `sqlite-vec`. When it cannot answer, the search fails and says why; nothing answers in its place.

```text
vec_ops() ─► the launcher ─► Qdrant: which rows are nearest, exactly          flex/retrieve/qdrant_search.py
                  │              (and a proof that no other row can be in the answer)
                  └────────► SQLite scores those rows from the database's own vectors, as today
change log ─► copy_vectors.py ─► Qdrant                                      flex-qdrant-copy.service
```

## Use

```text
_meta  vec:search = sqlite-vec      this database is searched in SQLite, not here
_meta  vec:embed  = server          its questions are embedded by the service at 127.0.0.1:7134; otherwise by the launcher
FLEX_VECTOR_TIMEOUT_S=60            seconds a search may wait; past them it fails
FLEX_SCOPE_MAX_SCORED=50000         rows of a pre-filter scored one by one when no pool: is given
FLEXSQL_VECTOR_TRACE=<file>       one line per statement: served, or why not

copy_vectors.py claude_code --load       copy every row again (13 minutes)
copy_vectors.py claude_code --check N    compare N rows with their points (0: all)
```

Without `pool:` every row of the pre-filter is scored in the database. `diverse` and the words for the shape of a result are worked out over the rows found. A row's point has the row's number: every row weighed for an answer must still have the time its point holds, or be in the change log, or the search refuses.

## What to know

- A point's number is the row's number in `_raw_chunks`. `VACUUM` may change those numbers without a word in the change log; the word index depends on them too. After one, run `--load`.
- Hidden sessions are copied like any other and left out by the database when it scores.
- Qdrant 1.21.0, its checksum in `../PINS.txt`, its licence in `LICENSE.qdrant`.
