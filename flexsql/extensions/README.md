# flexSQL extensions

Every `.so` in this directory is loaded automatically by the canonical `sqlite3` wrapper.

## `eval.so`

`eval.so` provides SQLite's public-domain `eval(SQL[, SEPARATOR])` function, which recursively executes SQL text in the same connection. The vendored `eval.c` is from the SQLite `version-3.53.4` tag so the source matches the pinned SQLite 3.53.4 shell.

Rebuild it against the matching amalgamation headers:

```bash
ROOT=<checkout>/flexsql
INCLUDE=/path/to/sqlite-amalgamation-3530400

cc -O2 -fPIC -shared -Wall -Wextra \
  -I"$INCLUDE" \
  -o "$ROOT/extensions/eval.so.tmp" \
  "$ROOT/extensions/eval.c"
mv "$ROOT/extensions/eval.so.tmp" "$ROOT/extensions/eval.so"
chmod 755 "$ROOT/extensions/eval.so"
```

Verify automatic loading through flexSQL:

```bash
"$ROOT/sqlite3" -readonly :memory: \
  "SELECT eval('SELECT 41+1');"
```

Expected output: `42`.

## `vec0.so`

`vec0.so` is sqlite-vec 0.1.9 (`vec_distance_cosine`, `vec_slice`, `vec_f32`, ...). It needs no metadata table and is loaded for every database. It reads the existing float32 `_raw_chunks.embedding` BLOBs in place, e.g. 256-dim Matryoshka serving:

```sql
SELECT id, vec_distance_cosine(vec_slice(embedding,0,256), vec_slice(:q,0,256)) AS d
FROM _raw_chunks ORDER BY d LIMIT 10;
```

The binary is pinned in `PINS.txt`; it is not committed. It is built, not
downloaded: the release's prebuilt Linux binary has no SIMD at all, and
sqlite-vec's hand-written AVX path for L2 distance is a compile-time option.
`extensions/build-vec0.sh` builds it from the v0.1.9 release source (identical to
the tag's `sqlite-vec.c`) against the SQLite 3.53.4 headers with
`-O3 -mavx -mavx2 -mfma -DSQLITE_VEC_ENABLE_AVX`, and refuses a result without
AVX instructions. Cosine has no hand-written AVX on x86 and gives bit-identical
scores either way; L2 over unit vectors (see `v256` in the top-level README) is
the form that gains. The binary needs AVX2 and FMA: check `/proc/cpuinfo` on any
host before it loads this file, or it stops with an illegal instruction. A
variant with reordered float reductions was measured and rejected: it changed
scores by up to 8e-7 and bought nothing.

## `ai.so`

`ai.so` is sqliteai/sqlite-ai 1.0.8 (Apache-2.0), the Linux x86_64 CPU build from its GitHub release. flexSQL uses one function from it, `llm_embed_generate(text)`, which embeds text inside SQL with the pinned Nomic v1.5 model `models/nomic-embed-text-v1.5.f32.gguf` (Apache-2.0, from `nomic-ai/nomic-embed-text-v1.5-GGUF`). Loading `ai.so` costs nothing measurable; the launcher loads the model (about 550 MB, 0.1 s) only when the submitted SQL calls `llm_embed_generate`. `FLEXSQL_EMBED_MODEL` overrides the model path.

The function is not declared deterministic, so compute the query vector once in a `MATERIALIZED` CTE; written inline in a scan it runs once per row:

```sql
WITH q AS MATERIALIZED (SELECT vec_slice(llm_embed_generate('search_query: ' || :question), 0, 256) AS v)
SELECT c.id, 1 - vec_distance_cosine(vec_slice(c.embedding, 0, 256), q.v) AS score
FROM _raw_chunks AS c, q WHERE c.embedding IS NOT NULL ORDER BY score DESC LIMIT 10;
```

Questions take the `search_query: ` prefix and stored text was embedded with `search_document: `; the model needs both. In a scoped call every other `llm_*` and `audio_*` function is refused, because they load or read files.

Both binaries are pinned in `PINS.txt`; neither is committed.

## `fileio.so`

`fileio.so` is SQLite's public-domain `ext/misc/fileio.c` from the `version-3.53.4` tag, vendored as
`fileio.c` and built against the same amalgamation headers as `eval.so`: `readfile()`, `writefile()`,
`lsmode()`, `fsdir()`. The pinned shell already has these built in; the file exists so a host that
runs SQLite through another library (the engine's Python) can load the same functions. Scoped
flexSQL calls, including the remote endpoint, still refuse `fsdir`, `readfile` and `writefile` by name.

```bash
cc -O2 -fPIC -shared -Wall -Wextra -I"$INCLUDE" -o fileio.so.tmp fileio.c && mv fileio.so.tmp fileio.so
```

## `vector.so` (retired)

`vector.so` (sqliteai SQLite-Vector, Elastic License 2.0) is no longer pinned. It is not
shipped in snapshots and `sql-runner` refuses it. The launcher still loads a copy that is
present on disk for a database carrying `_sqliteai_vector` metadata, which keeps the BES
staging image search running on the live checkout until that service's own cutover to
sqlite-vec (FLEX-REPLACE; parity at tag `bes-vec0-parity-v1`). Do not re-add it to PINS.txt.
