# Changelog

Public changes to **flex** ([getflex.dev](https://getflex.dev)).

---

## 0.60.1 — 31 December 2026

Repairs to 0.60.0. Run the installer again to get them; everything flex holds stays.

- A script in your home folder with an ordinary name, such as `json.py`, `queue.py` or `calendar.py`, stopped flex's server for good after a restart. Nothing in that folder changes what flex loads any more.
- On a computer with 6 or 8 GB of memory, flex held its own server below what the embedding model needs, so no message ever got a vector. It is given what it needs.
- `flex setup remove` takes flex off and leaves your history. The installer does the same with `--uninstall`.
- `flex health` asks the server, and says when it does not answer.
- `flex search` with plain words looks for them, and an error ends with exit code 1.
- A search by meaning before the first vectors are made says that they are still being made.
- The install line that ended in `claude-code` works again, and an interrupted command says how to go on with that same command.

---

## 0.60.0 — 30 December 2026

**This version breaks with earlier ones and starts fresh.** Setup stops an older flex, renames its folder to `~/.flex-before-<version>` and leaves everything in it as it was. Nothing is converted. Sessions that Claude Code still has are read again; what only the older folder has stays there.

**Setting it up**

- Paste `Set up flex for me: getflex.dev/setup` to your agent. It asks at most four questions, and nothing is read before a yes.
- It runs on Windows natively, on Linux on ARM, and on older Linux systems such as Ubuntu 22.04 and Debian 12. Intel Macs are not supported in this version.
- `flex setup` has a small step for each part of it, and each prints one JSON object. Setup leaves a flex that runs from its own code alone.

**Search**

- flexSQL answers every question, from the `flex` tool and from a terminal alike. The Python search is gone.
- Qdrant finds the nearest rows for a search by meaning. Where it cannot run, SQLite does, and setup says so.
- Databases are only read, apart from the Ledger. `flex settings set writable` changes that.
- A result comes whole or is refused with its size. It is no longer split into pages.

**Claude Code sessions**

- Every line of a session is kept as it was written, and each message is shown once.
- A long history is read and embedded newest first, on your computer or on your own Modal account.

**Three families**

- **flex-sessions**: Claude Code, which is supported, and Codex and Pi, which are experimental.
- **flex-code** (experimental) takes a repository: `flex init --module flex-code --path /path/to/repo`. It knows what calls a function and what could break when it changes. Several repositories live in one database. Calls in Python, JavaScript and TypeScript are linked to their definitions where Node.js is installed; elsewhere they are matched by name, and the answer says so.
- **flex-wiki** (experimental) takes a folder of Markdown: `flex init --module flex-wiki --path /path/to/folder`. It knows its pages, sections, links and front matter, and follows ordinary Markdown links as well as `[[wikilinks]]`.
- `filesystem` and `obsidian` still work, and are no longer offered.

**Changed names**

- What was called a cell is called a database. The `flex` tool's parameter is `database`, and options are `--database`; the older names are still taken.
- Settings are in the registry. `~/.flex/config.json` is no longer read.

**Moved**

- Reddit, arXiv, GitHub, Hacker News, Goose, DeepSeek and others are in [flex-labs](https://github.com/damiandelmas/flex-labs). Codex, Pi and folders stay here, experimental.

---

## 0.59.1 — December 11, 2026

flexSQL's binaries need no GitHub account.

- `flexsql/fetch-binaries.sh` downloads the SQLite shell and the extensions from this project's
  `flexsql-bin-v1` release with `curl` (a logged-in `gh` is used when there is one), and the embedding
  model from Hugging Face (`nomic-ai/nomic-embed-text-v1.5-GGUF`, Apache-2.0). Every file is checked against its
  sha256 in `flexsql/PINS.txt`. The 0.59.0 note about downloading the model from this project's releases is
  replaced by this.

---

## 0.59.0 — December 11, 2026

Ledger notes are read by when the work happened, and flexSQL is part of the repository.

**Ledger**

- Each note carries the session of its target and the time of its message
  (`target_source_id`, `target_time`), and a `ledger_notes` view reads them with
  `cell_id`, `session_id`, `kind`, `message_time` and `written_at`. Asking for the last
  week of work no longer means slicing ids or sorting by when a note was written.
- Ledger schema version 8. The migration adds the two columns, recreates the views and
  fixes a note whose write time was stored in milliseconds. `python -m
  flex.modules.extension.ledger.targets` places notes written without their location.
- A new note supplies its session and time in the same insert, by selecting them from the
  target cell's message row. `@orient` now teaches that and the query above.

**flexSQL**

- flexSQL, a launcher over a pinned SQLite 3.53.4 with sqlite-vec, sqlite-ai, FTS5 and tracked
  writes, is now in the repository (`flexsql/`). `flexsql/fetch-binaries.sh` downloads its
  pinned binaries and the embedding model from this project's releases and verifies each
  against `PINS.txt`. Linux x86_64 with AVX2 and FMA.
- The `flex` MCP tool hands a query that uses none of the engine's own forms to the launcher
  when it is present (read-only), so the tool and the `flexsql` command give the same answers,
  including file reads. Without the launcher the engine answers as before.
- Questions are embedded by sqlite-ai when the launcher's model is present, and by the
  engine's own embedder otherwise.

---

## 0.58.0 — December 8, 2026

Similarity is scored by SQL on sqlite-vec over a serving store, and the engine
holds no vectors.

**Scoring in SQL**

- Every `vec_ops` score is one SQL statement on sqlite-vec, written by flex's
  scoring module (`flex/retrieve/store_sql.py`) over the serving store: unit
  vectors at the serving width, rows embedded since the store's last update read
  from the source, a long chunk scored by its best window, and hidden sessions
  never scored.
- A plain nearest-neighbour query reads int8 codes first and rescores exactly
  every row that could still qualify, so the result equals the full scan.
- The engine keeps no vectors in memory. The vector cache, its warm-up, memory
  budget and background refresh are gone, and a restarted service answers its
  first query without warming. `FLEX_VEC_BUDGET_MB`, `FLEX_VEC_REBUILD_MIN_S`
  and `FLEX_VEC_DEBOUNCE_S` are removed.
- `diverse` needs `pool:N`, and the `_z` column is no longer produced.

**Serving store**

- `flex serving build|apply|status` manages the store. The worker applies
  each embedding turn's changes from the source's change log; a source that has
  not changed is left alone.
- Retrieval worlds score by SQL over their members' serving tables, and map
  only the rows a query returns to world ids.

**Dependencies**

- `sqlite-vec` (0.1.9 up to 0.2) is a runtime dependency. `FLEX_SQLITE_VEC`
  points the engine at a pinned build instead.

---

## 0.57.0 — December 5, 2026

Whole results by default, whole text at ingestion, and a vector cache that
stays fast while sessions are being written.

**Nothing cut unless you say so**

- Serving limits (result counts and sizes, query timeout, concurrency, the
  vector-cache budget, request and query sizes) are declared values set in the
  environment. Unset means no limit. A response served from a vector matrix
  that is behind its cell says so.
- `vec_ops` returns every candidate unless the query sets `pool:N` or the SQL
  limits it, and returns an empty set when nothing matches. Rows of another
  vector width, hidden chunks and undated rows are reported in a `_notices`
  column. Rows without a readable timestamp are left undecayed instead of
  dated 1970.
- The general presets return every row, whole text and full ids by default;
  their limits are declared parameters.

**Whole text at ingestion**

- Every chunk is embedded whole, as token windows within the model's limit;
  retrieval scores a chunk by its best window. The old 512-token and
  4,096-character cuts are gone. `python -m flex.compile.windows` re-embeds
  only the chunks the old cut clipped.
- Claude Code and Codex sources keep tool output, short bodies, records and
  events as the source wrote them.
- In code cells, every line of a file now lands in some row: text after a
  nested definition, and module-level code after a file's first definition,
  used to fall into none. Files are re-chunked as they change.

**Vector cache**

- A refresh reads only the rows whose vectors changed, from a change log the
  generation triggers keep (`_vector_changes`), instead of reading the whole
  table again. A full rebuild still happens hourly, and whenever the log cannot
  account for every change.
- Loading a cache no longer sorts every embedding to find the vector width,
  builds in batches, and leaves no partial files behind if interrupted. A
  rebuild reads one consistent snapshot and keeps serving the old cache if the
  new one comes back incomplete.
- Each chunk's text length is kept beside its vector, so a length filter is
  answered from memory.
- Query embeddings no longer wait behind a whole document embedding request.
- Modules can declare a vector form that warms and refreshes the cache the way
  `vec_ops()` does.

**Engine**

- `self()` works wherever SQL allows it, with its own scope per call.
  Documents mount whole. New cells are listed unless registered otherwise.

---

## 0.56.1 — November 16, 2026

A small fix release for the MCP tool list and cell registration.

- The MCP tool list now also skips a cell that resolves but cannot be opened,
  such as a file that is not a SQLite database. It is logged once, and every
  other cell stays listed and queryable.
- Skipped cells no longer appear in the tool's cell examples or in the
  unknown-cell error.
- Registering a new cell now stores `active=1` explicitly. An explicit value
  still wins, and re-registering keeps the existing state.

---

## 0.56.0 — November 11, 2026

This release gives local capture one scheduler, moves embedding onto its own
bounded lane, adds an sd-store file-identity provider, and tightens what stock
cells teach agents about themselves.

### One owner for local updates

- The worker runs a single registry-driven scheduler. Every enrolled local cell
  gets startup reconciliation, periodic reconciliation and exact-path events.
  Jobs run as bounded, disposable process groups with retry backoff, and
  membership is reread every 15 seconds, so a new or changed declaration is
  picked up without a restart.
- Events are an optimization, not the correctness path. A watcher that dies is
  rebuilt with backoff and its debt is recorded once; events are filtered before
  paths are resolved; a failed corpus event can no longer stall live session
  capture.
- A partial reconciliation resumes within 15 seconds and leaves the cell free in
  between. A pending append check no longer postpones the reconciliation that
  would clear its debt. The worker sends a systemd watchdog heartbeat after every
  step, so a stalled loop is restarted.
- Pi refreshes through targeted structural transactions on a poll-owned entry
  point, and its watcher starts earlier. Codex preserves indexed history when
  rollouts share a session ID and skips colliding rollouts. Filesystem
  reconciliation skips files whose durable state is unchanged.

### Embedding on its own lane

- Semantic work runs as one job at a time in a slot of its own, after structural
  work, rotating between session cells and tagged document cells under a fixed
  time budget. A turn that ends with debt pending comes back shortly.
- Drains continue while debt remains, reach old rows, and cover documents.
  Oversized texts are clipped, client payloads stay within the service limits,
  and write-back is guarded by object and content generation. Queries are served
  ahead of drain slices.
- Vector-generation triggers are idempotent, and the engine's vector cache
  rebuilds at most every five minutes on generation drift. Session enrichment
  runs at most once a day, after the backlog is drained.

### File identity

- A public install keeps SOMA as its identity provider. A selectable sd-store
  provider is used only where an sd-store helper (`sd-seam`) is also present;
  `FLEX_IDENTITY=soma` or `sd-store` selects one explicitly, and a cell can pin
  its own provider in its metadata. Existing SOMA uuids keep resolving.
- SOMA treats copies as new entities, never mints ephemeral paths, and tolerates
  an ALTER race on open.

### Filesystem compiler

- `.sql` files are a new indexed file kind.

### Presets and orientation

- Stock presets are seeded only where their queries compile against the
  database, and a retired-names list keeps retired presets retired, including in
  Ledger.
- Coding-agent and document `@orient` presets drop the documentation mount and
  derive their retrieval operations per path. `@delegation-tree` is fixed for
  deep chains, and the shared coding-agent views build only from the columns and
  joins a cell actually has.

### Ledger

- Annotations gain range targets and metadata, a query-local graph projection
  and session targets. Annotations are keyed on their target, and an insert
  trigger assigns the ID.

### MCP

- Tool descriptions skip a cell that cannot be resolved instead of failing the
  whole list.

### Registry

- Registering a cell no longer publishes it. A new cell is listed only when it
  is registered with `publish=True`, which every installer and `flex.sdk`'s
  `register` do, and publishing first checks that the database exists and has
  `_meta`. A script that calls `register_cell` directly now gets an unlisted
  cell, still queryable by exact name. Cells registered by earlier versions keep
  their visibility.

### Containers and live Codex capture

- `FLEX_RUNTIME_OWNER=external` lets a container initializer compile cells
  without registering services, stopping running ones or wiring MCP clients;
  the default behaviour is unchanged. This is the seam the Windows container
  distribution uses.
- The public worker follows live Codex rollout appends: the first full index
  records the append receipt, and watcher events for Codex files go through the
  provider's own reconciliation instead of the Filesystem fallback.

---

## 0.55.1 — September 19, 2026

### Bounded local memory

- Coding-agent installs now publish text, FTS, relationships, views, and
  presets first, then leave observable semantic debt for the worker. `flex
  init` no longer loads a model or blocks on historical embedding/enrichment;
  callers needing an explicit maintenance boundary use `flex sync --full`.
- Background compilers share the lazy model owner in the local MCP process.
  Vector artifacts build in bounded batches directly to disk, carry
  transactional generation receipts, and map read-only for reuse. Structural
  queries and `@orient` do not warm vectors or load the model.
- Startup residency is now an independent `prewarm` policy managed by `flex
  warm`; Registry `active` continues to mean availability. Service memory caps
  and VectorCache admission budgets scale to the host/cgroup instead of using a
  workstation-specific ceiling.
- `flex search` reuses the local query service by default, avoiding a second
  short-lived cache/model owner. An ambiguous timeout is not retried.

### Live Codex capture

- Initial Codex indexing now records the stable per-rollout cursor required by
  the bounded append worker. The public worker also routes Codex file events
  through the provider-native reconciliation path, so new and growing rollouts
  become searchable and remain available after worker restarts.

### Fast, faithful coding-agent orientation

- Coding-agent `@orient` retains instructions, query surfaces, graph guidance,
  presets, and samples, while exact live shape and coverage audits move to
  `@stats` and `@coverage`.
- Hub guidance reads the materialized source graph directly rather than
  expanding the aggregate `sessions` view.

---

## 0.55.0 — September 19, 2026

### Experimental Windows container distribution

- Flex now has a provider-general Docker Desktop/WSL2 distribution surface: an exact
  released-wheel image, disposable per-module initializers, one persistent worker,
  narrow source mounts (read-only except explicit SQLite WAL sidecar directories), a durable Flex volume, and one universal stdio MCP
  command over the complete cell registry.
- The PowerShell bootstrap detects known native source stores and accepts explicit
  module/source mappings for packaged or external modules. It does not install Docker,
  agent CLIs, or provider-specific Flex builds, and ordinary uninstall retains cells.
- The 0.55.0 beta passed clean-Windows live JSONL, Docker Desktop restart, Compose
  recreation, MCP, and data-retention receipts. Full Windows OS reboot and
  cross-version upgrade proof remain gates for stable support; native Windows Python
  execution is still not claimed.

---

## 0.54.1 — August 13, 2026

### Honest full-sync outcomes

- `flex sync --full` now preserves its existing local-service quiescence during
  enrichment rebuilds, always attempts captured service restoration, and exits
  nonzero with a phase-labelled summary if any sync phase fails. A failed or
  timed-out rebuild can no longer print `Sync complete.` or look successful to
  shell automation.

---

## 0.54.0 — August 13, 2026

This release makes local flex cells more durable under interruption, gives them
a continuity layer, and closes the public package around one universal query
surface. It is a substantial reliability and recovery release, not a new
hosted-service dependency: cells and their evidence remain local SQLite files.

### Reliable local operation

- Background capture, reconciliation, and enrichment now run within explicit
  time budgets and report their work honestly, so long-running maintenance does
  not monopolize the local worker.
- Refresh has explicit admission and committed freshness receipts. A worker can
  distinguish queued work from a completed publication, preserve pending work
  across interruption, and retry a failed filesystem reconciliation immediately
  rather than waiting for the next full cadence.
- Fresh and legacy vector cells establish the correct Nomic embedding contract
  before ingestion. Full sync and re-embedding quiesce local services first,
  then restore them after the exclusive operation completes.
- Filesystem identity remains portable when extended attributes are unavailable,
  and watcher/event failures fall back to reconciliation rather than silently
  claiming the cell is current.
- Lifecycle, registry, health, and refresh reporting now surface worker state,
  committed generations, source high-water marks, and reconciliation needs as
  separate facts.

### Evidence and continuity

- Claude Code and Codex recovery retain repository/path occurrence evidence,
  recover full message bodies more reliably, and preserve useful partial
  captures rather than discarding the surrounding session.
- New recovery views and presets support exact session, message, observed-file,
  file-provenance, and path-history investigation without requiring a vector
  scan to answer a structural question.
- Large query results are windowed locally and can be continued without
  re-running the original SQL, keeping MCP responses bounded while preserving
  the complete result set.

#### flex Ledger: continuity over evidence

**flex Ledger is a new local, SQL-native continuity layer for agents that need
to resume real work, not merely retrieve a recollection.** It creates its own
SQLite cell on first use and attaches durable annotations to exact objects in
any other flex cell—sessions, messages, source files, or other addressable
evidence—without rewriting a target cell's canonical content or schema.

- **An agent chooses what becomes memory.** It can inspect its own current
  session structurally, open the provider's ordered message index, distinguish
  complete messages from deliberately compact stubs, and annotate the exact
  turn that contains a decision, discovery, correction, or unresolved boundary.
  The annotation is an authored landmark; the provider-native message remains
  the evidence.
- **Every landmark remains provable and revisable.** Annotation identity is
  derived from its exact target, with explicit runtime provenance, full-text
  retrieval, and transactional revision history. An interpretation can evolve
  without losing earlier wording, source order, or the link back to the object
  that prompted it.
- **Compaction has a recovery path.** After a context reset, `@hydrate`
  reconstructs the selected lineage with the current exact message bodies in
  provider-native order. It follows bounded result pages to completion, rather
  than replacing the lost context with an opaque generated summary.
- **Continuity is navigable, not just searchable.** `@index` materializes a
  local map of selected landmarks, revisions, relationships, and neighboring
  objects. `self()` binds the work to the calling runtime's exact session and
  can expand it into a selected world of related objects across registered
  cells. The result stays relational and SQL-composable: annotations,
  provenance, target objects, and relationships remain visible.
- **Ledger writes only its own layer.** Other cells remain read-only. Ledger's
  declared `annotations` relation accepts direct SQL insert, update, and delete
  operations while preserving its history and leaving attached cells untouched.

Ledger's local-first spatial vocabulary—wings, halls, and rooms—is inspired by
[MemPalace](https://github.com/MemPalace/mempalace). The crucial difference is
that Ledger is not a separate semantic memory store over conversation text: it
is an independent, evidence-native system that lets agents intentionally mark,
inspect, and rehydrate exact objects from the live flex world.

### One universal flex interface

- MCP now advertises one universal query tool, `flex(cell, query)`. Existing
  `flex_search` calls remain accepted for installed clients during migration,
  but new clients and packaged skills use `flex`.
- Cell orientation, saved SQL, keyword retrieval, semantic retrieval, and
  exact source recovery remain cell-defined capabilities behind that one
  interface—MCP is transport, not a separate topology for every module.
- Optional remote relay control is clearly separated from the query interface;
  it is an operational capability, not another retrieval surface.

### Filesystem and module operation

- The generic filesystem compiler has a public worker fallback for event
  invalidation and reconciliation when richer optional lifecycle integrations
  are not installed.
- Public source modules share safer refresh behavior and more complete
  orientation/freshness contracts, including coding-agent, document, and
  external-source cells.
- `flex init --module filesystem --no-mcp` creates a generic filesystem cell
  without modifying Claude MCP configuration or installing Claude skills.

### Public distribution and installation

- The installer verifies a required SHA-256 sidecar with Python on both macOS
  and Linux, instead of relying on Linux-only `sha256sum`.
- Installer help now covers Codex and filesystem use, accurately describes
  uninstall data retention, and documents current macOS/Linux support. Native
  Windows support is not claimed yet.
- Public package data includes the shipped Claude banner asset, and the PyPI
  README uses the public repository image URL.

---

## 0.53.0 — July 14, 2026

### Unified filesystem compiler

- `flex init --module filesystem --path PATH` now compiles Markdown, Python,
  JS/TS, and readable text into one watched cell. Nomic v1.5 fp32/768 storage
  with serve-256 is the default; `--no-embed` preserves identical structure
  with NULL vectors, and `--obsidian` adds vault semantics only to Markdown.
- One atomic per-file writer owns initial build and refresh. Empty files remove
  their stale searchable version, unreadable or failed files preserve the last
  good version, and required embedding/enrichment failures cannot claim freshness.
- Filesystem reconciliation compares against durable source state on cold start,
  catches edits made while the daemon was stopped, and uses events only as the
  latency path. Deletes and missed events remain reconciliation-owned.
- `instant`, `markdown`, `obsidian`, `codegraph`, and `code` remain compatibility
  aliases with their former narrow/no-embed behavior. Existing legacy cells are
  not relabeled or rewritten.

---

## 0.52.0 — July 14, 2026

This release makes a cell's declared contracts executable: one reproducible
embedding space, committed freshness receipts, scale-safe evidence recovery,
and query surfaces that expose ambiguity or unavailability instead of guessing.

### Changes

- **One portable embedding space** — newly embedded cells use the official
  Nomic v1.5 fp32 ONNX model at native 768-dimensional storage and per-cell
  Matryoshka serving at 256 dimensions. `flex init` downloads the ~522 MiB
  artifact and tokenizer from a revision-pinned upstream URL, verifies both by
  SHA-256, and installs them atomically. Existing pre-0.52 cells remain pinned
  to their retained legacy model until `flex reembed` safely migrates them by
  copy, verification, and atomic swap; flex never silently interprets stored
  vectors as a different space.
- **Production-scale coding-agent recovery** — Claude Code and Codex gain an
  indexed observation projection for `@full`, observed-file, path-history, and
  bounded session-tail reads. Structural recovery no longer warms multi-GB
  vector matrices. Exact duplicate vectors are collapsed before MMR selection.
- **Freshness is a committed fact** — multi-root event watches and fair,
  size+mtime reconciliation cover every declared selection. Registry health now
  distinguishes dispatch, committed generations, source high-water marks, and
  pending reconciliation instead of treating activity as completion.
- **Honest code graphs** — same-named callees are labeled candidate sets rather
  than fabricated certain edges; callers can qualify by definition or file.
  Structural subtree reads use one-row node tables and avoid view fan-out.
- **Profile-owned document surfaces** — markdown, Obsidian, and structured-doc
  profiles own their views, presets, and refresh behavior. Malformed dates are
  rejected into queryable health defects. Obsidian cells expose notes, tags,
  Dataview fields, wikilinks, hubs, orphans, and ghost-note presets.
- **Fail-loud Hub transfers** — a named-cell miss, incomplete object-store
  credentials, provenance mismatch, or non-public bucket without an explicit
  base URL now aborts instead of reporting a successful no-op or publishing a
  manifest URL that cannot resolve. Registry `origin` records whether a cell is
  public or private rather than inferring provenance from its URL.
- **Retrieval scores keep their meaning** — MMR uses diversity only to select
  candidates and publishes each result's true relevance. Exact duplicate
  vectors collapse before selection, decay follows its documented exponential
  half-life, and natural-language FTS input is sanitized consistently.
- **Structural invariants heal forward** — edge tables enforce duplicate-safe
  uniqueness, chunk rollups and presentation views are regenerated from shared
  builders, and refresh paths upgrade compatible older schemas before writing.
- **Interface closure** — active unlisted cells remain hidden from discovery but
  are callable by exact MCP name; retired cell names refuse rebuild advice.
  Filesystem orientation labels raw versus projected counts, reports full roots
  and freshness, handles punctuation as FTS token boundaries, and uses uniform
  JSON success envelopes.

## 0.51.0 — July 2026

flex compiles any folder, repository, or document tree into a portable, queryable local **cell** — and now
keeps it always current. This release brings the filesystem and code-graph compilers, a hub for pulling and
publishing cells, and a per-file incremental engine that retires the old full-tree regen. Identity, capture,
and serving are hardened underneath.

### What's New

#### flex filesystem — a no-embed compiler for any folder tree

Point flex at any folders and get one SQLite cell you query by FTS5 and structural SQL — a recursive node
tree (`module ⊃ section`), path/section navigation — with **no embeddings** (free, fast, watched by
default). It compiles in seconds and every query is plain SQL or a preset, not an approximate-nearest-
neighbor lookup. `--embed` builds a vector cell over the same folders when you want semantic retrieval. The
payoff is the **SOMA `file_uuid` hinge**: every file carries a machine-global identity, so a filesystem cell
joins to the coding-agent session cells on that identity — "what a file says" next to "who touched it."

#### flex codegraph — a repository as a queryable graph

The code profile compiles a repository into one cell as a navigable graph: a symbol tree
(`module ⊃ class ⊃ method`) with a **call graph** and an **import graph**. Ask who calls a symbol
(`@callers`), what it calls (`@callees`), the transitive blast radius of a change (`@impact`), or a file's
subtree (`@subtree`) — in plain SQL, exact not fuzzy. Python (`ast`) and JS/TS (`tree-sitter`). No
embeddings, no running daemon.

#### flex hub — pull and publish prebuilt cells

`flex hub pull <cell>` fetches a prebuilt, checksum-verified cell and registers it — search runs entirely on
your machine against the local file, no ongoing network dependency. `flex hub view` lists what's available;
`flex hub status` shows connection and publish state; `flex hub push` (optional) publishes your own.

#### One compile path for markdown, Obsidian, and structured docs

One auto-routing pipeline replaces three parallel implementations; structured-doc cells gain a
`category × subtype` coordinate and section-grain retrieval, and a corpus can opt into declarative chunking
per folder or file type (`.flexchunk.json`), lossless by default.

#### Always-current cells — incremental refresh, no regen burn

Filesystem and code cells re-index **per file** instead of regenerating the whole tree on a timer. The
periodic reconcile walk that guarantees correctness prunes `.git`/`node_modules`/`venv`/build dirs at
traversal (682ms → 43ms on a large markdown tree; 698ms → 7.5ms on a code repo) and runs as a cheap
correctness floor (~0.76% CPU) with delete-authority — a removed file's rows are pruned. The full-tree
regen and its CPU burn are retired; `last_refresh` now reports real index activity.

### Changes

- **Event-driven capture replaces the poll loop** — the Claude Code worker wakes on filesystem events
  (watchdog/inotify) instead of a fixed two-second timer, with a 60-second reconciliation backstop,
  automatic fallback to polling, and a per-tick time budget on the embedding sweep.
- **Capture daemon reliability** — fixed a crash-loop where a test fixture could kill live capture/MCP
  services; enrichment cadence persists across restarts behind a startup grace; `flex init` no longer
  bounces the daemon on a lightweight `--regen`/`--path`/`--remove`; service kills are scoped to this
  `FLEX_HOME`.
- **SOMA file identity — hardened, and unified across every build path** — read-path identity resolution no
  longer takes a write lock (fixing stalls under load), stamping batches through a single writer, heal skips
  identity collisions instead of clobbering. `_edges_fs_identity` (one row per file) is now minted by all
  three filesystem build paths through one shared pattern, with a single-sourced exclusion for ephemeral
  corpora and delete-time pruning; `flex soma backfill-identity` stamps existing cells (and creates the
  table on cells that predate it) without a rebuild — verified full coverage across all filesystem cells.
- **Deep-heading content no longer lost** — heading-tree slots are sized to a document's actual maximum
  depth instead of a fixed cap, closing a content-loss class on deeply nested documents.
- **Code cells: multi-directory + build-output pruned** — a code cell indexes multiple directories from its
  stored selections, and the walk prunes build output (`out/`, `_next/`, `.output/`, `target/`, `*.min.js`)
  so a repo cell indexes roughly its tracked source.
- **Embed-off cells tell the truth** — a structural (no-embed) cell serves its own lean `@orient` describing
  its real, discovered columns (not a template referencing vector operators it lacks), skips vector-cache
  warmup it does not need, and mounts structural instructions. `@orient` is an embed-aware, per-cell contract.
- **Presentation views self-heal**, and **cell-shipped presets survive a rebuild** (`.flexpresets.json` is
  read, cascaded, and re-inserted on regen).
- **Lower memory, more headroom** — memory-mapped vector matrices (`FLEX_VEC_MEMMAP`, reclaimable without
  swap) and configurable ONNX inference threads.
- **flex-mcp steadier under load** — independent HTTP-connection and query-execution limits, vector-cache
  refresh moved off the query thread (serve-stale + background rebuild + atomic swap), and `flex warm` for
  eager-vs-lazy cell loading.
- **Retrieval honesty and freshness** — keyword search reports terms it couldn't match, semantic search
  exposes a result's distance above its pool's noise floor, undated docs get an effective date backfilled
  from git/filesystem, and cells declaring a refresh module get auto-refresh wired up.
- **Retired the experimental multi-model reembed apparatus** — the `flex reembed` command and the
  model-registry path are removed from the public surface; cells build against a single default embedder.

*Consolidation note: the filesystem engines are unified at the compile/index layer; the user-facing install
verbs (`filesystem` / `codegraph`) route to them but are not yet collapsed into a single routing surface —
that consolidation is in progress.*

## 0.40.0 — June 2026

### Changes

#### Shell Operations Become File History

Files created or modified through shell commands — `cat > file`, `tee`, heredocs — now appear in `@file` and `@file-provenance` lineage alongside structured edits. The detector rejects shell syntax that only looks like a path, so inferred operations stay clean. Provenance answers "where did this file come from" even when no editor ever touched it.

#### Recovery Presets

`@full id=...` climbs from a clipped search hit to the exact full source body. `@observed-file path=...` and `@file-history path=...` treat terminal reads — `sed`, `cat`, `rg` — as first-class file observations, returning ordered timelines for any path fragment. Search results are clues; these presets are the evidence.

#### Every Cell Teaches Its Own Retrieval

All shipping modules now carry a full retrieval manual mounted into `@orient`: the three-phase query pipeline (SQL pre-filter → vector scoring → SQL composition), modulation tokens, exact-term vs semantic guidance, and runnable examples written against that cell's real columns and presets. `@orient` itself is never truncated — orientation arrives whole.

#### Four New Sources (Beta Tier)

`flex init --module reddit | hn | github | arxiv` — subreddit-scoped Reddit via Arctic Shift (no auth), Hacker News via Algolia (no auth), GitHub Issues (works unauthenticated with honest rate-limit warnings; `GITHUB_TOKEN` for 5000 req/h), and arXiv (no auth, rate-respectful defaults). Beta tier: CI-tested, issue-driven fixes.

#### flex-labs: The Public Workshop

Experimental modules and skills now live at [github.com/damiandelmas/flex-labs](https://github.com/damiandelmas/flex-labs) — installable over a stable flex via `~/.flex/modules/`. Day one: devto and lobsters source modules, aider and opencode coding-agent memory adapters, and three skills (flex-topology, flex-archeology, flex-digest). Labs modules graduate to the wheel through field reports plus a cold-start test matrix.

#### Multi-Runtime Memory, Honest Labels

Codex cells read declared `.codex` homes beyond the global default, with per-session source provenance. Shared ACP views (`acp_sessions`, `acp_events`, `acp_category_coverage`) now label each row with its true provider. Goose cells preserve provider/model/mode metadata.

#### Memory Footprint Fixed

The MCP server's vector cache now appends incrementally instead of rebuilding, under an LRU byte budget with a hard service memory cap. Long-running servers no longer ratchet from gigabytes to tens of gigabytes. Documentation/context cells skip unchanged files by content hash, so daemon restarts stop re-embedding entire corpora.

#### Cold-Start Test Matrix

Every public module's documented setup path now runs in CI from a fresh install against real APIs — including the documented refusal behaviors. The matrix caught and fixed real bugs before this release shipped them.

## 0.30.0 — May 27, 2026

### Changes

#### Codex As A First-Class Source

Codex sessions index alongside Claude Code through one query surface: session history, prompts, assistant turns, tool calls, file evidence, and stock presets. Codex refresh scans multiple declared Codex homes instead of only the global `~/.codex/sessions`, with per-session provenance recorded in `_types_codex_source`. It keeps one canonical `codex` cell and deliberately avoids broad filesystem crawling.

#### Shared Coding-Agent Views

Claude Code and Codex now expose shared `acp_sessions`, `acp_events`, and `acp_category_coverage` views, so different runtimes are inspected through one vocabulary. Each runtime's `@orient` is more self-contained — an agent can read the storage model and evidence path directly from the cell instead of needing external documentation.

#### Source Recovery Presets

Added shared `@full`, `@observed-file`, and `@file-history` presets for session cells. These solve the case where search finds a clipped `chunks.content` row while the full body lives in `messages.file_body`. `@observed-file` and `@file-history` also treat terminal reads such as `sed`, `cat`, and `rg` as first-class source observations, not only explicit file edits, making artifact recovery direct.

#### Orient Instruction Mounts

Added `_flex_docs`, a read-time temp table that lets `@orient` surface packaged cell instructions and optional local notes. Docs load from controlled Markdown paths — not indexed into the cell, not exposed as arbitrary filesystem reads. A static `instructions` cell gives agents a fallback query when packaged skills are unavailable: `{"cell":"instructions","query":"@orient"}`.

#### MCP-First Agent Surface

The overloaded CLI skill was replaced by a clearer split: a public `flex` retrieval skill plus session-specific `flex-sessions-claudecode` and `flex-sessions-codex` skills. Agent guidance now points at MCP search first, with the tool description explaining the four retrieval modes — SQL, presets, `keyword()`, and `vec_ops()`. Raw diagnostics live under `flex core`; top-level `flex search` is intentionally redirected there.

#### Focused Discovery And Health

Default MCP discovery is smaller: active listed sources show by default, active unlisted sources stay queryable by exact name, and inactive sources stay unavailable. `flex status`, `flex status --problems`, and `flex health` report local source health. Worker retry on repeatedly-failing unchanged session files is quieter.

## 0.20.0 — April 29, 2026

### Changes

#### Published To PyPI

flex became installable from PyPI as `getflex`, published through GitHub Actions Trusted Publishing from the public repository. The `getflex.dev` installer resolves the published wheel and checksum, so `pip install getflex` and `curl -sSL https://getflex.dev/install.sh | bash` both serve the released version.

## 0.10.0 — April 3, 2026

### Changes

#### flex SDK

Introduced the SDK for building a cell from any source without writing view SQL or importing module internals. `index()` indexes a text list or folder in one line; the structured path — `create`, `source`, `ingest`, `link`, `embed`, `graph`, `register` — adds typed metadata, tree edges, and graph intelligence. `create()` reuses an existing cell path instead of orphaning databases, and `register()` carries lifecycle and refresh controls (`static` / `refresh` / `watch`).

#### Lifecycle And Status

Cell lifecycle moved into the registry as a single control plane. `flex status` reports lifecycle, last refresh, and state across cells.

#### Hybrid Retrieval Hardening

`keyword()` gained a scoped pre-filter so BM25 ranks within a subset instead of the global index, plus FTS5 sanitization for natural-language input and rank normalization that makes `keyword()`/`vec_ops()` score fusion meaningful.

#### Install Paths

Install split into base flex (`flex index` ready) and a full `claude-code` pipeline (session scanning, worker, services, MCP). Wheels are hosted on `getflex.dev`.

## 0.9.0 — March 14, 2026

### Changes

#### Indexing And Scale

Added file-body indexing — content from Write, Read, and Edit tool results is chunked by language and embedded alongside session messages. Session parsing became fork-aware, code files split along structural boundaries via tree-sitter, and graph builds scaled to large cells through FAISS nearest-neighbor search with NetworKit graph algorithms.

## 0.8.0 — March 13, 2026

### Changes

#### Public Release

The public repository was released under MIT with public install artifacts.

#### Unified Query Surface

A single `chunks` view made content queryable across source types, with `type` as a column rather than a separate view per substrate. `vec_ops()` tokens were renamed around retrieval behavior (`similar:`, `suppress:`, `centroid:`, `pool:`) and gained `decay:` for temporal score decay.

## 0.7.0 — March 10, 2026

### Changes

#### arXiv Source

arXiv became the first non-conversation source — searchable papers with research-oriented views, proving the cell shape generalizes beyond coding-agent sessions.

## 0.5.0 — March 7, 2026

### Changes

#### Scoring Engine And Worker

The scoring engine moved to a compiled implementation while keeping query compatibility. Session indexing moved to size-based polling, which reliably captures sub-agent sessions and any still-growing session instead of marking partial syncs done.
