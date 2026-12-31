<p align="center">
  <img src="https://raw.githubusercontent.com/damiandelmas/flex/main/assets/banner.png" alt="flex" width="100%">
</p>

# flex

[![PyPI](https://img.shields.io/pypi/v/getflex)](https://pypi.org/project/getflex/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/)

**Composable retrieval for AI agents.**

flex compiles coding-agent sessions, folders, repositories, and supported data
sources into self-describing SQLite **databases**. An agent can inspect one, narrow
its data with SQL, search it by keywords or meaning, and follow results back to
source evidence — all through one MCP tool.

Each is a portable knowledge artifact, not a pile of flattened chunks. It keeps
the schema, relationships, identity, provenance, and retrieval operations that its
source can support. flex runs locally by default; a hosted retrieval service is not
required.

## quick start

Paste this to your agent:

```text
Set up flex for me: getflex.dev/setup
```

It looks at your computer, asks at most four questions, installs flex, and shows
you an answer about your own past work. Nothing is read before you say yes.

flex runs on Macs with Apple chips, on Linux, and natively on Windows, with an
Intel or AMD processor there. The download is about 1.2 GB, most of it the
embedding model. To install without the conversation:

```bash
curl -fsSL https://getflex.dev/install.sh | sh      # Mac and Linux
irm https://getflex.dev/install.ps1 | iex           # Windows, in PowerShell

flex setup look        # then fetch, start and status: each prints one JSON object
```

Then ask:

```text
Use flex to orient me to my coding history, then find the decisions that shaped
this project in the last week.
```

The agent's first tool call should be the database's own orientation preset:

```json
{"database":"claude_code","query":"@orient"}
```

or, in a terminal, `flexsql claude_code "@orient"`.

### what is kept, and who can read it

flex keeps what your sessions hold: prompts, tool output, local paths, and so any
password that was ever written in one. It is stored on your own computer under
`~/.flex/`, and is not encrypted. Nothing leaves the computer, unless you choose to
embed a long history on your own Modal account. Other people who sign in to the same
computer cannot ask it: the tool answers only a program that shows the key in
`~/.flex/tool-key`, which only you can read.

Deleting a session's file does not take it out of flex, and there is no command yet that
forgets a single session. Deleting `~/.flex/` forgets everything.

### taking flex off

```bash
flex setup remove             # says what it would take off, and what stays
flex setup remove --yes       # takes it off
```

It stops and removes flex's services, its tool in Claude Code, its skills, what it
downloaded and the program itself. Your history stays in `~/.flex/`, for you to keep or
delete. Where the `flex` command no longer works, the installer does the same:
`curl -fsSL https://getflex.dev/install.sh | sh -s -- --uninstall`.

## three families

| | you point it at | an agent can ask |
|---|---|---|
| **flex-sessions** | Claude Code, Codex, Pi | what was asked, decided, tried and changed, and where the work was left |
| **flex-code** | your repositories | what calls this, what breaks if it changes, where it is defined |
| **flex-wiki** | folders of Markdown, an Obsidian vault among them | what is written about something, where it sits, what links to it |

Claude Code is connected by setup, and is supported. The others are experimental, and
off until you ask for them:

```bash
flex init --module codex
flex init --module pi
flex init --module flex-code --path /path/to/repo       # run it again to add another
flex init --module flex-wiki --path /path/to/folder
```

Each is one more database behind the same tool, with an orientation of its own:

```bash
flexsql DATABASE "@orient"
```

`@orient` returns the database's views, their columns, the searches, and the saved
queries. Trust it over generic documentation: it is generated for the database you are
actually querying.

**flex-code** reads functions, classes, calls and imports into one database for all
your repositories, called `flex-code`. It answers by structure and exact text, and has
no vectors. Files that Git ignores are left out. In Python, JavaScript and TypeScript each
call is linked to the definition it means. That needs [Node.js](https://nodejs.org): the
first repository downloads two code indexers from npm into `~/.flex/scip`, about 100 MB.
Without Node.js, and in other languages, calls are known by name only, and the answers say so.

**flex-wiki** reads pages, sections, links and front matter, one database for each
folder. The folder tree is part of what it knows. Its vectors are made on your own
computer, and `--no-embed` leaves them out.

A repository with documents in it takes both. Each says how many files it left to the
other, and one query can open the two together.

One scheduler in the worker keeps every database current: filesystem events bring
changes in as they happen, and a periodic check catches what was missed while flex was
stopped. An update that fails keeps the last good version.

## what flex makes possible

### coding history as a database

Claude Code and Codex sessions retain prompts, replies, tool calls, file reads and
edits, repositories, projects, and sub-agent traces. flex indexes history that
already exists and keeps it current as you work, so a running session becomes
searchable without a restart. Claude Code is the source that is supported; Codex is
experimental.

Ask questions such as:

```text
Use flex to find the history of worker.py. Which sessions read or changed it,
what decisions were made, and where is the full source evidence?
```

```text
Use flex to reconstruct why registry.py was introduced. Separate proposed ideas,
failed approaches, and the implementation that shipped.
```

```text
Use flex to summarize what we built this week, grouped by project and touched
files. Recover the source turns for every major claim.
```

Search results are entry points, not the final evidence. Claude Code's database ships
presets such as `@asked`, `@full`, and `@file-history` for moving from a
matching chunk to the complete turn, file observation, or ordered lineage.

### an agent that picks up its own work

The **Ledger** is a small database of notes on past sessions, each tied to the exact
messages it is about. An agent keeps notes on its own work there, and picks the work
up again after a compaction or in a new session. Another agent can go from a short
description, to the account behind it, to the original words. It comes with every
install and starts empty.

### code as structure

```bash
flexsql flex-code "@callers symbol=create_embedder repo=REPO"
flexsql flex-code "@impact symbol=create_embedder repo=REPO"
```

Navigation is also ordinary SQL, over `code_objects` and `code_relations`. A call that
cannot be tied to one definition stays marked as ambiguous.

### a folder of Markdown as a wiki

```bash
flexsql my-docs "@tree"
flexsql my-docs "@links page=guide/install.md"
```

By meaning, over its sections:

```sql
SELECT v.score, s.path, s.heading, s.content
FROM vec_ops('similar:durable reconciliation after restart pool:12') v
JOIN sections s ON s.id = v.id
ORDER BY v.score DESC
```

## retrieval is a composition

Every retrieval query has three possible stages:

```text
SQL pre-filter  ->  keyword / semantic scoring  ->  SQL composition
```

1. **Pre-filter** the candidate set by date, source, type, project, path, or any
   other SQL predicate.
2. **Search** the eligible rows with full-text, semantic, or hybrid retrieval.
3. **Compose** results with the rest of the database: join source records, group by
   session, recover files, apply graph features, or rerank.

The important boundary is that filtering happens before scoring. An agent can ask
for recent assistant turns from one repository and then search that set, instead
of retrieving globally and hoping a post-filter leaves useful results.

### programmatic vector retrieval

[flexvec](https://github.com/damiandelmas/flexvec) exposes the score array inside
SQLite so semantic retrieval can be shaped before rows are selected.

| token | operation |
|---|---|
| `similar:TEXT` | search toward a concept |
| `suppress:TEXT` | push a concept out of the result set |
| `diverse` | select across subtopics rather than near-duplicates |
| `decay:N` | favor recent content with an N-day half-life |
| `centroid:id1,id2` | search from the average of examples |
| `from:A to:B` | search along a conceptual direction |
| `pool:N` | how many rows come back |

For example:

```sql
SELECT v.id, v.score, m.session_id, m.content
FROM vec_ops(
  'similar:system architecture
   diverse
   suppress:landing page copy
   pool:5',
  'SELECT id FROM transcript WHERE type = ''assistant'' AND content_type = ''text''
     AND timestamp >= unixepoch(''now'', ''-7 days'')'
) v
JOIN transcript m ON m.id = v.id
ORDER BY v.score DESC
```

The diversity objective selects rows but does not replace their relevance scores;
published scores retain their similarity meaning.

## source modules

| family | module | |
|---|---|---|
| flex-sessions | [`claude-code`](flex/modules/claude_code/README.md) | supported |
| | [`codex`](flex/modules/codex/README.md), [`pi`](flex/modules/pi) | experimental |
| flex-code | [`flex-code`](flex/modules/code/README.md) | experimental |
| flex-wiki | [`flex-wiki`](flex/modules/wiki/README.md) | experimental |

GitHub, Reddit, Hacker News, arXiv, Goose, and more live in
[flex-labs](https://github.com/damiandelmas/flex-labs), and are installed from a copy
of it with `flex module install`.

Adding a source creates another database behind the same query interface. It does not
add another MCP search tool.

## architecture

flex has one shape and a small set of conventions. Every source compiles into the
same kind of artifact — a **database** — and an agent learns to query any of them by
reading its schema, not by learning a new API.

### databases

A flex database is one portable SQLite file for one knowledge source: Claude Code
sessions, your repositories, a folder of Markdown, or another structured corpus. Source
modules are adapters that read a source format and compile it into the shared shape.

Databases share the same conventions at every level — chunks with edges, types,
enrichments, and views. A registry at `~/.flex/registry.db` catalogs them, so names
resolve to paths and renaming is a single update. File identity comes from SOMA by
default, so a moved or renamed file keeps its UUID.

### the shape

One node type sits at the center: `_raw_chunks` — content, embedding, timestamp.
Everything else orbits it as tables keyed by `chunk_id`. A document is a grouping
edge. An enrichment is a score. A view composes them into a flat surface the agent
queries.

The table prefix is a lifecycle declaration:

```text
_raw_*      source-derived facts      owned by compile and refresh
_edges_*    relationships             derived from source facts
_types_*    classification            source or derived labels
_enrich_*   computed structure        safe to regenerate
(no prefix) views                     composed query surfaces
```

Reading a table name tells an agent what kind of data it is looking at.
`_enrich_*` is recomputable analytical structure; `_raw_*` is the compiler-owned
source record that enrichment must not overwrite.

### self-describing

A database exposes its query contract through `sqlite_master`, `PRAGMA table_info`,
and a single entry point: `@orient` returns its views, their columns, the searches,
and the saved queries in one call. Agents discover view columns instead of hardcoding
them, so a database stays queryable as modules add tables and columns. The local
registry and service configuration locate and operate databases; they do not define
their query schema.

### one engine

Every question is answered by **flexSQL** ([`flexsql/`](flexsql)): SQLite with
full-text search, vectors, and embedding in SQL. The `flex` tool passes a question to
it and hands the answer back, so an agent and a terminal get the same rows and the
same refusals. For a search by meaning, Qdrant finds the nearest rows and SQLite
scores them; the record is always the SQLite file.

A failure is told. A search that cannot be answered says why, and nothing else answers
in its place. A result comes whole, or is refused with its size.

Agents may write in the Ledger and nowhere else, until you say otherwise with
`flex settings set writable`. What is written is recorded, with who wrote it. The
`flex` tool is held to this by the system on a Mac and on Linux 6.2 or later. In a
terminal it only guards against accidents: a command typed there can do whatever you
can.

### the lifecycle

Two write paths feed one read surface:

```text
compile / refresh  ─→  _raw_*, _edges_*, _types_*  ─┐
                                                     ├─→  views  ─→  agent queries SQL
enrich             ─→  _enrich_*  ──────────────────┘
```

Compile and refresh translate the source into facts, relationships, and source
types. Enrichment reads those facts and computes structure such as graphs,
fingerprints, and communities into `_enrich_*`. Views regenerate from the tables
that exist. Source content and derived interpretation stay visibly separate.

### extensions are tables

Table-level extensions add capabilities by creating convention-prefixed tables;
removing a recomputable extension removes those tables without changing the query
transport. SOMA and graph enrichments work in this sense — ordinary SQLite tables
and columns queried as SQL, never separate MCP tools. Source modules additionally
own compilation and lifecycle configuration because they connect a database to an
external source.

### one interface, local-first

MCP is transport, not topology. The agent sees one universal query tool — `flex`
against a named database — and retrieval happens inside the database (see
[retrieval is a composition](#retrieval-is-a-composition)). The `flex` command is
for installation and operations: initialize sources, inspect databases, and diagnose
health. The durable artifact is the database itself — one local SQLite file, normally
under `~/.flex/cells/`. Copy it, back it up, or open it with anything that reads
SQLite.

Setup connects Claude Code. For any other agent on this computer, add an MCP server at
`http://localhost:7134/mcp/` with the header `Authorization: Bearer KEY`, where KEY is
what `~/.flex/tool-key` holds.

## local-first

Queries run against local SQLite files, and flex publishes none of them.

## coming from an earlier version

This version starts fresh. The older folder is renamed and left as it is, and setup
says where. Nothing in it is converted. See the [changelog](CHANGELOG.md).

## operational commands

```bash
flex setup status                            # what runs, and what can be searched so far
flex health                                  # whether everything is well, and what is not
flex settings                                # every setting; flex settings set NAME VALUE changes one
flex sync --database DATABASE                # bring one database into parity
flexsql DATABASE "@orient"                   # inspect a database's live contract
```

## work on it

```bash
git clone https://github.com/damiandelmas/flex && cd flex
python3 -m venv venv && venv/bin/pip install -e ".[test,shape]" pytest build     # the tests also use uv: docs.astral.sh/uv
python3 flexsql/fetch_binaries.py            # SQLite, its add-ons, Qdrant and the model, each checked
venv/bin/python -m pytest -m "not pipeline" tests/
cd flexsql && ../venv/bin/python -m unittest discover -s tests
```

The tests are run on Linux. Setup leaves a flex that runs from its own code alone. The parts and their fingerprints are in `flexsql/PINS.txt`.

## paper

The retrieval kernel is described in:

[flexvec: SQL Vector Retrieval with Programmatic Embedding Modulation](https://arxiv.org/abs/2603.22587)

## license

MIT · Python 3.12+ · SQLite · [getflex.dev](https://getflex.dev) ·
[GitHub](https://github.com/damiandelmas/flex) ·
[paper](https://arxiv.org/abs/2603.22587)
