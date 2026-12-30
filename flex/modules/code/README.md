# Flex Code

This module installs one public code product: `flex-code`.

`flex-code` is the single SQL-native entry point for repositories intentionally
known to Flex. Its bounded selection is the union of:

```text
--path /path/to/repo                       a repository you name
<declarations>/**/.context/about/repo.json  the repositories you declare
```

A `repo.json` is a list of folders, each with a Git repository in it: `["/home/me/shop", "/home/me/site"]`.

It does not recursively index every Git repository on the machine. Files that
Git ignores are left out, unless Git tracks them. Duplicate
roots are indexed once while every declaration remains queryable in
`code_repository_declarations`.

## How it is made

```text
tree-sitter    finds definitions, calls and imports        flex/compile/code.py
SCIP           says which definition each call means       scip.py
SQLite         holds both                                 files.py, unified.py
```

tree-sitter reads Python, JavaScript, TypeScript, Go, Rust, Java, C, C++, C#, Ruby, PHP, Swift, Kotlin and Scala, each
through the query its grammar comes with.

[SCIP](https://github.com/scip-code/scip) is the format code indexers write, each built on its language's own type
checker. The first install puts `scip-python` and `scip-typescript` in `~/.flex/scip`, which needs Node.js. They run
nothing of the repository, and flex writes nothing into it. For another language, run its indexer yourself: flex reads
`index.scip` in the repository's root, for the files that have not changed since.

A relation's `method` says how a call is known:

```text
scip    linked to its definition
open    the indexer read the file and could not tell; a definition here has that name
name    no indexer read the file; a definition here has that name
```

A call to something outside the repository is left out where SCIP says so.

Where some files have no links, `@orient`, `@callers`, `@callees` and `@impact` open with a line that says so and why.
Those answers can be short.

```sql
SELECT * FROM code_objects;
SELECT * FROM code_relations;
SELECT * FROM code_capability;
SELECT * FROM code_repositories;
SELECT * FROM code_repository_declarations;
```

Start with `@orient`; it reports declaration coverage, admitted roots, exact
capabilities, shape, provenance, presets, and limits.

## Install

```bash
flex init --module flex-code --path /path/to/repo
```

Run it again with another path to add a repository; what is already there stays.
A repository is named after its folder, and a second one of the same name gets
`-2`. Markdown is not read, and the install says how many files it skipped.

To keep many repositories in a list instead, name the folder that holds your
`repo.json` files with `--declarations`, or in `FLEX_CODE_DECLARATIONS`. The two
work together in one database.

Each repository is written in one transaction of its own, so one that fails keeps
what it had, and the others go on. The first install links every call before it
ends, which can take minutes for a large repository.

## Refresh

The database watches the repositories and the folder of declarations. An edit is
read within seconds, or once an indexer that is at work has ended. An indexer reads a whole repository each time, so it is asked
again at most every ten minutes, or ten times as long as it takes. Until then the
links it gave stay with the names they join, and a new call is `open`.
`@orient` says when each repository was last linked.

## Navigation presets

```text
@map repo=REPO_ID
@skeleton file=PATH repo=REPO_ID
@callers symbol=NAME repo=REPO_ID [file=PATH|def_id=ID]
@callees symbol=NAME repo=REPO_ID [file=PATH|def_id=ID]
@impact symbol=NAME repo=REPO_ID [depth=8|def_id=ID]
@blast paths='["src/app.py"]' repo=REPO_ID [depth=2]
@graph repo=REPO_ID
@subtree root=ID_OR_FILE
```

`@map` returns bounded directory clusters, local hubs, and hotspots. `@skeleton`
returns signatures and exact source coordinates without bodies. Call navigation
keeps unresolved and ambiguous targets explicit instead of multiplying a common
name across the full corpus. `@blast` accepts a JSON array of changed paths.
`@graph` returns bounded exact nodes and edges for a renderer.

## Evidence boundary

- Exact source bodies outrank the structural graph.
- A link is what the type checker says, not proof of runtime dispatch.
- HTTP, service bindings, KV, events, reflection, configuration, and cross-language
  wiring require source/configuration or observed-runtime evidence.
