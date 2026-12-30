---
name: flex:code
description: "Ask an indexed repository about its code: where something is defined, what calls it, what breaks if it changes, how a repository is laid out. Use before changing a function, or to find your way in unfamiliar code. Read this skill in full and run its orient before using it."
allowed-tools:
  - mcp__flex__flex
user-invocable: true
argument-hint: "a function, a file or a repository (e.g. 'what calls create_embedder')"
---

# Code

Search `flex-code`. It holds every repository added with `flex init --module flex-code --path`, so name the one you mean with `repo=`. `@orient` says what is there, and this gives the names:

```sql
SELECT repo_id, root_path FROM code_repositories;
```

**A repository you don't know.** Its folders, and what the rest leans on:

```text
@map repo=<repo>
```

**A file.** Its signatures and lines, without the bodies:

```text
@skeleton repo=<repo> file=<path in the repository>
```

**A name.** Where it is defined, with its text:

```sql
SELECT repo_id, source_path, start_line, content FROM code_objects WHERE name = '<name>';
```

**Before you change it.** What calls it, then everything that reaches it through others:

```text
@callers repo=<repo> symbol=<name>
@impact repo=<repo> symbol=<name>
```

For files you have already changed, `@blast repo=<repo> paths='["src/app.py"]'`.

**Words in the code.** Each in double quotes. There is no search by meaning here, so try the words the code would use:

```sql
SELECT o.repo_id, o.source_path, o.name, o.start_line, k.snippet
FROM keyword('"retry" OR "backoff"') k JOIN code_objects o ON o.object_id = k.id
ORDER BY k.score DESC LIMIT 15;
```

## How far to trust it

Calls are linked by each language's own type checker, not by running the code. `lines` says where each stands. A `unique` one is linked to its definition. An `ambiguous` one only shares the name: open its lines before you count it. When an answer opens with "calls in … are not fully linked", callers are missing from it: search the words too, and tell the person. No callers does not mean unused: routes, events, configuration and calls made by name at run time are not seen. Search the words too before you say nothing uses something, and open the file before you change it.

Calls are linked in Python, JavaScript and TypeScript. In Go, Rust, Java, C, C++, C#, Ruby, PHP, Swift, Kotlin and Scala they are usually known by name only, so all of them are `ambiguous`. Files Git ignores are not here.

**ALWAYS RUN `@orient` FIRST.** It returns what the database holds, its columns and its saved queries.
