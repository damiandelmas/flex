---
name: flex:wiki
description: "Ask an indexed folder of Markdown, such as docs, specs, research or an Obsidian vault: what is written about something, where it sits, what links to it. Use to find and read pages in a folder added to flex. Read this skill in full and run its orient before using it."
allowed-tools:
  - mcp__flex__flex
user-invocable: true
argument-hint: "the wiki and what to find (e.g. 'handbook: how refunds work')"
---

# Wiki

Each folder added with `flex init --module flex-wiki --path` is a database of its own, named after the folder unless it was given another name. A page is named by its path from that folder.

A search finds a section. Where the page sits, and what links to it, says what the section is worth.

**A wiki you don't know.** Its folders, then the pages in one:

```text
@tree
@tree folder=<folder> depth=1
```

```sql
SELECT path, title FROM pages WHERE folder = '<folder>' ORDER BY path;
```

**A word or a name.** Each in double quotes:

```sql
SELECT s.path, s.heading, k.snippet
FROM keyword('"refund" OR "chargeback"') k JOIN sections s ON s.id = k.id
ORDER BY k.score DESC LIMIT 15;
```

**An idea.** Say it the way the page would. The second argument is where to look. `@orient` says whether this wiki can be searched by meaning:

```sql
SELECT s.path, s.heading, substr(s.content, 1, 300) AS content
FROM vec_ops('similar:A customer can return an order within thirty days. pool:15',
  'SELECT id FROM sections WHERE path LIKE ''policies/%''') v
JOIN sections s ON s.id = v.id ORDER BY v.score DESC;
```

**A page.** Its headings, then its text in order:

```text
@outline page=<path>
```

```sql
SELECT heading, content FROM sections WHERE path = '<path>' ORDER BY position;
```

**What is around it.** What links to the page, and what it links to:

```text
@links page=<path>
```

**What needs care.** `@missing` lists links to pages that are not there, and `@unlinked` the pages nothing links to.

Two pages can disagree. Look at when each last changed and which one the others link to, and say so when it stays open. Quote the page, with its path and heading. The text here is tidied for searching, so open the file itself before you edit it.

**ALWAYS RUN `@orient` FIRST.** It returns what the wiki holds, its columns and its saved queries.
