# Markdown and Obsidian

`flex compile` makes a database of a folder of Markdown files, once. If the folder holds `.obsidian/`, the database's type is `obsidian`; otherwise it is `markdown`.

```bash
flex compile /path/to/notes --name my_notes
flex search --database my_notes "@orient"
```

To follow a folder as it changes, with code and text beside the Markdown, use `flex init --module filesystem --path /path/to/folder`, with `--obsidian` for a vault. That database has views of its own; its `@orient` lists them.

## What Gets Indexed

- Every `.md` file becomes one source.
- Heading sections become searchable chunks.
- Frontmatter tags and inline `#tags` become source metadata.
- Frontmatter aliases are stored for lookup and wikilink resolution.
- Obsidian wikilinks become resolved link edges when targets exist.
- Unresolved wikilinks become ghost-note rows.
- Dataview inline fields such as `status:: active` become queryable rows.
- Heading hierarchy is stored in `_edges_tree`.

Source files are never modified. Template syntax, tags, and wikilink display
forms are cleaned only for embedding input.

## Query Surface

Primary views:

- `notes`: one row per file with folder, tags, aliases, link counts, and graph columns.
- `sections`: one row per chunk with content, heading metadata, offsets, folder, and tags.
- `chunks` and `sources`: generic Flex views generated from the database schema.

Useful presets:

- `@hubs`: structurally important notes.
- `@orphans`: notes with no incoming or outgoing wikilinks.
- `@ghost-notes`: unresolved wikilink targets.
- `@communities`: note groups from graph enrichment when available.
- `@orient`: the views, presets, counts and sample sections.

Example:

```sql
SELECT v.score, s.note_title, s.section_title, s.content
FROM vec_ops('similar:project planning pool:10',
             'SELECT id FROM sections WHERE tags LIKE ''%project%''') v
JOIN sections s ON v.id = s.id
ORDER BY v.score DESC
LIMIT 10;
```
