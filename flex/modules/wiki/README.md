# flex wiki

One folder of Markdown as one database: docs, specs, research, a context folder or an Obsidian vault.

```bash
flex init --module flex-wiki --path /path/to/folder
```

The database takes the folder's name, or `--name`. `--no-embed` leaves vectors out, so it searches by words only.
A folder with `.obsidian` in it is read as a vault. Code files are left out, and the install says how many.

| Relation | One row is |
|---|---|
| `pages` | a page: its path from the folder, title, folder and tags |
| `sections` | a section under a heading; its `id` is what `keyword()` and `vec_ops()` return |
| `links` | a link, `[text](page.md)` or `[[page]]`, with where it leads |
| `fields` | a value from the front matter |

A link's `state` is `page`, `missing` (no such page), `file` (not a page here), `outside` (out of the folder) or `web`.
Links written as HTML are not read.

```text
@orient                   what the wiki holds
@tree folder=. depth=2    the folders and how many pages each has
@outline page=PATH        one page's sections
@links page=PATH          what links to a page, and what it links to
@missing                  links to pages that are not there
@unlinked                 pages nothing links to
```

It is the filesystem compiler (`flex/modules/fs/`) limited to Markdown, with links, views and queries of its own.
