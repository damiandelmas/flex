"""What flex-wiki keeps besides the shared Markdown rows, and the relations an agent asks."""

from __future__ import annotations

PROFILE = "wiki"

WIKI_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS _wiki_pages (
    source_id TEXT PRIMARY KEY,
    title     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS _wiki_links (
    source_id TEXT NOT NULL,
    chunk_id  TEXT NOT NULL DEFAULT '',
    text      TEXT NOT NULL,
    target    TEXT NOT NULL,
    anchor    TEXT NOT NULL DEFAULT '',
    place     TEXT NOT NULL,
    PRIMARY KEY (source_id, chunk_id, target, anchor, text)
);
CREATE INDEX IF NOT EXISTS idx_wiki_links_target ON _wiki_links(target);
"""

PAGES = """CREATE VIEW pages AS
SELECT s.source_id AS path, w.title, m.folder, m.tags, m.aliases,
       (SELECT COUNT(*) FROM _edges_source e WHERE e.source_id = s.source_id) AS sections,
       st.size_bytes AS size, s.timestamp, st.source_path AS file
FROM _raw_sources s
JOIN _wiki_pages w ON w.source_id = s.source_id
JOIN _types_markdown_source m ON m.source_id = s.source_id
LEFT JOIN _filesystem_source_state st ON st.source_id = s.source_id"""

SECTIONS = """CREATE VIEW sections AS
SELECT c.id, e.source_id AS path, t.position, t.depth, t.section_title AS heading,
       t.container_id AS parent_id, c.content, c.timestamp
FROM _raw_chunks c
JOIN _edges_source e ON e.chunk_id = c.id
JOIN _types_filesystem t ON t.chunk_id = c.id"""

FIELDS = """CREATE VIEW fields AS
SELECT source_id AS path, field_key AS field,
       CASE WHEN json_type(field_value) IN ('object', 'array') THEN field_value
            ELSE json_extract(field_value, '$') END AS value,
       CASE WHEN position < 0 THEN NULL ELSE position END AS position
FROM _fields_frontmatter WHERE position > -2"""

LINKS = """CREATE VIEW links AS
SELECT from_path, section_id, kind, text, target, anchor, to_path,
       CASE WHEN to_path IS NOT NULL THEN 'page' WHEN place = 'page' THEN 'missing' ELSE place END AS state
FROM (
  SELECT l.source_id AS from_path, NULLIF(l.chunk_id, '') AS section_id, 'markdown' AS kind,
         l.text, l.target, NULLIF(l.anchor, '') AS anchor, l.place,
         CASE WHEN l.place IN ('page', 'file') THEN COALESCE(
           (SELECT source_id FROM _raw_sources WHERE source_id = l.target),
           (SELECT source_id FROM _raw_sources WHERE source_id = l.target || '.md'),
           (SELECT source_id FROM _raw_sources
             WHERE source_id = CASE l.target WHEN '' THEN '' ELSE l.target || '/' END || 'index.md'),
           (SELECT source_id FROM _raw_sources
             WHERE source_id = CASE l.target WHEN '' THEN '' ELSE l.target || '/' END || 'README.md')
         ) END AS to_path
  FROM _wiki_links l
)
UNION ALL
SELECT from_path, chunk_id, 'wikilink', NULL, to_path, NULL, to_path, 'page' FROM _edges_wikilink
UNION ALL
SELECT from_path, NULL, 'wikilink', NULL, raw_target, NULL, NULL, 'missing' FROM _edges_wikilink_unresolved"""

VIEWS = {
    "pages": (PAGES, "One row a page: its path from the folder, title, folder and tags. timestamp is when the file last changed, in Unix seconds"),
    "sections": (SECTIONS, "One row a section, in the order of the page; its id is what keyword() and vec_ops() return"),
    "links": (LINKS, "One row a link. state is page, missing (no such page), file (not a page here), outside or web"),
    "fields": (FIELDS, "Front matter, one row a value; position orders the values of a list"),
}


def has_wiki(conn) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE name = '_wiki_links'").fetchone() is not None


def is_wiki(conn) -> bool:
    row = conn.execute("SELECT value FROM _meta WHERE key = 'profile'").fetchone()
    return bool(row and row[0] == PROFILE)


def install_views(conn) -> None:
    for name, (sql, description) in VIEWS.items():
        conn.execute(f"DROP VIEW IF EXISTS {name}")
        conn.execute(sql)
        conn.execute("INSERT OR REPLACE INTO _views(name, sql, description, created_at) "
                     "VALUES (?, ?, ?, strftime('%s', 'now'))", (name, sql, description))


def write_page(conn, result) -> None:
    """Keep a page's title and ordinary links; a database that is not a wiki has nowhere for them."""
    if not has_wiki(conn):
        return
    conn.execute("INSERT INTO _wiki_pages(source_id, title) VALUES (?, ?)",
                 (result.source_id, result.page_title or result.title))
    conn.executemany(
        "INSERT OR IGNORE INTO _wiki_links(source_id, chunk_id, text, target, anchor, place) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [(result.source_id, "" if at is None else result.chunks[at].id,
          link.text, link.target, link.anchor or "", link.place) for link, at in result.links])


def delete_page(conn, source_id: str) -> None:
    if has_wiki(conn):
        conn.execute("DELETE FROM _wiki_pages WHERE source_id = ?", (source_id,))
        conn.execute("DELETE FROM _wiki_links WHERE source_id = ?", (source_id,))
