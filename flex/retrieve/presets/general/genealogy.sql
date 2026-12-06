-- @name: genealogy
-- @description: Trace a concept's lineage: timeline, hubs, excerpts. Every hub and every matching chunk by default; hub_limit=N and excerpt_limit=N (newest first) return the top N, excerpt_chars=N shows the first N characters of each chunk (0 = whole chunk).
-- @params: concept (required), hub_limit (default: -1), excerpt_limit (default: -1), excerpt_chars (default: 0)
-- @multi: true

-- @query: timeline
-- file_date is doc-cell shaped and is empty on coding-agent cells, where it would
-- make this ordering a no-op. Fall back to the source's earliest chunk timestamp,
-- which every cell type has.
SELECT src.source_id, src.file_date, src.title
FROM _raw_chunks c
JOIN _edges_source e ON c.id = e.chunk_id
JOIN _raw_sources src ON e.source_id = src.source_id
WHERE c.content LIKE '%' || :concept || '%'
GROUP BY src.source_id, src.file_date, src.title
ORDER BY COALESCE(NULLIF(src.file_date, ''), datetime(MIN(c.timestamp), 'unixepoch'));

-- @query: hub_sources
SELECT DISTINCT src.source_id, src.title,
    g.centrality as centrality
FROM _raw_chunks c
JOIN _edges_source e ON c.id = e.chunk_id
JOIN _raw_sources src ON e.source_id = src.source_id
JOIN _enrich_source_graph g ON src.source_id = g.source_id
WHERE c.content LIKE '%' || :concept || '%'
  AND (g.is_hub = 1 OR g.is_bridge = 1)
ORDER BY g.centrality DESC LIMIT :hub_limit;

-- @query: excerpts
-- excerpt is the whole chunk unless excerpt_chars is set; chunk_id and chars say
-- which chunk it is and how long it is, so a cut excerpt is never mistaken for it.
SELECT CASE WHEN :excerpt_chars > 0 THEN substr(c.content, 1, :excerpt_chars)
            ELSE c.content END as excerpt,
       c.id as chunk_id, length(c.content) as chars, e.source_id
FROM _raw_chunks c
JOIN _edges_source e ON c.id = e.chunk_id
WHERE c.content LIKE '%' || :concept || '%'
ORDER BY c.timestamp DESC
LIMIT :excerpt_limit;
