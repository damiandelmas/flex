-- @name: bridges
-- @description: Cross-community connector sessions, ranked by centrality. Every bridge by default; limit=N returns the top N.
-- @params: limit (default: -1)

SELECT
    g.source_id as session,
    s.title,
    g.community_id,
    g.centrality as centrality
FROM _enrich_source_graph g
JOIN _raw_sources s ON g.source_id = s.source_id
WHERE g.is_bridge = 1
ORDER BY g.centrality DESC
LIMIT :limit;
