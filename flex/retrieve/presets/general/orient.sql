-- @name: orient
-- @description: Cell orientation: shape, schema, every hub and community (hub_limit=N / community_limit=N return the top N), and a random sample of 3 chunks.
-- @params: hub_limit (default: -1), community_limit (default: -1)
-- @multi: true

-- @query: now
SELECT datetime('now', 'localtime') as now,
       'UTC' || printf('%+d', cast((julianday('now','localtime') - julianday('now')) * 24 as integer)) as timezone;

-- @query: about
SELECT value as description FROM _meta WHERE key = 'description';

-- @query: shape
SELECT 'chunks' as what, COUNT(*) as n FROM _raw_chunks
UNION ALL
SELECT 'sources', COUNT(*) FROM _raw_sources;

-- @query: query_surface
-- Everything composable: views (primary), retrieval operations, edge tables for explicit JOIN.
-- Retrieval rows are derived from what this connection registered: the Flex
-- engine (no sqlite-vec loaded) offers vec_ops/keyword; a connection with sqlite-vec and sqlite-ai loaded offers llm_embed_generate and vec_distance_*.
SELECT 'view' as kind, m.name as name, GROUP_CONCAT(p.name, ', ') as columns, '' as note
FROM sqlite_master m, pragma_table_info(m.name) p
WHERE m.type = 'view'
GROUP BY m.name
UNION ALL
SELECT 'table_function', 'vec_ops(''_raw_chunks'', ...)', 'id, score', 'Semantic retrieval — use after FROM/JOIN'
WHERE NOT EXISTS (SELECT 1 FROM pragma_function_list WHERE name = 'vec_distance_cosine')
UNION ALL
SELECT 'table_function', 'keyword(''term'', ''pre_filter_sql'')', 'id, rank, snippet', 'FTS5 keyword search — use after FROM/JOIN. Optional 2nd arg scopes BM25 ranking (SELECT id FROM ...)'
WHERE NOT EXISTS (SELECT 1 FROM pragma_function_list WHERE name = 'vec_distance_cosine')
UNION ALL
SELECT 'function', 'llm_embed_generate',
       'text -> float32[' || COALESCE((SELECT length(embedding) / 4 FROM _raw_chunks WHERE embedding IS NOT NULL LIMIT 1), '?') || ']',
       'Embed a question in SQL: vec_slice(llm_embed_generate(''search_query: '' || :q), 0, '
       || COALESCE((SELECT value FROM _meta WHERE key = 'vec:serve_dim'),
                   (SELECT length(embedding) / 4 FROM _raw_chunks WHERE embedding IS NOT NULL LIMIT 1), '?')
       || '). Compute once in a MATERIALIZED CTE.'
WHERE EXISTS (SELECT 1 FROM pragma_function_list WHERE name = 'llm_embed_generate')
UNION ALL
SELECT 'function', 'vec_distance_cosine / vec_distance_l2', 'distance',
       'Exact semantic scoring over _raw_chunks.embedding ('
       || COALESCE((SELECT length(embedding) / 4 FROM _raw_chunks WHERE embedding IS NOT NULL LIMIT 1), '?')
       || ' float32; this cell serves at '
       || COALESCE((SELECT value FROM _meta WHERE key = 'vec:serve_dim'),
                   (SELECT length(embedding) / 4 FROM _raw_chunks WHERE embedding IS NOT NULL LIMIT 1), '?')
       || ' with vec_slice). score = 1 - vec_distance_cosine(...).'
WHERE EXISTS (SELECT 1 FROM pragma_function_list WHERE name = 'vec_distance_cosine')
UNION ALL
SELECT 'table_function', 'chunks_fts', 'rowid, content', 'FTS5 index over _raw_chunks (rowid = _raw_chunks.rowid). chunks_fts MATCH ''term'' or ''"exact phrase"''; bm25(chunks_fts) ascending is best.'
ORDER BY kind, name;

-- @query: hubs
SELECT g.source_id, src.title as label,
    g.centrality as centrality, g.community_id
FROM _enrich_source_graph g
JOIN _raw_sources src ON g.source_id = src.source_id
WHERE g.is_hub = 1
ORDER BY g.centrality DESC LIMIT :hub_limit;

-- @query: communities
SELECT g.community_id, COUNT(*) as sources
FROM _enrich_source_graph g
GROUP BY g.community_id ORDER BY sources DESC LIMIT :community_limit;

-- @query: retrieval
SELECT key, value FROM _meta WHERE key LIKE 'retrieval:%' ORDER BY key;

-- @query: presets
SELECT name, description, params FROM _presets ORDER BY name;

-- @query: sample
SELECT substr(content, 1, 150) as preview FROM _raw_chunks
WHERE length(content) > 100 ORDER BY RANDOM() LIMIT 3;
