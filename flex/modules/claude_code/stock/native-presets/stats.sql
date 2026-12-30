-- @name: stats
-- @description: Returns the exact number of visible searchable rows and sessions in the database.
-- @overview: Two rows, searchable_rows (messages, tool calls and sections of written files) and sessions, counted over every visible session. It reads the whole database on each call, so it takes tens of seconds; run it on purpose when an exact figure is needed, not to orient. health gives approximate totals faster.
-- @database: claude_code
-- @unlisted: about keeping the database, not about sessions
-- @params: 
-- @multi: true
--
-- Run: flexsql claude_code "@stats"

-- Raw reads kept: no view gives these totals. transcript and files leave some rows out, and
-- sessions leaves out warmup sessions.

-- @query: shape
SELECT 'searchable_rows' as what, COUNT(*) as n
FROM _raw_chunks c
JOIN _edges_source es ON es.chunk_id = c.id
JOIN _coding_agent_source_visibility vis
  ON vis.source_id = es.source_id AND vis.visible = 1
UNION ALL
SELECT 'sessions', COUNT(*)
FROM _raw_sources src
JOIN _coding_agent_source_visibility vis
  ON vis.source_id = src.source_id AND vis.visible = 1;

