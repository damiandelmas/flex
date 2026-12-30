-- @name: recent-similar
-- @description: Ranks the messages of the last days, across all sessions, by how close their meaning is to a question.
-- @overview: The closest of the window's messages and tool calls are found with vec_ops(), at most 1,000 of them. Each row gives a preview with its full length, and in_window says how many rows the window holds; read one whole with full. Scores are comparable only within one call.
-- @database: claude_code
-- @params: question (required), days (default: 7), limit (default: 10), chars (default: 300)
--
-- Run: flexsql claude_code "@recent-similar question='An agent explains why the release was held back and what has to be fixed before it can go out' days=7"
WITH ranked AS MATERIALIZED (
  SELECT v.id, v.score
  FROM vec_ops('similar:' || :question || ' pool:1000',
               'SELECT id FROM transcript WHERE timestamp >= unixepoch(''now'', ''-'' || :days || '' days'')') AS v
  ORDER BY v.score DESC, v.id
  LIMIT :limit
)
SELECT ranked.id, m.session_id, datetime(m.timestamp, 'unixepoch', 'localtime') AS created_at, m.type, m.content_type, round(ranked.score, 4) AS score,
       (SELECT count(*) FROM transcript WHERE timestamp >= unixepoch('now', '-' || :days || ' days')) AS in_window,
       substr(replace(m.content, char(10), ' '), 1, :chars) AS content_preview,
       length(m.content) AS content_chars
FROM ranked CROSS JOIN transcript AS m ON m.id = ranked.id
ORDER BY ranked.score DESC, ranked.id;
