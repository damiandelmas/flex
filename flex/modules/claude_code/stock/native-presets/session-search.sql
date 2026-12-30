-- @name: session-search
-- @description: Finds the messages inside one session that contain a word or phrase.
-- @overview: It searches that session's messages only with keyword(), so a common word costs what the session holds. score runs from 0 to 1 over the matches, best highest. Each row gives the message id, line, type, content_type, name and a preview with its full length; read a row whole with full. query is words to match, all of them (any of them only when nothing anywhere holds all), with a phrase in double quotes; AND, OR, NOT, NEAR and * work as in FTS5, and other punctuation only separates words. A hit on a tool call matched its header; its input and output are read in tool_uses.
-- @database: claude_code
-- @params: session (required), query (required), limit (default: 20), chars (default: 300)
--
-- Run: flexsql claude_code "@session-search session=<session id> query='\"sqlite-vec\"'"
WITH scope AS MATERIALIZED (
  SELECT id, line FROM transcript WHERE session_id = :session
), ranked AS MATERIALIZED (
  SELECT k.id, scope.line, k.score, count(*) OVER () AS matching_rows
  FROM keyword(:query, 'SELECT id FROM transcript WHERE session_id = :session') AS k
  JOIN scope ON scope.id = k.id
  ORDER BY k.score DESC, scope.line, k.id
  LIMIT :limit
)
SELECT ranked.id, ranked.line, t.type, t.content_type, t.name, ranked.score,
       substr(replace(t.content, char(10), ' '), 1, :chars) AS content_preview,
       length(t.content) AS content_chars,
       ranked.matching_rows
FROM ranked
CROSS JOIN transcript AS t ON t.id = ranked.id
ORDER BY ranked.score DESC, ranked.line, ranked.id;
