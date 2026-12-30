-- @name: session-similar
-- @description: Ranks the messages inside one session by how close their meaning is to a question.
-- @overview: vec_ops() scores that session's messages only, so the cost follows the size of the session. Each row gives the message id, line, type, content_type, name, score and a preview with its full length; read a row whole with full. Write the question as a description of the message you hope to find, two to five sentences. A session whose messages have no vectors yet returns no rows, which is a coverage limit, not an absence. Scores are comparable only within one call.
-- @database: claude_code
-- @params: session (required), question (required), limit (default: 10), chars (default: 300)
--
-- Run: flexsql claude_code "@session-similar session=<session id> question='An agent explains why the release was held back and what has to be fixed before it can go out'"
WITH ranked AS MATERIALIZED (
  SELECT v.id, v.score, count(*) OVER () AS candidate_count
  FROM vec_ops('similar:' || :question, 'SELECT id FROM transcript WHERE session_id = :session') AS v
  ORDER BY v.score DESC, v.id
  LIMIT :limit
)
SELECT ranked.id, t.line, t.type, t.content_type, t.name, round(ranked.score, 4) AS score, ranked.candidate_count,
       substr(replace(t.content, char(10), ' '), 1, :chars) AS content_preview,
       length(t.content) AS content_chars
FROM ranked
CROSS JOIN transcript AS t ON t.id = ranked.id
ORDER BY ranked.score DESC, t.line;
