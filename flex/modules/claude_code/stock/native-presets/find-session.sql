-- @name: find-session
-- @description: Finds the sessions where a word or phrase was said, the most mentions first.
-- @overview: Every match is counted, in what people and agents said; everything=1 also counts tool calls and sections of written files. Each row has the title Claude Code wrote, the launch folder, how many rows matched, the first matching line and the best matching id. matching_sessions is how many there are before limit. Subagent runs are left out unless include_agents is 1, and the session asking is listed like any other. All the words must match, or any of them when nothing holds all; put a phrase, a file name or anything with punctuation in double quotes.
-- @database: claude_code
-- @params: query (required), limit (default: 20), everything (default: 0), include_agents (default: 0)
--
-- Run: flexsql claude_code "@find-session query='\"store views\"'"

WITH hits AS MATERIALIZED (SELECT id, score FROM keyword(:query)),
placed AS MATERIALIZED (
  SELECT t.session_id, t.line, h.id, h.score FROM hits h CROSS JOIN transcript t ON t.id = h.id
  WHERE :everything = 1 OR t.content_type = 'text'
  UNION ALL
  SELECT f.session_id, NULL, h.id, h.score FROM hits h CROSS JOIN files f ON f.id = h.id WHERE :everything = 1
), ranked AS (
  SELECT *, row_number() OVER (PARTITION BY session_id ORDER BY score DESC, id) AS n FROM placed
  WHERE :include_agents = 1 OR session_id NOT LIKE 'agent-%'
), g AS MATERIALIZED (
  SELECT session_id, count(*) AS matches, min(line) AS first_line, max(CASE WHEN n = 1 THEN id END) AS best_id,
         count(*) OVER () AS matching_sessions
  FROM ranked GROUP BY session_id ORDER BY matches DESC, session_id LIMIT :limit
)
SELECT g.session_id, g.matches, g.first_line, g.best_id, s.ended_at, s.primary_cwd,
       substr(replace(coalesce((SELECT json_extract(e.record, '$.aiTitle') FROM entries e WHERE e.session_id = g.session_id AND e.type = 'ai-title' ORDER BY e.line DESC LIMIT 1), s.title, ''), char(10), ' '), 1, 120) AS title,
       g.matching_sessions
FROM g LEFT JOIN sessions s ON s.session_id = g.session_id
ORDER BY g.matches DESC, g.session_id;
