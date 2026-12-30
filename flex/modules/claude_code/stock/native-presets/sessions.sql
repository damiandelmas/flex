-- @name: sessions
-- @description: Lists recent top-level sessions, newest first, to find the one a question is about.
-- @overview: One row per session with its id, project, launch directory, title, message count and recorded start and end, ordered by its last recorded event. folder, days and project narrow it: folder keeps sessions launched there or below, and project is empty on most recent sessions; subagent runs are left out unless asked for. Sessions of fewer than min_messages messages, mostly automated runs, are left out; min_messages=0 lists them too. Hidden sessions are never listed. matching_sessions is the number that matched before limit applied. Take the id from here to story, message-index, session-search or session-similar.
-- @database: claude_code
-- @params: folder (default: NULL), project (default: NULL), days (default: NULL), limit (default: 20), include_agents (default: 0), min_messages (default: 5)
--
-- Run: flexsql claude_code "@sessions days=7 limit=20"
SELECT s.session_id, s.project, s.primary_cwd, s.message_count,
       s.started_at, s.ended_at,
       substr(replace(coalesce(s.title, ''), char(10), ' '), 1, 160) AS title_preview,
       length(s.title) AS title_chars,
       count(*) OVER () AS matching_sessions
FROM sessions AS s
WHERE (:folder IS NULL OR s.primary_cwd = :folder OR substr(s.primary_cwd, 1, length(:folder) + 1) = :folder || '/')
  AND (:project IS NULL OR s.project = :project)
  AND (:days IS NULL OR s.end_time >= unixepoch('now', '-' || :days || ' days'))
  AND s.message_count >= :min_messages
  AND (:include_agents = 1 OR s.session_id NOT LIKE 'agent-%')
ORDER BY s.end_time IS NULL, s.end_time DESC, s.session_id
LIMIT :limit;
