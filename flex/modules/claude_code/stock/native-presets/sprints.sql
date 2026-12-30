-- @name: sprints
-- @description: Groups top-level sessions into work sprints, a new sprint starting after a gap of gap_hours with no session started.
-- @overview: One row per sprint, newest first: how many sessions it holds, its first and last session start as epoch seconds and local time, its length in hours and its sessions' message count. Sessions of fewer than five messages and hidden sessions are left out. Drill into a sprint with start_time BETWEEN first_start_time AND last_start_time on sessions.
-- @database: claude_code
-- @params: limit (default: 20), gap_hours (default: 6)
--
-- Run: flexsql claude_code "@sprints gap_hours=6 limit=20"
-- Sessions counted: a recorded start time, at least 5 messages, not a subagent run.
WITH s AS MATERIALIZED (
  SELECT session_id, start_time, message_count
  FROM sessions
  WHERE start_time IS NOT NULL
    AND message_count >= 5
    AND session_id NOT LIKE 'agent-%'
), marked AS (
  SELECT session_id, start_time, message_count,
         CASE WHEN start_time - LAG(start_time) OVER (ORDER BY start_time) > coalesce(:gap_hours, 6) * 3600
              THEN 1 ELSE 0 END AS new_sprint
  FROM s
), numbered AS (
  SELECT session_id, start_time, message_count,
         SUM(new_sprint) OVER (ORDER BY start_time) AS sprint_id
  FROM marked
)
SELECT sprint_id,
       COUNT(*) AS sessions,
       MIN(start_time) AS first_start_time,
       MAX(start_time) AS last_start_time,
       datetime(MIN(start_time), 'unixepoch', 'localtime') AS first_started_at,
       datetime(MAX(start_time), 'unixepoch', 'localtime') AS last_started_at,
       ROUND((MAX(start_time) - MIN(start_time)) / 3600.0, 1) AS duration_hours,
       SUM(message_count) AS message_count
FROM numbered
GROUP BY sprint_id
ORDER BY sprint_id DESC
LIMIT coalesce(:limit, 20);
