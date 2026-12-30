-- @name: digest
-- @description: Summarises the last days of recorded work: how many sessions were active, in which folders, which tools ran most, which files were touched most, and which kinds of subagent were started.
-- @overview: Five result blocks over the last days days (default 7), counted from now. session_count is the sessions with a recorded message in the window, subagent runs included. active_folders counts sessions started in the window by the folder they were launched in. top_tools counts tool calls by tool. hot_files gives each file's tool calls and the number of sessions that touched it. delegations counts subagents started, by type. The window's messages are read once into a temporary table and the three message blocks are counted from it.
-- @database: claude_code
-- @params: days (default: 7)
-- @multi: true
--
-- Run: flexsql claude_code "@digest days=7"

-- @query: session_count
CREATE TEMP TABLE _digest_window AS
SELECT session_id, NULL AS name, NULL AS file_path
FROM transcript
WHERE timestamp > unixepoch('now', '-' || :days || ' days') AND content_type <> 'tool_use'
UNION ALL
SELECT session_id, name, file_path
FROM tool_uses
WHERE timestamp > unixepoch('now', '-' || :days || ' days');
SELECT COUNT(DISTINCT session_id) AS sessions FROM _digest_window;

-- @query: active_folders
SELECT src.primary_cwd AS folder, COUNT(*) AS sessions
FROM sessions AS src
WHERE src.start_time > unixepoch('now', '-' || :days || ' days')
GROUP BY src.primary_cwd
ORDER BY sessions DESC LIMIT 10;

-- @query: top_tools
SELECT name, COUNT(*) AS ops
FROM _digest_window
WHERE name IS NOT NULL
GROUP BY name
ORDER BY ops DESC LIMIT 10;

-- @query: hot_files
SELECT file_path, COUNT(*) AS touches, COUNT(DISTINCT session_id) AS sessions
FROM _digest_window
WHERE file_path IS NOT NULL
GROUP BY file_path
ORDER BY touches DESC LIMIT 15;

-- @query: delegations
-- Subagent sessions started in the window, by the type in Claude Code's own record of each.
WITH a AS MATERIALIZED (
  SELECT session_id FROM sessions
  WHERE start_time > unixepoch('now', '-' || :days || ' days') AND session_id LIKE 'agent-%'
)
SELECT coalesce((SELECT json_extract(f.content, '$.agentType') FROM session_files f WHERE f.name = a.session_id || '.meta.json' LIMIT 1), 'not recorded') AS agentType,
       count(*) AS started
FROM a GROUP BY 1 ORDER BY started DESC;
