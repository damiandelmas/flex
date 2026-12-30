-- @name: story
-- @description: Gives one session in outline: what it is, what was asked of it in order, how it ended, which files it changed and which agents it started.
-- @overview: Five result blocks for one session id. meta has the title Claude Code wrote, which names how the session began. asked is every request from the person, opening words only; read one in full with exchange. ended is the last three things the agent said. files lists files changed with Write and Edit, inside scripts too, most recent first; changes made by shell commands are not in it. agents counts subagents by type, and calls is how many Agent calls the session made: more calls than runs means some left no record. Nothing is cut without a total beside it.
-- @database: claude_code
-- @params: session (required), limit (default: 200), chars (default: 200)
-- @multi: true
--
-- Run: flexsql claude_code "@story session=<session id>"

-- @query: meta
SELECT s.session_id, coalesce((SELECT json_extract(e.record, '$.aiTitle') FROM entries e WHERE e.session_id = :session AND e.type = 'ai-title' ORDER BY e.line DESC LIMIT 1), s.title) AS title,
       s.primary_cwd, s.started_at, s.ended_at, s.message_count
FROM sessions s WHERE s.session_id = :session;

-- @query: asked
WITH said AS MATERIALIZED (
  SELECT line, timestamp, origin, sender, isMeta, branch_id, content,
         trim(substr(content, 1, max(instr(content, '[from ') - 1, 0)), char(10, 13, 9, 32) || '❯') AS before_sender
  FROM transcript WHERE session_id = :session AND type = 'user'
), told AS MATERIALIZED (
  -- Claude Code marks who a line came from. Commands and shell lines a person typed carry no mark and are
  -- known by their tag. Other unmarked lines count when they do not open like inserted text.
  SELECT t.*, CASE
    WHEN t.sender IS NOT NULL AND (t.before_sender = '' OR t.before_sender LIKE '%<pasted_content%' OR t.before_sender LIKE '%<hc from=%') THEN 'agent'
    WHEN t.origin = 'human' OR t.sender IS NOT NULL THEN 'person'
    WHEN t.content LIKE 'Another Claude session sent%' OR t.content LIKE '<teammate-message%' THEN
      CASE WHEN instr(t.content, '"type":"idle_notification"') = 0 THEN 'teammate' END
    WHEN t.origin IS NOT NULL OR t.isMeta = 1 THEN NULL
    WHEN t.content LIKE '<command-name>%' OR t.content LIKE '<command-message>%' OR t.content LIKE '<bash-input>%' THEN 'person'
    WHEN t.content NOT LIKE '<%' AND t.content NOT LIKE '[Request interrupted%' AND t.content NOT LIKE '[Image: %'
       AND t.content NOT LIKE 'This session is being continued%' AND t.content NOT LIKE 'Base directory for this skill%'
       AND t.content NOT LIKE 'The % plugin sent a message:%' AND t.content NOT LIKE 'Stop hook feedback%' THEN 'person'
  END AS asked_by FROM said t
), requests AS MATERIALIZED (
  -- A compaction copies earlier lines forward, unmarked; the first is the original.
  SELECT t.* FROM told t
  WHERE t.asked_by IS NOT NULL
    AND NOT (t.origin IS NULL AND EXISTS (SELECT 1 FROM said e WHERE e.line < t.line AND e.content = t.content
                                            AND (e.origin = 'human' OR e.timestamp = t.timestamp)))
), kept AS (
  SELECT *, count(*) OVER () AS total FROM requests WHERE asked_by = 'person' ORDER BY line DESC LIMIT :limit
)
SELECT line, datetime(timestamp, 'unixepoch', 'localtime') AS at, substr(replace(content, char(10), ' '), 1, :chars) AS asked, total
FROM kept ORDER BY line;

-- @query: ended
SELECT * FROM (SELECT line, content FROM transcript
  WHERE session_id = :session AND type = 'assistant' AND content_type = 'text' ORDER BY line DESC LIMIT 3) ORDER BY line;

-- @query: files
WITH c AS MATERIALIZED (SELECT name, file_path, line, is_error FROM tool_uses WHERE session_id = :session)
SELECT file_path, count(*) AS changes, max(line) AS last_line, count(*) OVER () AS total_files
FROM c WHERE name IN ('Write', 'Edit', 'MultiEdit', 'NotebookEdit') AND is_error IS NOT 1 AND file_path IS NOT NULL
GROUP BY file_path ORDER BY last_line DESC LIMIT :limit;

-- @query: agents
WITH agents AS MATERIALIZED (
  -- Claude Code's own record of each agent, kept beside the session that began the whole run.
  SELECT substr(f.name, 1, length(f.name) - 10) AS session_id,
         json_extract(f.content, '$.agentType') AS agentType, json_extract(f.content, '$.description') AS description,
         coalesce('agent-' || json_extract(f.content, '$.parentAgentId'), :session) AS started_by,
         json_extract(f.content, '$.spawnDepth') AS spawnDepth, 'its own record' AS known_by
  FROM session_files f
  WHERE f.session_id = coalesce((SELECT o.session_id FROM session_files o WHERE o.name = :session || '.meta.json' LIMIT 1), :session)
    AND f.name LIKE 'agent-%.meta.json' AND json_valid(f.content)
    AND (:session NOT LIKE 'agent-%' OR 'agent-' || json_extract(f.content, '$.parentAgentId') = :session)
), linked AS MATERIALIZED (
  -- Older sessions have no such record; there the link was made from the call. Raw read: no view holds it.
  SELECT d.child_session_id AS session_id, max(d.agent_type) AS agentType, NULL AS description,
         :session AS started_by, 1 AS spawnDepth, 'the call' AS known_by
  FROM tool_uses u CROSS JOIN _edges_delegations d ON d.chunk_id = u.id
  WHERE u.session_id = :session AND u.name IN ('Agent', 'Task') AND d.child_session_id IS NOT NULL
    AND d.child_session_id NOT IN (SELECT session_id FROM agents)
  GROUP BY d.child_session_id
), run AS (SELECT * FROM agents UNION ALL SELECT * FROM linked)
SELECT agentType, spawnDepth, count(*) AS runs,
       (SELECT count(*) FROM tool_uses c WHERE c.session_id = :session AND c.name IN ('Agent', 'Task')) AS calls
FROM run GROUP BY 1, 2 ORDER BY runs DESC;
