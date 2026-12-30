-- @name: delegation-tree
-- @description: Lists the subagents of one session, with their type, what each was for and which run started it.
-- @overview: A top-level session gives every agent under it, agents of agents included; an agent session gives the ones it started itself. Each row is one subagent run: its session id, agentType, description, spawnDepth and started_by, the run that launched it. known_by says where that comes from: Claude Code's own record of the agent, which covers agents started by other agents and from scripts, or for older sessions the call, which covers direct children only. calls is how many Agent calls the session itself made; more calls than direct children means some left no record.
-- @database: claude_code
-- @params: session (required)
--
-- Run: flexsql claude_code "@delegation-tree session=<session id>"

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
SELECT run.session_id, run.agentType, run.description, run.spawnDepth, run.started_by, run.known_by,
       s.started_at, s.message_count,
       (SELECT count(*) FROM tool_uses c WHERE c.session_id = :session AND c.name IN ('Agent', 'Task')) AS calls
FROM run LEFT JOIN sessions s ON s.session_id = run.session_id
ORDER BY s.start_time, run.session_id;
