-- @name: subagents
-- @description: Each subagent session with the top-level session it ran in (sessionId), which for a subagent of a subagent is the root and not its spawner; its answer is its last row in transcript, which may be a StructuredOutput or SubagentHandback call. sessionId is NULL where that was not recorded. agentType, description, toolUseId (the call that started it) and spawnDepth are from the subagent's own meta.json, NULL where it has none.
-- Each subagent session (agent-<id>) with sessionId, the top-level session it ran in, read from the sessionId Claude Code writes on every line of a subagent transcript, and its agentId. For a subagent started by another subagent, sessionId is the root session, not the spawning subagent. NULL where the cell kept no raw line for that subagent.

DROP VIEW IF EXISTS subagents;
CREATE VIEW subagents AS
SELECT s.source_id AS session_id,
       (SELECT json_extract(e.content,'$.sessionId') FROM _raw_entries e
         WHERE e.source_id = s.source_id AND json_extract(e.content,'$.sessionId') IS NOT NULL LIMIT 1) AS sessionId,
       (SELECT json_extract(e.content,'$.agentId') FROM _raw_entries e
         WHERE e.source_id = s.source_id AND json_extract(e.content,'$.agentId') IS NOT NULL LIMIT 1) AS agentId,
       json_extract(m.content,'$.agentType') AS agentType,
       json_extract(m.content,'$.description') AS description,
       json_extract(m.content,'$.toolUseId') AS toolUseId,
       json_extract(m.content,'$.spawnDepth') AS spawnDepth
FROM _raw_sources s
LEFT JOIN _raw_content m ON m.hash = (SELECT f.content_hash FROM _raw_session_files f
                                       WHERE f.name = s.source_id || '.meta.json' LIMIT 1) AND json_valid(m.content)
WHERE s.source_id >= 'agent-' AND s.source_id < 'agent.'
AND EXISTS (SELECT 1 FROM _coding_agent_source_visibility vis WHERE vis.source_id = s.source_id AND vis.visible = 1);
