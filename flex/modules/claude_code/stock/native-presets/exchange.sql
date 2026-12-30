-- @name: exchange
-- @description: Reads the exchange a line belongs to: from the request before it to the next request.
-- @overview: It returns the last thing the agent said before the request, since a short answer such as yes means nothing without it, then the request, from the person or signed by another agent, and what was said up to the next one, each whole up to chars characters with its full length beside it. calls=1 adds the tool calls and thinking in between; their input and output are in tool_uses. Interruptions, inserted text and reports from the session's own agents do not end an exchange; interruptions and inserted text are left out. branch_id is 0 on the path that stands. A line before the first request gives the rows from the start.
-- @database: claude_code
-- @params: session (required), line (required), calls (default: 0), chars (default: 3000)
--
-- Run: flexsql claude_code "@exchange session=<session id> line=<line>"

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
), edge AS MATERIALIZED (
  SELECT coalesce((SELECT max(line) FROM requests WHERE asked_by <> 'teammate' AND line <= CAST(:line AS INTEGER)), 0) AS first,
         coalesce((SELECT min(line) FROM requests WHERE asked_by <> 'teammate' AND line > CAST(:line AS INTEGER)), 9e15) AS next
), before AS MATERIALIZED (
  -- What the request answers: the last thing the agent said before it.
  SELECT max(t.line) AS line FROM edge CROSS JOIN transcript t
  WHERE t.session_id = :session AND t.line < edge.first AND t.type = 'assistant' AND t.content_type = 'text'
)
SELECT t.line, t.type, t.content_type, t.name, t.sender, t.branch_id, substr(t.content, 1, :chars) AS content, length(t.content) AS chars
FROM edge CROSS JOIN before CROSS JOIN transcript t
WHERE t.session_id = :session
  AND (t.line = before.line AND t.content_type = 'text'
       OR t.line >= edge.first AND t.line < edge.next AND (:calls = 1 OR t.content_type = 'text'))
  -- Only text known to be Claude Code's own is left out. A line that is not recognised stays.
  AND NOT (t.type = 'user' AND t.line NOT IN (SELECT line FROM requests) AND (
       t.content LIKE '[Request interrupted%' OR t.content LIKE '[Image: %' OR t.content LIKE '<local-command%'
       OR t.content LIKE 'This session is being continued%' OR t.content LIKE 'Base directory for this skill%'
       OR t.line IN (SELECT line FROM said WHERE isMeta = 1 AND origin IS NULL AND content LIKE '<system-reminder>%'
                       AND content NOT LIKE '%Message from%')))
ORDER BY t.line;
