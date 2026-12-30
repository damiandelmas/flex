-- @name: asked
-- @description: Lists what was asked of one session, in order: what the person typed, and with everyone=1 what other agents sent it too.
-- @overview: One row per request, oldest first, with its line, time, who asked and the opening words. The person's rows include what they typed while the agent was busy, slash commands and shell lines typed with !. Interruptions, inserted text and the copies a compaction makes are left out. asked_by is person, agent (a signed message) or teammate (a report from an agent of this session; idle notices are left out). A line where the person typed something before a pasted agent message is the person's; one that only pastes an agent message without its address counts as the person's too. Older sessions do not mark who spoke, and there the test is how the line opens. In a subagent the first row is its brief. total is how many there are before limit, which keeps the newest.
-- @database: claude_code
-- @params: session (required), everyone (default: 0), limit (default: 200), chars (default: 300)
--
-- Run: flexsql claude_code "@asked session=<session id>"

WITH said AS MATERIALIZED (
  SELECT line, timestamp, origin, sender, isMeta, branch_id, content,
         trim(substr(content, 1, max(instr(content, '[from ') - 1, 0)), char(10, 13, 9, 32) || '❯') AS before_sender
  FROM transcript WHERE session_id = :session AND type = 'user'
  -- Claude Code logs some slash commands as a system line and not as a user line.
  UNION ALL
  -- A system line has no branch of its own: it takes that of the message before it.
  SELECT line, timestamp, NULL, NULL, NULL,
         coalesce((SELECT b.branch_id FROM transcript b WHERE b.session_id = :session AND b.line < e.line ORDER BY b.line DESC LIMIT 1), 0),
         json_extract(record, '$.content'), ''
  FROM entries e WHERE session_id = :session AND type = 'system' AND subtype = 'local_command'
    AND json_extract(record, '$.content') LIKE '<command-name>%'
), told AS MATERIALIZED (
  -- Claude Code marks who a line came from. Commands and shell lines a person typed carry no mark and are
  -- known by their tag. Other unmarked lines count when they do not open like inserted text.
  SELECT t.*, CASE
    WHEN t.sender IS NOT NULL AND (t.before_sender = '' OR t.before_sender LIKE '%<pasted_content%' OR t.before_sender LIKE '%<hc from=%') THEN 'agent'
    WHEN t.origin = 'human' OR t.sender IS NOT NULL THEN 'person'
    WHEN t.content LIKE 'Another Claude session sent%' OR t.content LIKE '<teammate-message%' THEN
      CASE WHEN instr(t.content, '"type":"idle_notification"') = 0 THEN 'teammate' END
    -- Put in while this agent worked: an order from the agent above, or another one's message.
    WHEN t.origin = 'coordinator' THEN 'agent'
    WHEN t.origin = 'peer' THEN CASE WHEN instr(t.content, '"type":"idle_notification"') = 0 THEN 'teammate' END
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
  SELECT *, count(*) OVER () AS total FROM requests
  WHERE :everyone = 1 OR asked_by = 'person'
  ORDER BY line DESC LIMIT :limit
)
SELECT line, datetime(timestamp, 'unixepoch', 'localtime') AS at, asked_by, sender, branch_id,
       substr(content, 1, :chars) AS asked, length(content) AS chars, total
FROM kept ORDER BY line;
