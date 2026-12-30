-- @name: hook_runs
-- @description: Each hook run Claude Code recorded, with its event, command, exit code and output. outcome says how it ended.

DROP VIEW IF EXISTS hook_runs;
CREATE VIEW hook_runs AS
SELECT session_id, line, uuid, timestamp, attachment_type AS outcome,
       json_extract(record,'$.attachment.hookEvent') AS hookEvent,
       json_extract(record,'$.attachment.hookName') AS hookName,
       json_extract(record,'$.attachment.toolUseID') AS toolUseID,
       json_extract(record,'$.attachment.exitCode') AS exitCode,
       json_extract(record,'$.attachment.durationMs') AS durationMs,
       json_extract(record,'$.attachment.command') AS command,
       json_extract(record,'$.attachment.stdout') AS stdout,
       json_extract(record,'$.attachment.stderr') AS stderr,
       json_extract(record,'$.attachment.content') AS content, forkedFrom, record
FROM entries WHERE type='attachment' AND attachment_type LIKE 'hook\_%' ESCAPE '\';
