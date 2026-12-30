-- @name: queued_commands
-- @description: Each prompt or command queued into a session, and where it came from.

DROP VIEW IF EXISTS queued_commands;
CREATE VIEW queued_commands AS
SELECT session_id, line, uuid,
       timestamp,
       json_extract(record,'$.attachment.prompt') AS prompt, -- what was queued; a prompt with pictures is a JSON list
       json_extract(record,'$.attachment.commandMode') AS commandMode,
       json_extract(record,'$.attachment.origin') AS origin, -- JSON, as Claude Code writes it: json_extract(origin, '$.kind')
       json_extract(record,'$.attachment.delivery_id') AS delivery_id, forkedFrom, record
FROM entries WHERE type='attachment' AND attachment_type='queued_command';
