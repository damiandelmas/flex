-- @name: local_commands
-- @description: The slash commands Claude Code logs as system lines, often in two rows, the command and what it printed, while /compact, /model and skills are user lines of transcript that begin <command-name>.

DROP VIEW IF EXISTS local_commands;
CREATE VIEW local_commands AS
SELECT session_id, line, uuid, timestamp,
       json_extract(record,'$.commandRun') AS commandRun,
       json_extract(record,'$.content') AS content, forkedFrom, record
FROM entries WHERE type='system' AND subtype='local_command';
