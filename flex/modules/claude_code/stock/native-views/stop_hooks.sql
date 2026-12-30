-- @name: stop_hooks
-- @description: The stop hooks that ran at the end of each turn, their errors, and whether they kept the session going.

DROP VIEW IF EXISTS stop_hooks;
CREATE VIEW stop_hooks AS
SELECT session_id, line, uuid, timestamp,
       json_extract(record,'$.hookCount') AS hookCount,
       json_extract(record,'$.hookInfos') AS hookInfos,
       json_extract(record,'$.hookErrors') AS hookErrors,
       json_extract(record,'$.failedHookErrorIndexes') AS failedHookErrorIndexes,
       json_extract(record,'$.preventedContinuation') AS preventedContinuation,
       json_extract(record,'$.stopReason') AS stopReason,
       json_extract(record,'$.hasOutput') AS hasOutput,
       json_extract(record,'$.toolUseID') AS toolUseID, forkedFrom, record
FROM entries WHERE type='system' AND subtype='stop_hook_summary';
