-- @name: compactions
-- @description: Each compaction of a session, with what triggered it, the tokens before and after, and how long it took.

DROP VIEW IF EXISTS compactions;
CREATE VIEW compactions AS
SELECT session_id, line, uuid, timestamp,
       json_extract(record,'$.compactMetadata.trigger') AS trigger,
       json_extract(record,'$.compactMetadata.preTokens') AS preTokens,
       json_extract(record,'$.compactMetadata.postTokens') AS postTokens,
       json_extract(record,'$.compactMetadata.cumulativeDroppedTokens') AS cumulativeDroppedTokens,
       json_extract(record,'$.compactMetadata.durationMs') AS durationMs,
       json_extract(record,'$.content') AS content, forkedFrom, record
FROM entries WHERE type='system' AND subtype='compact_boundary';
