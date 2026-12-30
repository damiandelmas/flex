-- @name: queue_operations
-- @description: What was put into and taken out of a session's prompt queue.

DROP VIEW IF EXISTS queue_operations;
CREATE VIEW queue_operations AS
SELECT session_id, line, timestamp,
       json_extract(record,'$.operation') AS operation,
       json_extract(record,'$.content') AS content, forkedFrom, record
FROM entries WHERE type='queue-operation';
