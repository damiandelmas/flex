-- @name: context_deliveries
-- @description: The opening context delivered to a session at its start or after a compaction, its sections whole.

DROP VIEW IF EXISTS context_deliveries;
CREATE VIEW context_deliveries AS
SELECT session_id, line, uuid, timestamp,
       json_array_length(record,'$.attachment.sections') AS section_count,
       json_extract(record,'$.attachment.sections') AS sections, forkedFrom, record
FROM entries WHERE type='attachment' AND attachment_type='context_sections';
