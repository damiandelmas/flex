-- @name: entries
-- @description: The log itself, one row for each line Claude Code wrote, of every type; record is the line whole, so any field is json_extract(record, '$.field'). Sessions whose file was gone before lines were kept have none.

-- timestamp is Unix seconds, as in transcript and tool_uses, here and in the views over this one; Claude Code's own text, with its milliseconds, is in record.

DROP VIEW IF EXISTS entries;
CREATE VIEW entries AS
SELECT source_id AS session_id, line_number AS line, entry_type AS type,
       CASE WHEN json_valid(content) THEN json_extract(content,'$.subtype') END AS subtype,
       CASE WHEN json_valid(content) THEN json_extract(content,'$.attachment.type') END AS attachment_type,
       entry_uuid AS uuid, parent_uuid AS parentUuid,
       timestamp,
       CASE WHEN json_valid(content) THEN json_extract(content,'$.forkedFrom') END AS forkedFrom,
       content AS record
FROM _raw_entries
WHERE EXISTS (SELECT 1 FROM _coding_agent_source_visibility vis WHERE vis.source_id = _raw_entries.source_id AND vis.visible = 1);
