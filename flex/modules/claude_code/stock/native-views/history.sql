-- @name: history
-- @description: Every prompt typed into Claude Code, in the order typed, from its history.jsonl: display is the text as typed, pastedContents what was pasted with it, project the folder. It covers sessions whose own file is gone. path tells one Claude account from another. timestamp is Unix seconds.

DROP VIEW IF EXISTS history;
CREATE VIEW history AS
SELECT path, line_number AS line, session_id AS sessionId, timestamp,
       CASE WHEN json_valid(content) THEN json_extract(content,'$.project') END AS project,
       CASE WHEN json_valid(content) THEN json_extract(content,'$.display') END AS display,
       CASE WHEN json_valid(content) THEN json_extract(content,'$.pastedContents') END AS pastedContents,
       content AS record
FROM _raw_history
-- A prompt whose session is not in the database is kept: its file is gone or was never read.
WHERE NOT EXISTS (SELECT 1 FROM _coding_agent_source_visibility vis WHERE vis.source_id = _raw_history.session_id AND vis.visible = 0);
