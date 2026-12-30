-- @name: transcript
-- @description: A session in order, one row for each message, thinking block and tool call, in Claude Code's own fields. A field is NULL where Claude Code did not write it. What a compaction or a branch wrote again is left out: a branched session begins where it left its parent.
-- What a person or another agent said while the agent was working is a user line of its own here, at the place it reached the agent.-- branch_id is 0 on the path that stands. After a rewind, the replaced prompt and all that followed it carry another number; add branch_id = 0 to read only what stands. A session whose lines were never kept has the numbers an older loader gave it.
-- content of a tool_use is its short header; the call whole is in tool_uses under the same id.
-- line is the line of the session file. It reads today's tables; a store that keeps every line redefines it and readers carry over.
-- The hidden-session test names t.chunk_id, not r.id (they are equal), so SQLite tests type first:
-- on r.id it ran for every row of a time range, whatever its type.

-- A comment beside a column is its documentation: SQLite keeps it with the view, and orient reads it from there.

DROP VIEW IF EXISTS transcript;
CREATE VIEW transcript AS
SELECT r.id AS id, -- the same id names the call in tool_uses
       s.source_id AS session_id, -- a subagent's session begins agent-
       s.position AS line, -- the line of the session's file; order by it
       t.entry_uuid AS uuid, -- the line's own id; a line from July 2026 can stand in several sessions
       t.parent_uuid AS parentUuid, -- the line it follows, often a tool result, which only entries has: go back by line
       t.is_sidechain AS isSidechain, -- 1 in a subagent
       r.timestamp AS timestamp, -- Unix seconds; today is timestamp >= unixepoch('now', 'localtime', 'start of day', 'utc')
       CASE t.type WHEN 'user_prompt' THEN 'user' ELSE 'assistant' END AS type, -- user or assistant; what Claude Code puts in itself is user too
       CASE t.type WHEN 'tool_call' THEN 'tool_use' WHEN 'thinking' THEN 'thinking' ELSE 'text' END AS content_type, -- text, thinking or tool_use
       r.content AS content, -- the text; for a tool_use only a header, the call is in tool_uses
       +o.tool_name AS name, -- the tool of a tool_use
       CASE WHEN t.type = 'user_prompt' THEN (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.promptId') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) END AS promptId, -- the prompt a user line belongs to
       CASE WHEN t.type = 'user_prompt' THEN (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.promptSource') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) END AS promptSource, -- typed, queued or system, on the line that begins a prompt; NULL on one typed while the agent worked
       t.origin AS origin, -- human, peer, coordinator, task-notification or plugin; another agent typing into the terminal is human too. Notices put in while the agent worked, and what it was given of its parent's session, are only in entries
       +t.sender AS sender, -- ours: the agent that signed the text; NULL for the person
       CASE WHEN t.type = 'user_prompt' THEN (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.isMeta') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) END AS isMeta, -- 1 on a line Claude Code put in itself
       CASE WHEN t.type = 'user_prompt' THEN (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.isCompactSummary') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) END AS isCompactSummary, -- 1 on the summary a compaction leaves
       CASE WHEN t.type = 'user_prompt' THEN (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.interruptedMessageId') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) END AS interruptedMessageId, -- set where the person interrupted
       CASE WHEN t.type = 'user_prompt' THEN (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.rowSource') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) END AS rowSource, -- hook, harness, local or recorded, on a user line nobody typed there; hook also on a prompt written again after a compaction, with the compaction's time
       (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.copyOf') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) AS copyOf, -- the uuid of the line this one repeats, after a compaction
       (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.forkedFrom') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) AS forkedFrom, -- JSON, on a line this session took over from the one it was branched from; count across sessions with forkedFrom is null
       COALESCE(t.branch_id, 0) AS branch_id -- ours: 0 on what stands, another number on what a rewind replaced
FROM _raw_chunks r
JOIN _edges_source s ON s.chunk_id = r.id
JOIN _types_message t ON t.chunk_id = r.id
LEFT JOIN _edges_tool_ops o ON o.chunk_id = r.id
WHERE EXISTS (
    SELECT 1 FROM _coding_agent_source_visibility vis
    WHERE vis.source_id = s.source_id AND vis.visible = 1
)
-- What a compaction or a branch wrote again, while the row it repeats stands (manage/repeats.py); entries has every line.
AND NOT EXISTS (SELECT 1 FROM _types_repeat q CROSS JOIN _types_message first ON first.chunk_id = q.original
                WHERE q.source_id = s.source_id AND q.line_number = s.position AND COALESCE(first.branch_id, 0) = 0)
AND NOT EXISTS (
    SELECT 1 FROM _edges_source ves
    LEFT JOIN _coding_agent_source_visibility vvis ON vvis.source_id = ves.source_id
    WHERE ves.chunk_id = t.chunk_id AND COALESCE(vvis.visible, 0) = 0
)
AND (o.target_file IS NULL OR NOT EXISTS (
    SELECT 1 FROM _meta m, json_each(m.value) j
    WHERE m.key = 'exclude_paths' AND instr(o.target_file, j.value) > 0
))
AND +t.type IN ('user_prompt', 'assistant', 'thinking', 'tool_call');