-- @name: tool_uses
-- @description: Every tool call, one row each, with its result, in Claude Code's own fields. What a compaction or a branch wrote again is left out.
-- Before August 2026 some calls that ran side by side lost which result was whose. Their tool_result and is_error are NULL; the results are kept in _edges_raw_content under the lines that follow the call.
-- is_error is 1 or 0, NULL where no result was recorded. id is the row's id in transcript; tool_use_id is Claude Code's own (toolu_...), NULL where the line is not kept.

DROP VIEW IF EXISTS tool_uses;
CREATE VIEW tool_uses AS
SELECT r.id AS id, -- the same id names the row in transcript
       s.source_id AS session_id,
       s.position AS line,
       (SELECT CASE WHEN NOT json_valid(n.content) THEN NULL
                    -- The block the id names; without one, the line's first call.
                    WHEN r.id <> s.source_id || '_' || s.position THEN
                         json_extract(n.content, '$.message.content[' || CAST(substr(r.id, length(s.source_id || '_' || s.position) + 2) AS INTEGER) || '].id')
                    ELSE coalesce(json_extract(n.content, '$.message.content[0].id'),
                                  (SELECT json_extract(b.value, '$.id') FROM json_each(n.content, '$.message.content') b
                                    WHERE json_extract(b.value, '$.type') = 'tool_use' LIMIT 1)) END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) AS tool_use_id, -- toolu_…, or repl_… for a call made inside a script
       t.entry_uuid AS uuid,
       t.parent_uuid AS parentUuid,
       t.is_sidechain AS isSidechain, -- 1 in a subagent
       (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.copyOf') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) AS copyOf, -- the uuid of the line this one repeats, after a compaction; leave these out of a count
       (SELECT CASE WHEN json_valid(n.content) THEN json_extract(n.content, '$.forkedFrom') END
          FROM _raw_entries n WHERE n.source_id = s.source_id AND n.line_number = s.position) AS forkedFrom, -- JSON, on a line this session took over from the one it was branched from; count across sessions with forkedFrom is null
       r.timestamp AS timestamp, -- Unix seconds
       o.cwd AS cwd, -- the folder it ran in
       o.git_branch AS gitBranch, -- the branch it ran on
       +o.tool_name AS name, -- Bash, Read, Edit, Write, Agent, REPL, or mcp__server__tool
       (SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
         WHERE e.chunk_id = r.id AND e.role = 'input' ORDER BY e.ordinal LIMIT 1) AS input, -- the arguments, as JSON
       o.target_file AS file_path, -- the file named in input
       (SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
         WHERE e.chunk_id = r.id AND e.role NOT IN ('input', 'status', 'backup') AND c.tool_name IS NOT '_thinking' ORDER BY e.ordinal DESC LIMIT 1) AS tool_result, -- what the agent saw; empty for a call made inside a script
       CASE o.success WHEN 1 THEN 0 WHEN 0 THEN 1 END AS is_error, -- 1 where the call failed, NULL where no result was kept; a script that crashed is in scripts
       (SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
         WHERE e.chunk_id = r.id AND e.role = 'status' ORDER BY e.ordinal DESC LIMIT 1) AS toolUseResult, -- Claude Code's structured result, as JSON; the output of a call made inside a script is here
       (SELECT o2.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
          JOIN _raw_session_files f
            -- The last part of the path, then the path from /projects/ on: one
            -- projects folder can be named through several accounts' homes.
            ON f.name = replace(json_extract(c.content, '$.persistedOutputPath'), rtrim(json_extract(c.content, '$.persistedOutputPath'), replace(json_extract(c.content, '$.persistedOutputPath'), '/', '')), '')
           AND substr(f.path, instr(f.path, '/projects/')) = substr(json_extract(c.content, '$.persistedOutputPath'), instr(json_extract(c.content, '$.persistedOutputPath'), '/projects/'))
          JOIN _raw_content o2 ON o2.hash = f.content_hash
         WHERE e.chunk_id = r.id AND e.role = 'status' AND json_valid(c.content) LIMIT 1) AS persistedOutput -- the whole output where it was too large for the conversation; take its length first
FROM _raw_chunks r
JOIN _edges_source s ON s.chunk_id = r.id
JOIN _types_message t ON t.chunk_id = r.id
JOIN _edges_tool_ops o ON o.chunk_id = r.id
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
    WHERE ves.chunk_id = r.id AND COALESCE(vvis.visible, 0) = 0
)
AND NOT EXISTS (
    SELECT 1 FROM _meta m, json_each(m.value) j
    WHERE m.key = 'exclude_paths' AND instr(o.target_file, j.value) > 0
)
AND +t.type = 'tool_call';