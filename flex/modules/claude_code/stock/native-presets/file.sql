-- @name: file
-- @description: Lists the calls that touched a file, newest first, following the file across renames.
-- @overview: It matches the path fragment against the files that tool calls named, then widens to every path recorded for the same file identity, so a renamed file keeps one history. Each row is one tool call, newest first, up to limit: session_id, name (the tool), file_path as it was then, and created_at (local time).
-- @database: claude_code
-- @params: path (required), limit (default: 30)
--
-- Run: flexsql claude_code "@file path=<path fragment>"

-- Resolve file_uuid from any matching path, fan out to ALL paths.
-- Raw reads kept: no view carries a file identity per tool call, and tool_uses leaves out
-- memory and .nexus paths, and tool rows typed assistant, which this query returns.
-- Hidden sessions are left out, as in every view; warm-up sessions stay in.

WITH hit AS MATERIALIZED (
    SELECT chunk_id FROM _edges_tool_ops WHERE target_file LIKE '%' || :path || '%'
), ids AS MATERIALIZED (
    SELECT chunk_id FROM hit
    UNION
    SELECT fi.chunk_id FROM _edges_file_identity fi
    WHERE fi.file_uuid = (
        SELECT fi2.file_uuid FROM hit CROSS JOIN _edges_file_identity fi2 ON fi2.chunk_id = hit.chunk_id
        WHERE fi2.file_uuid IS NOT NULL
        LIMIT 1
    )
)
SELECT es.source_id as session_id, t.tool_name as name, t.target_file as file_path,
       datetime(c.timestamp, 'unixepoch', 'localtime') as created_at
FROM ids
CROSS JOIN _edges_tool_ops t ON t.chunk_id = ids.chunk_id
CROSS JOIN _raw_chunks c ON c.id = ids.chunk_id
CROSS JOIN _edges_source es ON es.chunk_id = ids.chunk_id
CROSS JOIN _coding_agent_source_visibility vis ON vis.source_id = es.source_id AND vis.visible = 1
ORDER BY c.timestamp DESC
LIMIT :limit

