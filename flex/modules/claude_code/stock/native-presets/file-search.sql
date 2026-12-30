-- @name: file-search
-- @description: Searches what tool calls sent and returned, in every session: files written and read, commands and their output, ranked by BM25.
-- @overview: It matches an FTS5 expression against the inputs and outputs of calls, not against messages, and returns up to 50 hits with file_path, session_id, name (the tool), created_at (local time) and a snippet. Use keyword() for conversation and sections of written files, and this for the whole inputs and outputs of tool calls.
-- @database: claude_code
-- @params: query (required)
--
-- Run: flexsql claude_code "@file-search query=<value>"

-- Raw reads kept: no view or keyword() searches tool inputs and outputs, and tool_uses (which has
-- file_path) leaves out the tool rows typed assistant, so file_path is read beside transcript.
SELECT
    o.target_file AS file_path,
    m.session_id,
    m.name,
    datetime(m.timestamp, 'unixepoch', 'localtime') AS created_at,
    snippet(content_fts, 0, '>>>', '<<<', '...', 20) AS match
FROM content_fts
JOIN _raw_content rc ON content_fts.rowid = rc.rowid
JOIN _edges_raw_content erc ON erc.content_hash = rc.hash
JOIN transcript m ON m.id = erc.chunk_id
LEFT JOIN _edges_tool_ops o ON o.chunk_id = m.id
WHERE content_fts MATCH :query
ORDER BY bm25(content_fts)
LIMIT 50
