-- @name: session-stretch
-- @description: Reads one unbroken stretch of a session, every message and tool call between two lines, whole and in order.
-- @overview: first and last are lines, both included; message-index and session-search give them. content is returned whole. A tool call shows only its header; its input and tool_result are in tool_uses.
-- @database: claude_code
-- @params: session (required), first (required), last (required)
--
-- Run: flexsql claude_code "@session-stretch session=<session id> first=100 last=140"
SELECT line, id, type, content_type, name,
       datetime(timestamp, 'unixepoch', 'localtime') AS created_at, content
FROM transcript
WHERE session_id = :session AND line BETWEEN :first AND :last
ORDER BY line;
