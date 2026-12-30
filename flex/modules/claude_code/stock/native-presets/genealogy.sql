-- @name: genealogy
-- @description: Traces a phrase through session history: where it first appears and the latest passages that use it.
-- @overview: Two result blocks for an exact phrase. timeline lists the first 100 sessions that contain it, with matching_sessions for how many there are, session_id, created_at (when it first appears there, local time) and title, oldest first. excerpts gives the five most recent passages, as content and session_id, from messages, tool call headers and sections of written files. The phrase is matched in the full-text index as written, so it finds wording, not meaning. Titles are cut at 160 characters.
-- @database: claude_code
-- @params: concept (required)
-- @multi: true
--
-- Run: flexsql claude_code "@genealogy concept=<exact phrase>"

-- Raw read kept: the phrase match. keyword() takes only a string written in the query, so a saved
-- query cannot hand it a parameter. The rows are then read from transcript and files, which leave
-- out hidden sessions. Titles are read raw: the sessions view also drops warm-up
-- sessions by length alone, including ones with a real prompt and reply, and they must stay here.

-- @query: timeline
WITH hit AS MATERIALIZED (
    SELECT r.id FROM chunks_fts JOIN _raw_chunks r ON r.rowid = chunks_fts.rowid
    WHERE chunks_fts MATCH '"' || replace(:concept, '"', '""') || '"'
),
found AS MATERIALIZED (
    SELECT t.id, t.session_id, t.timestamp, t.content FROM hit CROSS JOIN transcript t ON t.id = hit.id
    UNION ALL
    SELECT f.id, f.session_id, f.timestamp, f.content FROM hit CROSS JOIN files f ON f.id = hit.id
)
SELECT x.session_id, datetime(min(x.timestamp), 'unixepoch', 'localtime') AS created_at, substr(replace(s.title, char(10), ' '), 1, 160) AS title, count(*) OVER () AS matching_sessions
FROM found x
JOIN _raw_sources s ON s.source_id = x.session_id
GROUP BY x.session_id, s.title
ORDER BY min(x.timestamp)
LIMIT 100;

-- @query: excerpts
WITH hit AS MATERIALIZED (
    SELECT r.id FROM chunks_fts JOIN _raw_chunks r ON r.rowid = chunks_fts.rowid
    WHERE chunks_fts MATCH '"' || replace(:concept, '"', '""') || '"'
),
found AS MATERIALIZED (
    SELECT t.id, t.session_id, t.timestamp, t.content FROM hit CROSS JOIN transcript t ON t.id = hit.id
    UNION ALL
    SELECT f.id, f.session_id, f.timestamp, f.content FROM hit CROSS JOIN files f ON f.id = hit.id
)
SELECT substr(content, 1, 300) AS content, session_id
FROM found
ORDER BY timestamp DESC
LIMIT 5;
