-- @name: health
-- @description: Reports whether ingestion and embedding are keeping up on this database.
-- @overview: Two result blocks: counts of searchable rows and sessions with how many have no vector yet, and the ten most recent recorded operations. It counts whole tables, so its first run after a quiet period is slow; it is a check to run on purpose, not on every task.
-- @database: claude_code
-- @unlisted: about keeping the database, not about sessions
-- @params: 
-- @multi: true
--
-- Run: flexsql claude_code "@health"

-- Raw reads kept: no view shows vectors or the operations log. The counts are of
-- everything stored, hidden sessions included.

-- @query: counts
SELECT
    (SELECT COUNT(*) FROM _raw_chunks) as total_rows,
    (SELECT COUNT(*) FROM _raw_chunks WHERE embedding IS NULL AND content IS NOT NULL) as unembedded_rows,
    (SELECT COUNT(*) FROM _raw_sources) as total_sessions,
    (SELECT COUNT(*) FROM _raw_sources WHERE embedding IS NULL) as unembedded_sessions;

-- @query: recent_ops
SELECT operation, target,
    datetime(timestamp, 'unixepoch', 'localtime') as when_run,
    rows_affected
FROM _ops
ORDER BY timestamp DESC
LIMIT 10;

