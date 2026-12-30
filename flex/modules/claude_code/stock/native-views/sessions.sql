-- @name: sessions
-- @description: One row per session, with its project, folder, title, times and message count. Sessions that only said Warmup, and hidden ones, are left out.
-- exclude_sessions: _meta key (JSON array of LIKE patterns) filters session_id.

-- fork_count: how many prompts were replaced by a later one (a rewind).
DROP VIEW IF EXISTS sessions;
CREATE VIEW sessions AS
SELECT
    src.source_id AS session_id,
    src.project AS project, -- worked out once a day, so NULL on the newest sessions: narrow those by primary_cwd
    src.primary_cwd AS primary_cwd, -- the folder it was launched in; NULL on some sessions before July 2026 that made no call
    src.git_root,
    src.title,
    src.message_count AS message_count, -- counts the parent's messages too in a branched session, and what a compaction repeated
    src.start_time AS start_time, -- Unix seconds, as end_time; in a branched session, its parent's start
    src.duration_minutes AS duration,
    datetime(src.start_time, 'unixepoch', 'localtime') AS started_at,
    datetime(src.end_time, 'unixepoch', 'localtime') AS ended_at,
    (SELECT COUNT(*) FROM _edges_source s WHERE s.source_id = src.source_id) AS chunk_count,
    src.fork_count AS fork_count, -- how many prompts a rewind replaced
    src.end_time
FROM _raw_sources src
LEFT JOIN _types_source_warmup w ON src.source_id = w.source_id
-- is_warmup_only marks every session under five messages; only one that Claude Code opened to say Warmup is left out.
WHERE NOT (COALESCE(w.is_warmup_only, 0) = 1 AND trim(COALESCE(src.title, '')) = 'Warmup')
AND NOT EXISTS (
    SELECT 1 FROM _meta m, json_each(m.value) j
    WHERE m.key = 'exclude_sessions'
    AND src.source_id LIKE '%' || j.value || '%'
)
AND EXISTS (
    SELECT 1 FROM _coding_agent_source_visibility vis
    WHERE vis.source_id = src.source_id AND vis.visible = 1
);
