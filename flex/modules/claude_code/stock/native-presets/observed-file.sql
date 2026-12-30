-- @name: observed-file
-- @description: Finds where a file was seen in sessions, newest first: tool calls that named it and shell commands whose output or arguments showed it.
-- @overview: One row per observation for a path, a path suffix, a file name or a file identity, exact matches before file-name matches before suffix matches, up to limit. Each row gives the session_id, line, time, the kind of observation, how it is known (a direct tool record, a file identity, or a path inferred from a shell command with its confidence), a preview, and the @full id to read it whole. Use file-history for the same evidence in time order with a summary.
-- @database: claude_code
-- @params: path (required), limit (default: 30)
--
-- Raw reads kept: the observation and shell-inference tables carry what no view does (the path
-- indexes, the confidence and inferred operation of a shell path, and the tool of each observation).
--
-- Run: flexsql claude_code "@observed-file path=<path, suffix, file name or file uuid>"

WITH soft_edges AS (
    -- Historical repair and live ingestion may encounter the same command. Keep
    -- one occurrence per distinct inferred claim while preserving different
    -- operations against the same path.
    SELECT
        MIN(id) AS edge_id,
        chunk_id,
        file_path,
        file_uuid,
        inferred_op,
        confidence
    FROM _edges_soft_ops
    WHERE rowid IN (
        SELECT rowid FROM _edges_soft_ops WHERE file_path = :path
        UNION
        SELECT rowid FROM _edges_soft_ops WHERE file_path LIKE '%/' || ltrim(:path, '/')
        UNION
        SELECT rowid FROM _edges_soft_ops WHERE file_uuid = :path
    )
    GROUP BY chunk_id, file_path, file_uuid, inferred_op, confidence
),
path_exact AS MATERIALIZED (SELECT rowid AS rid FROM _enrich_observations WHERE normalized_path = :path),
path_suffix AS MATERIALIZED (SELECT rowid AS rid FROM _enrich_observations WHERE normalized_path LIKE '%/' || ltrim(:path, '/')),
path_name AS MATERIALIZED (SELECT rowid AS rid FROM _enrich_observations WHERE path_basename = :path),
path_uuid AS MATERIALIZED (SELECT rowid AS rid FROM _enrich_observations WHERE file_uuid = :path),
direct_ids AS MATERIALIZED (
    -- Each form of the path through its own index; the suffix form reads only the path index.
    SELECT rid FROM path_exact UNION SELECT rid FROM path_suffix
    UNION SELECT rid FROM path_name UNION SELECT rid FROM path_uuid
),
direct_observations AS (
    SELECT
        o.*,
        CASE
            WHEN o.target_file IS NOT NULL THEN 'direct_target'
            WHEN o.file_uuid IS NOT NULL THEN 'file_identity'
            ELSE 'indexed_observation'
        END AS evidence_basis,
        'captured' AS confidence,
        NULL AS inferred_op,
        0 AS evidence_rank,
        0 AS edge_id
    FROM direct_ids d
    CROSS JOIN _enrich_observations o ON o.rowid = d.rid
    WHERE (
        o.target_file IS NOT NULL
        OR o.file_uuid IS NOT NULL
        OR NOT EXISTS (
            SELECT 1 FROM _edges_soft_ops so WHERE so.chunk_id = o.chunk_id
        )
      )
      AND EXISTS (SELECT 1 FROM _coding_agent_source_visibility vis WHERE vis.source_id = o.session_id AND vis.visible = 1)
),
soft_observations AS (
    SELECT
        so.chunk_id,
        COALESCE(o.session_id, msg.session_id) AS session_id,
        COALESCE(o.position, msg.line) AS position,
        COALESCE(o.timestamp, msg.timestamp) AS timestamp,
        COALESCE(o.tool_name, msg.name) AS tool_name,
        NULL AS target_file,
        so.file_path AS normalized_path,
        NULL AS path_basename,
        so.file_uuid AS file_uuid,
        CASE
            WHEN COALESCE(o.tool_name, msg.name) IN
                 ('Bash', 'shell', 'local_shell', 'exec')
                THEN 'stdout_observation'
            ELSE COALESCE(o.operation_type, 'observation')
        END AS operation_type,
        COALESCE(o.cwd, (SELECT u.cwd FROM tool_uses u WHERE u.id = so.chunk_id)) AS cwd,
        o.message_type AS message_type,
        'soft_op' AS evidence_basis,
        so.confidence,
        so.inferred_op,
        1 AS evidence_rank,
        so.edge_id
    FROM soft_edges so
    JOIN transcript msg ON msg.id = so.chunk_id
    LEFT JOIN _enrich_observations o ON o.chunk_id = so.chunk_id
    WHERE NOT EXISTS (
        SELECT 1
        FROM _enrich_observations direct
        WHERE direct.chunk_id = so.chunk_id
          AND (direct.target_file IS NOT NULL OR direct.file_uuid IS NOT NULL)
          AND (
              direct.normalized_path = so.file_path
              OR direct.target_file = so.file_path
              OR (so.file_uuid IS NOT NULL AND direct.file_uuid = so.file_uuid)
          )
    )
),
observations AS (
    SELECT * FROM direct_observations
    UNION ALL
    SELECT * FROM soft_observations
),
matched AS (
    SELECT o.*
    FROM observations o
    WHERE o.normalized_path = :path
       OR o.normalized_path LIKE '%/' || ltrim(:path, '/')
       OR o.path_basename = :path
       OR o.file_uuid = :path
    ORDER BY
        CASE WHEN o.normalized_path = :path OR o.file_uuid = :path THEN 0
             WHEN o.path_basename = :path THEN 1 ELSE 2 END,
        o.timestamp DESC,
        o.position DESC,
        o.evidence_rank,
        o.edge_id
    LIMIT :limit
),
-- The output body of each matched row. Raw read kept as the second arm: tool_uses leaves out
-- the tool rows typed assistant.
bodies AS MATERIALIZED (
    SELECT m.chunk_id,
        COALESCE(
            (SELECT u.tool_result FROM tool_uses u WHERE u.id = m.chunk_id),
            (SELECT rc.content FROM _edges_raw_content e JOIN _raw_content rc ON rc.hash = e.content_hash
              WHERE e.chunk_id = m.chunk_id AND e.role NOT IN ('input', 'status', 'backup')
              ORDER BY e.ordinal DESC LIMIT 1)
        ) AS tool_result
    FROM (SELECT DISTINCT chunk_id FROM matched) m
)
SELECT
    m.chunk_id AS id,
    m.session_id,
    m.position AS line,
    datetime(m.timestamp, 'unixepoch', 'localtime') AS created_at,
    m.operation_type,
    m.tool_name AS name,
    m.target_file AS file_path,
    m.normalized_path AS evidence_path,
    m.file_uuid,
    m.cwd,
    m.evidence_basis,
    m.confidence,
    m.inferred_op,
    CASE WHEN b.tool_result IS NOT NULL THEN 1 ELSE 0 END AS full_body_available,
    length(msg.content) AS content_len,
    length(b.tool_result) AS tool_result_len,
    substr(replace(replace(msg.content, char(10), ' '), char(13), ' '), 1, 260) AS command_preview,
    substr(COALESCE(b.tool_result, msg.content), 1, 500) AS observed_preview,
    '@full id=' || m.chunk_id AS fetch_full
FROM matched m
JOIN transcript msg ON msg.id = m.chunk_id
JOIN bodies b ON b.chunk_id = m.chunk_id
ORDER BY m.timestamp DESC, m.position DESC, m.evidence_rank, m.edge_id;

