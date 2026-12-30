-- @name: sessions
-- @description: Source-level surface for claude_code databases. Session metadata with graph intelligence and navigational fingerprint. Sessions that only said Warmup, and hidden ones, are left out; short sessions are kept.
-- fork_count: how many prompts were replaced by a later one (a rewind).

DROP VIEW IF EXISTS sessions;
CREATE VIEW sessions AS
SELECT
    src.source_id AS session_id,
    src.project,
    src.primary_cwd,
    src.git_root,
    src.title,
    src.message_count,
    src.start_time,
    src.end_time,
    src.duration_minutes AS duration,
    datetime(src.start_time, 'unixepoch', 'localtime') AS started_at,
    datetime(src.end_time, 'unixepoch', 'localtime') AS ended_at,
    COUNT(DISTINCT s.chunk_id) as chunk_count,
    ess.fingerprint_index,
    g.centrality,
    g.is_hub,
    g.is_bridge,
    g.community_id,
    substr(g.community_label, 1, instr(g.community_label || ' ·', ' ·') - 1) AS community_label,
    src.fork_count
FROM _raw_sources src
LEFT JOIN _edges_source s ON src.source_id = s.source_id
LEFT JOIN _types_source_warmup w ON src.source_id = w.source_id
LEFT JOIN _enrich_session_summary ess ON src.source_id = ess.source_id
LEFT JOIN _enrich_source_graph g ON src.source_id = g.source_id
-- is_warmup_only marks every session under five messages; only one that Claude Code opened to say Warmup is left out.
WHERE NOT (COALESCE(w.is_warmup_only, 0) = 1 AND trim(COALESCE(src.title, '')) = 'Warmup')
  AND EXISTS (
      SELECT 1 FROM _coding_agent_source_visibility vis
      WHERE vis.source_id = src.source_id AND vis.visible = 1
  )
GROUP BY src.source_id;
